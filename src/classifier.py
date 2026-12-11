"""Задача 5: классификация отзывов по тексту (1–2 звезды против 4–5), Spark ML.

Правила проверки:
- оценка 3 исключается; признаки — только заголовок и текст (rating и агрегаты не передаются);
- отзывы без заголовка и без текста исключаются;
- разбиение по времени: обучение — ранние месяцы (~70%), валидация (~15%), тест — самые поздние (~15%);
- тексты, совпадающие с текстами обучения, удаляются из валидации и теста (то же для теста относительно валидации);
- порог выбирается на валидации по macro-F1, на тесте не подбирается ничего;
- положительный класс = низкая оценка; PR-AUC считается для низких оценок;
- мажоритарный класс определяется по обучающей выборке;
- обучение ограничено max_training_rows строк (проектный лимит, по умолчанию 200 000);
  валидация и тест ограничены тем же числом строк;
- меньше 5 месяцев или нет обоих классов в какой-либо части — статус skipped.

Память: границы периодов и объёмы считаются по узким столбцам (month, rating) без текстов;
тексты читаются только для отобранных строк каждой части, и в кеш попадают лишь они.
"""
from pyspark import StorageLevel
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import CountVectorizer, IDF, NGram, RegexTokenizer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from .analyze import save, table

SEED = 42
MIN_MONTHS = 5
# Порог ищется на сетке с шагом 1/SCALE. Оценка переводится в целое floor(score*SCALE) и при выборе
# порога, и при его применении, поэтому порог, найденный на валидации, применяется к тем же значениям.
SCALE = 1000
# Базовый метод без обучения: число «негативных» слов-маркеров в тексте.
NEGATIVE_CUES = (r"\b(not|no|never|disappoint\w*|return\w*|refund\w*|waste\w*|broke\w*|broken|"
                 r"terrible|horrible|awful|worst|cheap|useless|leak\w*|rash|burn\w*|fake)\b")
DISK = StorageLevel.MEMORY_AND_DISK


def _bin(col="score"):
    return F.floor(F.col(col) * SCALE).cast("long")


def _split_months(counts):
    """Границы по месяцам: обучение ≈ первые 70% отзывов, валидация ≈ следующие 15%, тест — остальное."""
    total = sum(n for _, n in counts)
    acc, train_end, valid_end = 0, None, None
    for i, (m, n) in enumerate(counts):
        acc += n
        if train_end is None and acc >= 0.70 * total:
            train_end = i
        if valid_end is None and acc >= 0.85 * total:
            valid_end = i
    # Каждая часть получает хотя бы один месяц.
    train_end = min(train_end, len(counts) - 3)
    valid_end = min(max(valid_end, train_end + 1), len(counts) - 2)
    months = [m for m, _ in counts]
    return months[train_end], months[valid_end], months


def _features(variant):
    tok = RegexTokenizer(inputCol="doc", outputCol="words", pattern="[^a-z0-9']+", minTokenLength=2, toLowercase=True)
    if variant == "unigram":
        return [tok, CountVectorizer(inputCol="words", outputCol="tf", vocabSize=50000, minDF=3),
                IDF(inputCol="tf", outputCol="features")]
    return [tok,
            NGram(n=2, inputCol="words", outputCol="bigrams"),
            CountVectorizer(inputCol="words", outputCol="tf1", vocabSize=50000, minDF=3),
            CountVectorizer(inputCol="bigrams", outputCol="tf2", vocabSize=50000, minDF=3),
            IDF(inputCol="tf1", outputCol="idf1"), IDF(inputCol="tf2", outputCol="idf2"),
            VectorAssembler(inputCols=["idf1", "idf2"], outputCol="features")]


def _best_threshold(scored):
    """Порог с максимальным macro-F1 на валидации. Возвращает порог как число k/SCALE.

    Оценки группируются по целому floor(score*SCALE); для каждого кандидата k прогноз «низкая»
    означает floor(score*SCALE) >= k — ровно то же правило, что применяется в _evaluate.
    При равенстве macro-F1 берётся меньший порог.
    """
    rows = scored.groupBy(_bin().alias("k"), "label").count().collect()
    pos = sum(r["count"] for r in rows if r["label"] == 1)
    neg = sum(r["count"] for r in rows if r["label"] == 0)
    by_k = {}
    for r in rows:
        by_k.setdefault(r["k"], [0, 0])[0 if r["label"] == 1 else 1] += r["count"]
    best_k, best_m, tp, fp = None, -1.0, 0, 0
    for k in sorted(by_k, reverse=True):  # накопительно: всё, что >= k, считается «низкой»
        tp += by_k[k][0]
        fp += by_k[k][1]
        m = _metrics(tp, fp, pos - tp, neg - fp)["macro_f1"]
        if m >= best_m:
            best_k, best_m = k, m
    return best_k / SCALE


def _metrics(tp, fp, fn, tn):
    def f1(p, r):
        return 2 * p * r / (p + r) if p + r else 0.0
    p1 = tp / (tp + fp) if tp + fp else 0.0
    r1 = tp / (tp + fn) if tp + fn else 0.0
    p0 = tn / (tn + fn) if tn + fn else 0.0
    r0 = tn / (tn + fp) if tn + fp else 0.0
    n = tp + fp + fn + tn
    return {"precision_low": round(p1, 4), "recall_low": round(r1, 4), "f1_low": round(f1(p1, r1), 4),
            "f1_high": round(f1(p0, r0), 4), "macro_f1": round((f1(p1, r1) + f1(p0, r0)) / 2, 4),
            "accuracy": round((tp + tn) / n, 4) if n else None, "tp": tp, "fp": fp, "fn": fn, "tn": tn}


def _evaluate(scored, threshold):
    k = round(threshold * SCALE)
    pred = scored.withColumn("pred", (_bin() >= F.lit(k)).cast("double"))
    c = pred.groupBy("label", "pred").count().collect()
    get = lambda l, p: next((r["count"] for r in c if r["label"] == l and r["pred"] == p), 0)
    m = _metrics(get(1, 1), get(0, 1), get(1, 0), get(0, 0))
    ev = BinaryClassificationEvaluator(rawPredictionCol="score", labelCol="label")
    m["pr_auc"] = round(ev.setMetricName("areaUnderPR").evaluate(scored), 4)
    m["roc_auc"] = round(ev.setMetricName("areaUnderROC").evaluate(scored), 4)
    m["n"] = m["tp"] + m["fp"] + m["fn"] + m["tn"]
    m["low_share"] = round((m["tp"] + m["fn"]) / m["n"], 4) if m["n"] else None
    return m, pred


def _skip(spark, result, summary, reason):
    """Пропуск: одна строка со статусом в метриках и пустые (но с правильной схемой) остальные витрины."""
    summary.update(status="skipped", reason=reason)
    save(table(spark, [{"model": "none", "split": "none", "status": "skipped", "reason": reason}],
               "classification_metrics"), result, "classification_metrics", summary)
    for name in ("confusion", "classification_errors_by_category", "classification_top_terms"):
        save(table(spark, [], name), result, name, summary)
    print("classification skipped:", reason)
    return summary


def run(df, result, c, max_training_rows):
    spark = df.sparkSession
    summary = {"status": "ok", "positive_class": "low (1-2 stars)", "max_training_rows": max_training_rows}
    has_text = (F.length(F.trim("title")) > 0) | (F.length(F.trim("text")) > 0)
    labelled = df.where((F.col("rating") != 3) & has_text)

    # Объёмы по месяцам: узкий агрегат, тексты здесь только проверяются на пустоту.
    counts = [(r["month"], r["n"]) for r in labelled.groupBy("month").agg(F.count(F.lit(1)).alias("n"))
              .orderBy("month").collect()]
    if len(counts) < MIN_MONTHS:
        return _skip(spark, result, summary, f"всего {len(counts)} месяцев, нужно не меньше {MIN_MONTHS}")

    train_end, valid_end, all_months = _split_months(counts)
    i_train, i_valid = all_months.index(train_end), all_months.index(valid_end)
    summary["periods"] = {"train": [str(all_months[0]), str(train_end)],
                          "validation": [str(all_months[i_train + 1]), str(valid_end)],
                          "test": [str(all_months[i_valid + 1]), str(all_months[-1])]}
    rows_in = {"train": sum(n for m, n in counts[:i_train + 1]),
               "validation": sum(n for m, n in counts[i_train + 1:i_valid + 1]),
               "test": sum(n for m, n in counts[i_valid + 1:])}
    summary["rows_before_cap"] = rows_in

    def part(name, cond):
        """Ограничение объёма до построения текстов: в кеш попадают только отобранные строки."""
        p = labelled.where(cond)
        n = rows_in[name]
        if n > max_training_rows:
            p = p.sample(fraction=min(1.0, max_training_rows / n * 1.05), seed=SEED).limit(max_training_rows)
        return (p.select("month", "subcategory",
                         (F.col("rating") <= 2).cast("double").alias("label"),
                         F.concat_ws(". ", "title", "text").alias("doc"))
                .withColumn("doc_hash", F.sha2(F.lower(F.trim("doc")), 256)))

    train = part("train", F.col("month") <= train_end).persist(DISK)
    seen = train.select("doc_hash").distinct()
    valid_all = part("validation", (F.col("month") > train_end) & (F.col("month") <= valid_end)).persist(DISK)
    valid = valid_all.join(seen, "doc_hash", "left_anti").persist(DISK)
    seen_tv = seen.union(valid.select("doc_hash")).distinct()
    test_all = part("test", F.col("month") > valid_end).persist(DISK)
    test = test_all.join(seen_tv, "doc_hash", "left_anti").persist(DISK)
    cached = [train, valid_all, valid, test_all, test]

    def release():
        for d in cached:
            d.unpersist()

    sizes = {}
    for name, p, before in (("train", train, None), ("validation", valid, valid_all), ("test", test, test_all)):
        r = p.agg(F.count(F.lit(1)).alias("n"), F.sum("label").alias("low")).first()
        sizes[name] = {"rows": r["n"], "low": int(r["low"] or 0)}
        if before is not None:
            sizes[name]["removed_duplicates_of_earlier_parts"] = before.count() - r["n"]
        if not r["n"] or not r["low"] or r["low"] == r["n"]:
            release()
            return _skip(spark, result, summary, f"в части {name} нет обоих классов")
    summary["sizes"] = sizes
    valid_all.unpersist()
    test_all.unpersist()

    # Балансировка классов весами (низких оценок обычно меньше).
    n, p = sizes["train"]["rows"], sizes["train"]["low"]
    w = F.when(F.col("label") == 1, n / (2.0 * p)).otherwise(n / (2.0 * (n - p)))
    train_w = train.withColumn("weight", w)

    metrics, confusion, chosen, scored_tests = [], [], None, []
    # 1) Мажоритарный класс определяется по обучающей выборке.
    majority_class = 1.0 if p > n - p else 0.0
    for split, d in (("validation", valid), ("test", test)):
        m, _ = _evaluate(d.withColumn("score", F.lit(majority_class)), 0.5)
        metrics.append({"model": "majority", "split": split, "threshold": None, **m})

    # 2) Словарь негативных слов: score = число маркеров; порог по валидации.
    cue = lambda d: d.withColumn("score", F.size(
        F.regexp_extract_all(F.lower("doc"), F.lit(NEGATIVE_CUES), 0)).cast("double"))
    t = _best_threshold(cue(valid))
    for split, d in (("validation", valid), ("test", test)):
        m, _ = _evaluate(cue(d), t)
        metrics.append({"model": "keyword_baseline", "split": split, "threshold": t, **m})

    # 3–4) TF-IDF + логистическая регрессия: слова и слова+биграммы.
    models = {}
    for name, variant in (("tfidf_unigram_lr", "unigram"), ("tfidf_uni_bigram_lr", "bigram")):
        lr = LogisticRegression(featuresCol="features", labelCol="label", weightCol="weight",
                                maxIter=50, regParam=0.01, elasticNetParam=0.0)
        model = Pipeline(stages=_features(variant) + [lr]).fit(train_w)
        models[name] = model
        score = lambda d: (model.transform(d).withColumn("score", vector_to_array("probability")[1])
                           .select("subcategory", "label", "score"))
        sv = score(valid).persist(DISK)
        t = _best_threshold(sv)
        mv, _ = _evaluate(sv, t)
        sv.unpersist()
        st = score(test).persist(DISK)
        scored_tests.append(st)
        mt, pred = _evaluate(st, t)
        metrics += [{"model": name, "split": "validation", "threshold": t, **mv},
                    {"model": name, "split": "test", "threshold": t, **mt}]
        if chosen is None or mv["macro_f1"] > chosen[1]:
            chosen = (name, mv["macro_f1"], pred)

    # Модель выбирается по валидации; тест только измеряется.
    name, _, pred = chosen
    for r in metrics:
        r["selected"] = r["model"] == name
        r["status"] = "ok"
    save(table(spark, metrics, "classification_metrics"), result, "classification_metrics", summary)

    for r in metrics:
        if r["split"] == "test":
            for actual, predicted, key in (("low", "low", "tp"), ("high", "low", "fp"),
                                           ("low", "high", "fn"), ("high", "high", "tn")):
                confusion.append({"model": r["model"], "actual": actual, "predicted": predicted,
                                  "count": r[key], "selected": r["selected"]})
    save(table(spark, confusion, "confusion"), result, "confusion", summary)

    min_group = int(c.get("minimum_error_group_reviews", 50))
    errors = (pred.groupBy("subcategory").agg(
        F.count(F.lit(1)).alias("test_reviews"), F.sum("label").cast("long").alias("low_reviews"),
        F.sum((F.col("pred") != F.col("label")).cast("long")).alias("errors"),
        F.sum(((F.col("label") == 1) & (F.col("pred") == 0)).cast("long")).alias("false_negatives"),
        F.sum(((F.col("label") == 0) & (F.col("pred") == 1)).cast("long")).alias("false_positives"))
        .select("*", F.round(F.col("errors") / F.col("test_reviews"), 4).alias("error_rate"),
                F.round(F.try_divide(F.col("false_negatives"), F.col("low_reviews")), 4).alias("miss_rate_low"),
                (F.col("test_reviews") >= min_group).alias("enough_reviews"),
                F.lit(name).alias("model"))
        .orderBy(F.desc("test_reviews")))
    save(errors, result, "classification_errors_by_category", summary)

    # Самые весомые слова модели на словах: что указывает на низкую и высокую оценку.
    uni = models["tfidf_unigram_lr"]
    vocab = uni.stages[1].vocabulary
    coef = uni.stages[-1].coefficients.toArray()
    order = sorted(range(len(vocab)), key=lambda i: coef[i])
    terms = ([{"term": vocab[i], "weight": round(float(coef[i]), 4), "direction": "high"} for i in order[:25]] +
             [{"term": vocab[i], "weight": round(float(coef[i]), 4), "direction": "low"} for i in order[::-1][:25]])
    save(table(spark, terms, "classification_top_terms"), result, "classification_top_terms", summary)

    for d in scored_tests:
        d.unpersist()
    release()
    best_test = next(r for r in metrics if r["model"] == name and r["split"] == "test")
    summary.update(selected_model=name, test_macro_f1=best_test["macro_f1"], test_pr_auc=best_test["pr_auc"],
                   threshold=best_test["threshold"], threshold_step=1 / SCALE,
                   note="Звёзды — слабая метка; метрики относятся к более позднему тестовому периоду.")
    print(f"classification: выбрана {name}, test macro-F1={best_test['macro_f1']}, PR-AUC={best_test['pr_auc']}")
    return summary
