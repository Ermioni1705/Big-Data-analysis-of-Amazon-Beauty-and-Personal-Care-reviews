"""Задача 5: классификация отзывов по тексту (1–2 звезды против 4–5), Spark ML.

Правила проверки:
- оценка 3 исключается; признаки — только заголовок и текст (rating и агрегаты не передаются);
- разбиение по времени: обучение — ранние месяцы (~70%), валидация (~15%), тест — самые поздние (~15%);
- тексты, совпадающие с текстами обучения, удаляются из валидации и теста (то же для теста относительно валидации);
- порог выбирается на валидации по macro-F1, на тесте не подбирается ничего;
- положительный класс = низкая оценка; PR-AUC считается для низких оценок;
- обучение ограничено max_training_rows строк (проектный лимит, по умолчанию 200 000);
- меньше 5 месяцев или нет обоих классов в какой-либо части — статус skipped.
"""
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import CountVectorizer, IDF, NGram, RegexTokenizer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from .analyze import save

SEED = 42
MIN_MONTHS = 5
# Базовый метод без обучения: число «негативных» слов-маркеров в тексте.
NEGATIVE_CUES = (r"\b(not|no|never|disappoint\w*|return\w*|refund\w*|waste\w*|broke\w*|broken|"
                 r"terrible|horrible|awful|worst|cheap|useless|leak\w*|rash|burn\w*|fake)\b")


def _split_months(data):
    """Границы по месяцам: обучение ≈ первые 70% отзывов, валидация ≈ следующие 15%, тест — остальное."""
    counts = [(r["month"], r["n"]) for r in data.groupBy("month").agg(F.count(F.lit(1)).alias("n"))
              .orderBy("month").collect()]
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
    """Перебор порогов по валидации (score округлён до 0.01) с максимизацией macro-F1."""
    rows = (scored.groupBy(F.round("score", 2).alias("s"), "label").count().collect())
    pos = sum(r["count"] for r in rows if r["label"] == 1)
    neg = sum(r["count"] for r in rows if r["label"] == 0)
    best = (None, -1.0)
    for t in sorted({r["s"] for r in rows}):
        tp = sum(r["count"] for r in rows if r["label"] == 1 and r["s"] >= t)
        fp = sum(r["count"] for r in rows if r["label"] == 0 and r["s"] >= t)
        m = _metrics(tp, fp, pos - tp, neg - fp)["macro_f1"]
        if m > best[1]:
            best = (t, m)
    return best[0]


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
    pred = scored.withColumn("pred", (F.col("score") >= threshold).cast("double"))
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
    summary.update(status="skipped", reason=reason)
    save(spark.createDataFrame([{"model": "none", "split": "none", "status": "skipped", "reason": reason}]),
         result, "classification_metrics", summary)
    print("classification skipped:", reason)
    return summary


def run(df, result, c, max_training_rows):
    spark = df.sparkSession
    summary = {
        "status": "ok",
        "positive_class": "low (1-2 stars)",
        "max_training_rows": max_training_rows
    }

    data = (
        df.where(F.col("rating") != 3)
        .where(
            (F.length(F.trim("title")) > 0) |
            (F.length(F.trim("text")) > 0)
        )
        .select(
            "review_key", "month", "subcategory",
            (F.col("rating") <= 2).cast("double").alias("label"),
            F.concat_ws(". ", "title", "text").alias("doc")
        )
        .withColumn("doc_hash", F.sha2(F.lower(F.trim("doc")), 256))
        .where(F.length(F.trim("doc")) > 0)
    )

    months = data.select("month").distinct().count()

    if months < MIN_MONTHS:
        return _skip(
            spark, result, summary,
            f"всего {months} месяцев, нужно не меньше {MIN_MONTHS}"
        )

    train_end, valid_end, all_months = _split_months(data)
    train = data.where(F.col("month") <= train_end)
    valid = data.where((F.col("month") > train_end) & (F.col("month") <= valid_end))
    test = data.where(F.col("month") > valid_end)
    summary["periods"] = {"train": [str(all_months[0]), str(train_end)],
                          "validation": [str(all_months[all_months.index(train_end) + 1]), str(valid_end)],
                          "test": [str(all_months[all_months.index(valid_end) + 1]), str(all_months[-1])]}

    # Ограничение объёма обучения (и, для скорости, валидации и теста тем же лимитом).
    def cap(part, name):
        n = part.count()
        summary.setdefault("rows_before_cap", {})[name] = n
        if n > max_training_rows:
            part = part.sample(fraction=min(1.0, max_training_rows / n * 1.05), seed=SEED).limit(max_training_rows)
        return part

    train = cap(train, "train").cache()
    seen = train.select("doc_hash").distinct()
    valid_all = cap(valid, "validation")
    valid = valid_all.join(seen, "doc_hash", "left_anti").cache()
    seen_tv = seen.union(valid.select("doc_hash")).distinct()
    test_all = cap(test, "test")
    test = test_all.join(seen_tv, "doc_hash", "left_anti").cache()

    sizes = {}
    for name, part, before in (("train", train, None), ("validation", valid, valid_all), ("test", test, test_all)):
        r = part.agg(F.count(F.lit(1)).alias("n"), F.sum("label").alias("low")).first()
        sizes[name] = {"rows": r["n"], "low": int(r["low"] or 0)}
        if before is not None:
            sizes[name]["removed_duplicates_of_earlier_parts"] = before.count() - r["n"]
        if not r["n"] or not r["low"] or r["low"] == r["n"]:
            return _skip(spark, result, summary, f"в части {name} нет обоих классов")
    summary["sizes"] = sizes

    # Балансировка классов весами (низких оценок обычно меньше).
    n, p = sizes["train"]["rows"], sizes["train"]["low"]
    w = F.when(F.col("label") == 1, n / (2.0 * p)).otherwise(n / (2.0 * (n - p)))
    train_w = train.withColumn("weight", w)

    metrics, confusion, chosen = [], [], None

    # 1) Мажоритарный класс определяется по обучающей выборке.
    majority_class = 1.0 if p > n - p else 0.0

    for split, part in (("validation", valid), ("test", test)):
        m, _ = _evaluate(
            part.withColumn("score", F.lit(majority_class)),
            0.5
        )

        metrics.append({
            "model": "majority",
            "split": split,
            "threshold": None,
            **m
        })

    # 2) Словарь негативных слов: score = число маркеров; порог по валидации.
    cue = lambda part: part.withColumn("score", F.size(
        F.regexp_extract_all(F.lower("doc"), F.lit(NEGATIVE_CUES), 0)).cast("double"))
    t = _best_threshold(cue(valid))
    for split, part in (("validation", valid), ("test", test)):
        m, _ = _evaluate(cue(part), t)
        metrics.append({"model": "keyword_baseline", "split": split, "threshold": t, **m})

    # 3–4) TF-IDF + логистическая регрессия: слова и слова+биграммы.
    models = {}
    for name, variant in (("tfidf_unigram_lr", "unigram"), ("tfidf_uni_bigram_lr", "bigram")):
        lr = LogisticRegression(featuresCol="features", labelCol="label", weightCol="weight",
                                maxIter=50, regParam=0.01, elasticNetParam=0.0)
        model = Pipeline(stages=_features(variant) + [lr]).fit(train_w)
        models[name] = model
        score = lambda part: model.transform(part).withColumn("score", vector_to_array("probability")[1])
        sv = score(valid).cache()
        t = _best_threshold(sv)
        mv, _ = _evaluate(sv, t)
        st = score(test).cache()
        mt, pred = _evaluate(st, t)
        metrics += [{"model": name, "split": "validation", "threshold": t, **mv},
                    {"model": name, "split": "test", "threshold": t, **mt}]
        if chosen is None or mv["macro_f1"] > chosen[1]:
            chosen = (name, mv["macro_f1"], pred)
        sv.unpersist()

    # Модель выбирается по валидации; тест только измеряется.
    name, _, pred = chosen
    for r in metrics:
        r["selected"] = r["model"] == name
        r["status"] = "ok"
    save(spark.createDataFrame(metrics), result, "classification_metrics", summary)

    for r in metrics:
        if r["split"] == "test":
            for actual, predicted, key in (("low", "low", "tp"), ("high", "low", "fp"),
                                           ("low", "high", "fn"), ("high", "high", "tn")):
                confusion.append({"model": r["model"], "actual": actual, "predicted": predicted,
                                  "count": r[key], "selected": r["selected"]})
    save(spark.createDataFrame(confusion), result, "confusion", summary)

    min_group = int(c.get("minimum_error_group_reviews", 50))
    errors = (pred.groupBy("subcategory").agg(
        F.count(F.lit(1)).alias("test_reviews"), F.sum("label").cast("long").alias("low_reviews"),
        F.sum((F.col("pred") != F.col("label")).cast("int")).alias("errors"),
        F.sum(((F.col("label") == 1) & (F.col("pred") == 0)).cast("int")).alias("false_negatives"),
        F.sum(((F.col("label") == 0) & (F.col("pred") == 1)).cast("int")).alias("false_positives"))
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
    save(spark.createDataFrame(terms), result, "classification_top_terms", summary)

    for part in (train, valid, test):
        part.unpersist()
    best_test = next(r for r in metrics if r["model"] == name and r["split"] == "test")
    summary.update(selected_model=name, test_macro_f1=best_test["macro_f1"], test_pr_auc=best_test["pr_auc"],
                   threshold=best_test["threshold"],
                   note="Звёзды — слабая метка; метрики относятся к более позднему тестовому периоду.")
    print(f"classification: выбрана {name}, test macro-F1={best_test['macro_f1']}, PR-AUC={best_test['pr_auc']}")
    return summary
