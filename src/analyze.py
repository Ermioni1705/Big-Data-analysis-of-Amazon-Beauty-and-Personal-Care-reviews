"""Аналитические витрины по подготовленному Parquet (задачи 1–5).

Каждая витрина записывается через common.export в results/<mode>/<имя>/ (JSON Lines, один файл).
Публикуются только агрегаты: идентификаторы пользователей и тексты в витрины не попадают.
Выборки текстов для ручной проверки (задачи 3 и 4) лежат отдельно в results/<mode>/manual_check/
и в Elasticsearch не публикуются.

Обозначения: «низкая оценка» = 1–2 звезды, «высокая» = 4–5 звёзд.
Доля низких оценок = число отзывов с оценкой 1–2 / число отзывов с валидной оценкой.

Память: в кеш попадает только узкая проекция без текстов (base). Тексты читаются из Parquet
по мере надобности (задачи 3 и 5), чтобы полный массив не занимал оперативную память.
"""
import hashlib
import json
import math
import shutil
from types import SimpleNamespace

from pyspark import StorageLevel
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from .common import config, paths, write_json, measured, export

Z95 = 1.959964
# Ключ, который старая версия prepare давала пустому user_id: такие строки — не пользователь.
EMPTY_USER_KEY = hashlib.sha256(b"beauty-user:").hexdigest()

# ---------- явные схемы витрин, которые собираются из python-строк ----------

_S, _L, _D, _B = T.StringType(), T.LongType(), T.DoubleType(), T.BooleanType()


def _schema(*fields):
    return T.StructType([T.StructField(n, t, True) for n, t in fields])


SCHEMAS = {
    "user_threshold_sensitivity": _schema(
        ("min_reviews", _L), ("is_base_threshold", _B), ("users", _L), ("share_of_reviews", _D),
        ("users_mostly_low", _L), ("users_mostly_high", _L), ("share_mostly_low", _D),
        ("share_mostly_high", _D), ("median_low_share", _D)),
    "category_sensitivity": _schema(
        ("min_reviews", _L), ("is_base_threshold", _B), ("groups", _L), ("share_of_reviews", _D),
        ("worst_group", _S), ("worst_low_share", _D), ("best_group", _S), ("best_low_share", _D),
        ("top3", _S)),
    "aspect_by_rating": _schema(
        ("aspect", _S), ("rating", _L), ("reviews", _L), ("mentions", _L), ("share", _D)),
    "aspect_stats": _schema(
        ("aspect", _S), ("pattern", _S), ("low_reviews", _L), ("low_mentions", _L), ("low_share", _D),
        ("low_share_ci_low", _D), ("low_share_ci_high", _D), ("high_reviews", _L), ("high_mentions", _L),
        ("high_share", _D), ("high_share_ci_low", _D), ("high_share_ci_high", _D), ("ratio_low_to_high", _D)),
    "aspect_by_category": _schema(
        ("subcategory", _S), ("low_reviews", _L), ("aspect", _S), ("mentions", _L), ("share", _D)),
    "classification_metrics": _schema(
        ("model", _S), ("split", _S), ("status", _S), ("reason", _S), ("threshold", _D),
        ("macro_f1", _D), ("pr_auc", _D), ("roc_auc", _D), ("precision_low", _D), ("recall_low", _D),
        ("f1_low", _D), ("f1_high", _D), ("accuracy", _D), ("tp", _L), ("fp", _L), ("fn", _L), ("tn", _L),
        ("n", _L), ("low_share", _D), ("selected", _B)),
    "confusion": _schema(
        ("model", _S), ("actual", _S), ("predicted", _S), ("count", _L), ("selected", _B)),
    "classification_errors_by_category": _schema(
        ("subcategory", _S), ("test_reviews", _L), ("low_reviews", _L), ("errors", _L),
        ("false_negatives", _L), ("false_positives", _L), ("error_rate", _D), ("miss_rate_low", _D),
        ("enough_reviews", _B), ("model", _S)),
    "classification_top_terms": _schema(("term", _S), ("weight", _D), ("direction", _S)),
}

# Какие витрины и файлы ручной проверки создаёт каждая задача: перед запуском задачи они удаляются,
# чтобы от прошлого запуска (или при статусе skipped) не осталось устаревших результатов.
OUTPUTS = {
    1: ["monthly_stats", "user_activity", "user_threshold_sensitivity", "user_share_distribution"],
    2: ["category_stats", "category_sensitivity"],
    3: ["aspect_by_rating", "aspect_stats", "aspect_by_category", "manual_check/aspect_sample.json"],
    4: ["anomalies", "anomaly_series", "manual_check/anomaly_sample.json"],
    5: ["classification_metrics", "confusion", "classification_errors_by_category", "classification_top_terms"],
}


def _value(v, t):
    if v is None:
        return None
    if isinstance(t, T.DoubleType):
        v = float(v)
        return None if math.isnan(v) or math.isinf(v) else v
    if isinstance(t, T.LongType):
        return int(v)
    if isinstance(t, T.BooleanType):
        return bool(v)
    return str(v)


def table(spark, rows, name):
    """DataFrame с явной схемой: пустой список даёт пустую витрину с правильными полями."""
    schema = SCHEMAS[name]
    data = [tuple(_value(r.get(f.name), f.dataType) for f in schema.fields) for r in rows]
    return spark.createDataFrame(data, schema)


def clear_outputs(result, task):
    for name in OUTPUTS.get(task, []):
        p = result / name
        if p.is_dir():
            shutil.rmtree(p)
        elif p.exists():
            p.unlink()


# ---------- общие функции ----------

def wilson(k, n, z=Z95):
    """Интервал Уилсона для доли k/n (python-версия для малых таблиц)."""
    if not n:
        return None, None
    p = k / n
    d = 1 + z * z / n
    centre = (p + z * z / (2 * n)) / d
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return max(0.0, centre - half), min(1.0, centre + half)


def wilson_cols(k, n, prefix, z=Z95):
    """Интервал Уилсона как выражения Spark: <prefix>_ci_low, <prefix>_ci_high."""
    k, n = F.col(k).cast("double"), F.col(n).cast("double")
    p = k / n
    d = 1 + z * z / n
    centre = (p + z * z / (2 * n)) / d
    half = z * F.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return [F.greatest(F.lit(0.0), centre - half).alias(f"{prefix}_ci_low"),
            F.least(F.lit(1.0), centre + half).alias(f"{prefix}_ci_high")]


def low():
    return (F.col("rating") <= 2).cast("int")


def high():
    return (F.col("rating") >= 4).cast("int")


def ratio(k, n, digits=4):
    return round(k / n, digits) if n else None


def save(df, result, name, summary):
    """Маленькие витрины пишутся одним файлом; число строк фиксируется в сводке."""
    export(df.coalesce(1), result, name)
    rows = df.count()
    summary.setdefault("marts", {})[name] = rows
    return rows


def median_expr(arr):
    """Медиана массива чисел (SQL-выражение для Spark)."""
    s = f"array_sort({arr})"
    m = f"size({arr})"
    return (f"(element_at({s}, cast(floor(({m} + 1) / 2) as int)) + "
            f"element_at({s}, cast(ceil(({m} + 1) / 2) as int))) / 2")


def _doc(r):
    return ((r["title"] or "") + ". " + (r["text"] or "")).strip(". ")[:400]


# ---------- задача 1: динамика и поведение пользователей ----------

def task1(f, result, c):
    s = {}
    df, spark = f.base, f.spark
    first, last = df.agg(F.min("review_date"), F.max("review_date")).first()
    monthly = (df.groupBy("month").agg(
        F.count(F.lit(1)).alias("reviews"),
        F.round(F.avg("rating"), 4).alias("avg_rating"),
        F.sum(low()).alias("low_reviews"),
        F.sum(high()).alias("high_reviews"),
        F.sum(F.col("verified_purchase").cast("int")).alias("verified_reviews"))
        .select("*",
                F.date_format("month", "yyyy-MM").alias("period"),
                F.round(F.col("low_reviews") / F.col("reviews"), 4).alias("low_share"),
                F.round(F.col("high_reviews") / F.col("reviews"), 4).alias("high_share"),
                *wilson_cols("low_reviews", "reviews", "low_share"),
                # Неполный период: первый месяц начинается не с 1-го числа
                # или последний месяц заканчивается раньше своего последнего дня.
                (((F.col("month") == F.trunc(F.lit(first), "month")) & (F.dayofmonth(F.lit(first)) > 1)) |
                 ((F.col("month") == F.trunc(F.lit(last), "month")) & (F.lit(last) < F.last_day("month"))))
                .alias("is_partial"))
        .orderBy("month"))
    save(monthly, result, "monthly_stats", s)
    s["period"] = {"first_date": str(first), "last_date": str(last)}
    s["partial_months"] = [r["period"] for r in monthly.where("is_partial").select("period").collect()]

    # Поведение пользователей: только агрегаты, без идентификаторов.
    # Отзывы с пустым user_id не принадлежат одному «пользователю» и в эту статистику не входят.
    known = F.col("user_key").isNotNull() & (F.col("user_key") != EMPTY_USER_KEY)
    s["reviews_without_user"] = df.where(~known | F.col("user_key").isNull()).count()
    users = (df.where(known).groupBy("user_key").agg(
        F.count(F.lit(1)).alias("n"), F.avg("rating").alias("avg_rating"),
        F.sum(low()).alias("low"), F.sum(high()).alias("high"))
        .select("n", "avg_rating", "low", "high",  # сам ключ дальше не нужен
                (F.col("low") / F.col("n")).alias("low_share"),
                (F.col("high") / F.col("n")).alias("high_share"))
        .persist(StorageLevel.MEMORY_AND_DISK))
    attributed = users.agg(F.sum("n")).first()[0] or 0
    bucket = (F.when(F.col("n") == 1, "01: 1").when(F.col("n") == 2, "02: 2")
              .when(F.col("n") <= 4, "03: 3-4").when(F.col("n") <= 9, "04: 5-9")
              .when(F.col("n") <= 19, "05: 10-19").when(F.col("n") <= 49, "06: 20-49").otherwise("07: 50+"))
    activity = (users.groupBy(bucket.alias("bucket")).agg(
        F.count(F.lit(1)).alias("users"), F.sum("n").alias("reviews"),
        F.sum("low").alias("low_reviews"), F.sum("high").alias("high_reviews"))
        .select(F.substring("bucket", 5, 10).alias("reviews_per_user"), F.col("bucket").alias("sort_key"),
                "users", "reviews",
                F.round(F.col("reviews") / F.lit(max(attributed, 1)), 4).alias("share_of_reviews"),
                F.round(F.col("low_reviews") / F.col("reviews"), 4).alias("low_share"),
                F.round(F.col("high_reviews") / F.col("reviews"), 4).alias("high_share"))
        .orderBy("sort_key"))
    save(activity, result, "user_activity", s)

    # Чувствительность к порогу минимального числа отзывов пользователя.
    base = int(c.get("minimum_user_reviews", 10))
    rows = []
    for t in sorted({max(2, base // 2), base, base * 2, base * 5}):
        r = users.where(F.col("n") >= t).agg(
            F.count(F.lit(1)).alias("users"), F.sum("n").alias("reviews"),
            F.sum((F.col("low_share") >= 0.5).cast("int")).alias("mostly_low"),
            F.sum((F.col("high_share") >= 0.9).cast("int")).alias("mostly_high"),
            F.expr("percentile_approx(low_share, 0.5)").alias("median_low_share")).first()
        u = r["users"] or 0
        rows.append({"min_reviews": t, "is_base_threshold": t == base, "users": u,
                     "share_of_reviews": ratio(r["reviews"] or 0, attributed),
                     "users_mostly_low": r["mostly_low"] or 0, "users_mostly_high": r["mostly_high"] or 0,
                     "share_mostly_low": ratio(r["mostly_low"] or 0, u),
                     "share_mostly_high": ratio(r["mostly_high"] or 0, u),
                     "median_low_share": r["median_low_share"]})
    save(table(spark, rows, "user_threshold_sensitivity"), result, "user_threshold_sensitivity", s)

    # Распределение долей низких и высоких оценок у пользователей с n >= base.
    eligible = users.where(F.col("n") >= base)
    to_bin = lambda col: F.least(F.floor(F.col(col) * 10), F.lit(9)).cast("int")
    lo = eligible.groupBy(to_bin("low_share").alias("bin")).agg(F.count(F.lit(1)).alias("users_by_low_share"))
    hi = eligible.groupBy(to_bin("high_share").alias("bin")).agg(F.count(F.lit(1)).alias("users_by_high_share"))
    bins = spark.range(10).select(F.col("id").cast("int").alias("bin"))
    hist = (bins.join(lo, "bin", "left").join(hi, "bin", "left").fillna(0)
            .select((F.col("bin") / 10).alias("share_from"), ((F.col("bin") + 1) / 10).alias("share_to"),
                    "users_by_low_share", "users_by_high_share", F.lit(base).alias("min_reviews"))
            .orderBy("share_from"))
    save(hist, result, "user_share_distribution", s)
    users.unpersist()
    s["min_user_reviews"] = base
    s["reviews_with_user"] = attributed
    s["note"] = ("Доля 'в основном низких' = доля пользователей с low_share >= 0.5, "
                 "'в основном высоких' = high_share >= 0.9 среди пользователей с n >= порога. "
                 "Отзывы с пустым user_id исключены из статистики пользователей (reviews_without_user).")
    return s


# ---------- задача 2: подкатегории ----------

def task2(f, result, c):
    s = {}
    df = f.base
    threshold = int(c["minimum_category_reviews"])
    g = (df.groupBy("subcategory").agg(
        F.count(F.lit(1)).alias("reviews"), F.round(F.avg("rating"), 4).alias("avg_rating"),
        *[F.sum((F.col("rating") == k).cast("int")).alias(f"r{k}") for k in range(1, 6)],
        F.sum(low()).alias("low_reviews")))
    cats = (g.select("*",
                     *[F.round(F.col(f"r{k}") / F.col("reviews"), 4).alias(f"r{k}_share") for k in range(1, 6)],
                     F.round(F.col("low_reviews") / F.col("reviews"), 4).alias("low_share"),
                     *wilson_cols("low_reviews", "reviews", "low_share"),
                     ((F.col("reviews") >= threshold) & (F.col("subcategory") != "Unknown")).alias("included"),
                     F.lit(threshold).alias("min_reviews"))
            .orderBy(F.desc("low_share")))
    save(cats, result, "category_stats", s)

    # Чувствительность: какие группы проходят порог и меняется ли картина.
    table_rows = [r.asDict() for r in g.collect() if r["subcategory"] != "Unknown"]
    known = sum(r["reviews"] for r in table_rows)
    rows = []
    for t in sorted({0, threshold // 2, threshold, threshold * 2, threshold * 5}):
        inc = sorted((r for r in table_rows if r["reviews"] >= t),
                     key=lambda r: r["low_reviews"] / r["reviews"], reverse=True)
        rows.append({"min_reviews": t, "is_base_threshold": t == threshold, "groups": len(inc),
                     "share_of_reviews": ratio(sum(r["reviews"] for r in inc), known),
                     "worst_group": inc[0]["subcategory"] if inc else None,
                     "worst_low_share": ratio(inc[0]["low_reviews"], inc[0]["reviews"]) if inc else None,
                     "best_group": inc[-1]["subcategory"] if inc else None,
                     "best_low_share": ratio(inc[-1]["low_reviews"], inc[-1]["reviews"]) if inc else None,
                     "top3": ", ".join(r["subcategory"] for r in inc[:3])})
    save(table(f.spark, rows, "category_sensitivity"), result, "category_sensitivity", s)
    s["min_reviews"] = threshold
    s["groups_total"] = len(table_rows)
    s["groups_included"] = sum(1 for r in table_rows if r["reviews"] >= threshold)
    s["note"] = "Интервалы Уилсона — описательный ориентир: отзывы одного товара могут быть зависимы."
    return s


# ---------- задача 3: аспекты недовольства ----------

def task3(f, result, c):
    s = {}
    spark = f.spark
    aspects = c["aspects"]
    text = F.lower(F.concat_ws(" ", "title", "text"))
    # Тексты не кешируются: читаются из Parquet один раз для агрегатов.
    flags = f.full.select("rating", "subcategory", "title", "text",
                          *[text.rlike(rx).alias(a) for a, rx in aspects.items()])
    # Один проход: подкатегория × оценка. Из него собираются и сравнение групп, и тепловая карта.
    grid = (flags.groupBy("subcategory", "rating")
            .agg(F.count(F.lit(1)).alias("reviews"), *[F.sum(F.col(a).cast("int")).alias(a) for a in aspects])
            .collect())
    by_rating = {}
    for r in grid:
        acc = by_rating.setdefault(r["rating"], {"reviews": 0, **{a: 0 for a in aspects}})
        acc["reviews"] += r["reviews"]
        for a in aspects:
            acc[a] += r[a] or 0
    rows, compare = [], []
    for a in aspects:
        for rating in sorted(by_rating):
            r = by_rating[rating]
            rows.append({"aspect": a, "rating": rating, "reviews": r["reviews"], "mentions": r[a],
                         "share": ratio(r[a], r["reviews"])})
        lo_n = sum(r["reviews"] for k, r in by_rating.items() if k <= 2)
        lo_m = sum(r[a] for k, r in by_rating.items() if k <= 2)
        hi_n = sum(r["reviews"] for k, r in by_rating.items() if k >= 4)
        hi_m = sum(r[a] for k, r in by_rating.items() if k >= 4)
        lo_p, hi_p = ratio(lo_m, lo_n, 6), ratio(hi_m, hi_n, 6)
        lo_ci, hi_ci = wilson(lo_m, lo_n), wilson(hi_m, hi_n)
        compare.append({"aspect": a, "pattern": aspects[a],
                        "low_reviews": lo_n, "low_mentions": lo_m, "low_share": ratio(lo_m, lo_n),
                        "low_share_ci_low": lo_ci[0], "low_share_ci_high": lo_ci[1],
                        "high_reviews": hi_n, "high_mentions": hi_m, "high_share": ratio(hi_m, hi_n),
                        "high_share_ci_low": hi_ci[0], "high_share_ci_high": hi_ci[1],
                        "ratio_low_to_high": round(lo_p / hi_p, 3) if lo_p is not None and hi_p else None})
    save(table(spark, rows, "aspect_by_rating"), result, "aspect_by_rating", s)
    save(table(spark, compare, "aspect_stats"), result, "aspect_stats", s)

    # Тепловая карта «аспект × подкатегория» по низким оценкам.
    min_low = int(c["minimum_category_reviews"])
    low_by_cat = {}
    for r in grid:
        if r["rating"] <= 2:
            acc = low_by_cat.setdefault(r["subcategory"], {"low_reviews": 0, **{a: 0 for a in aspects}})
            acc["low_reviews"] += r["reviews"]
            for a in aspects:
                acc[a] += r[a] or 0
    heat = [{"subcategory": cat, "low_reviews": v["low_reviews"], "aspect": a, "mentions": v[a],
             "share": ratio(v[a], v["low_reviews"])}
            for cat, v in sorted(low_by_cat.items()) if v["low_reviews"] >= min_low for a in aspects]
    save(table(spark, heat, "aspect_by_category"), result, "aspect_by_category", s)

    # Выборка для ручной проверки словаря (не публикуется). Берётся из ограниченной случайной
    # подвыборки, а не из всего массива: на полных данных это одна дополнительная выборка вместо семи.
    total = sum(r["reviews"] for r in by_rating.values())
    fraction = min(1.0, 200000 / total) if total else 1.0
    pool = flags.sample(fraction=fraction, seed=42).persist(StorageLevel.MEMORY_AND_DISK)
    sample = {}
    for a in aspects:
        picked = []
        for name, cond in (("low_with_mention", (F.col("rating") <= 2) & F.col(a)),
                           ("high_with_mention", (F.col("rating") >= 4) & F.col(a))):
            for r in pool.where(cond).orderBy(F.rand(42)).limit(10).collect():
                picked.append({"group": name, "rating": r["rating"], "text": _doc(r), "relevant": None})
        sample[a] = picked
    none_found = ~F.greatest(*[F.col(a) for a in aspects]) if aspects else F.lit(True)
    sample["_missed_check"] = [{"rating": r["rating"], "text": _doc(r), "aspects_actually_present": None}
                               for r in pool.where((F.col("rating") <= 2) & none_found)
                               .orderBy(F.rand(7)).limit(15).collect()]
    pool.unpersist()
    write_json(result / "manual_check" / "aspect_sample.json", sample)
    s["note"] = ("Упоминание аспекта не означает негатив к нему. Выборка для ручной проверки: "
                 "manual_check/aspect_sample.json (поле relevant заполняется вручную).")
    return s


# ---------- задача 4: аномальные изменения ----------

def task4(f, result, c):
    s = {}
    df = f.base
    min_n = int(c["minimum_product_month_reviews"])
    min_hist = int(c["minimum_history_months"])
    z_limit = float(c["anomaly_z"])
    min_low = int(c.get("minimum_anomaly_low_reviews", 3))

    pm = (df.groupBy("parent_asin", "month").agg(
        F.count(F.lit(1)).alias("reviews"), F.sum(low()).alias("low_reviews"),
        F.first("subcategory").alias("subcategory"))
        .where(F.col("reviews") >= min_n)  # правило малых чисел: месяцы с малым n не оцениваются
        .withColumn("low_share", F.col("low_reviews") / F.col("reviews")))
    w = Window.partitionBy("parent_asin").orderBy("month").rowsBetween(Window.unboundedPreceding, -1)
    hist = pm.withColumn("hist", F.collect_list("low_share").over(w)) \
             .withColumn("history_months", F.size("hist"))
    scored = (hist.where(F.col("history_months") >= min_hist)
              .withColumn("baseline_median", F.expr(median_expr("hist")))
              .withColumn("abs_dev", F.expr("transform(hist, x -> abs(x - baseline_median))"))
              .withColumn("baseline_mad", F.expr(median_expr("abs_dev")))
              # Нулевой MAD: масштаб не меньше биномиальной ошибки при p0 = медиана, ограниченная [1/n, 1-1/n].
              .withColumn("p0", F.least(F.greatest(F.col("baseline_median"), 1 / F.col("reviews")),
                                        1 - 1 / F.col("reviews")))
              .withColumn("scale", F.greatest(1.4826 * F.col("baseline_mad"),
                                              F.sqrt(F.col("p0") * (1 - F.col("p0")) / F.col("reviews"))))
              .withColumn("z_score", (F.col("low_share") - F.col("baseline_median")) / F.col("scale"))
              .withColumn("is_anomaly", (F.col("z_score") >= z_limit) & (F.col("low_reviews") >= min_low))
              .drop("hist", "abs_dev", "p0")
              .persist(StorageLevel.MEMORY_AND_DISK))
    titles = f.products.select("parent_asin", "product_title")
    flagged = (scored.where("is_anomaly").join(titles, "parent_asin", "left")
               .select("parent_asin", "product_title", "subcategory", "month",
                       F.date_format("month", "yyyy-MM").alias("period"), "reviews", "low_reviews",
                       F.round("low_share", 4).alias("low_share"),
                       F.round("baseline_median", 4).alias("baseline_median"),
                       F.round("baseline_mad", 4).alias("baseline_mad"), F.round("z_score", 2).alias("z_score"),
                       "history_months", "is_anomaly")
               .orderBy(F.desc("z_score")))
    n_flags = save(flagged, result, "anomalies", s)
    # Временные ряды для графика: все оцениваемые месяцы товаров, где есть хотя бы один сигнал.
    series = (pm.join(flagged.select("parent_asin").distinct(), "parent_asin")
              .join(scored.select("parent_asin", "month", "baseline_median", "z_score", "is_anomaly"),
                    ["parent_asin", "month"], "left")
              .join(titles, "parent_asin", "left")
              .select("parent_asin", "product_title", "subcategory", "month",
                      F.date_format("month", "yyyy-MM").alias("period"), "reviews", "low_reviews",
                      F.round("low_share", 4).alias("low_share"),
                      F.round("baseline_median", 4).alias("baseline_median"),
                      F.round("z_score", 2).alias("z_score"),
                      F.coalesce("is_anomaly", F.lit(False)).alias("is_anomaly"))
              .orderBy("parent_asin", "month"))
    save(series, result, "anomaly_series", s)

    agg = scored.agg(F.countDistinct("parent_asin").alias("products"), F.count(F.lit(1)).alias("months")).first()
    s.update(products_checked=agg["products"], product_months_checked=agg["months"], anomalies=n_flags,
             rule={"min_reviews_per_month": min_n, "min_history_months": min_hist, "z_limit": z_limit,
                   "min_low_reviews": min_low,
                   "scale": "max(1.4826*MAD, sqrt(p0*(1-p0)/n)), p0 = медиана, ограниченная [1/n, 1-1/n]",
                   "baseline": "медиана доли низких оценок за все предыдущие оцениваемые месяцы товара"})

    # Примеры отзывов из пяти самых сильных сигналов для ручной проверки причин (не публикуется).
    # Один проход по текстам: соединение с небольшим списком (товар, месяц).
    top = flagged.limit(5).collect()
    checks = []
    if top:
        keys = f.spark.createDataFrame([(r["parent_asin"], r["month"]) for r in top],
                                       "parent_asin string, month date")
        pick = Window.partitionBy("parent_asin", "month").orderBy(F.rand(1))
        texts = (f.full.where(F.col("rating") <= 2).join(F.broadcast(keys), ["parent_asin", "month"])
                 .withColumn("i", F.row_number().over(pick)).where("i <= 5")
                 .select("parent_asin", "month", "title", "text").collect())
        for r in top:
            checks.append({"parent_asin": r["parent_asin"], "product_title": r["product_title"],
                           "period": r["period"], "low_share": r["low_share"],
                           "baseline_median": r["baseline_median"], "z_score": r["z_score"],
                           "examples": [_doc(t) for t in texts
                                        if t["parent_asin"] == r["parent_asin"] and t["month"] == r["month"]],
                           "probable_cause": None})
    write_json(result / "manual_check" / "anomaly_sample.json", checks)
    scored.unpersist()
    s["note"] = "Разметки нет, поэтому точность детектора не заявляется; см. manual_check/anomaly_sample.json."
    return s


# ---------- задача 5: классификация ----------

def task5(f, result, c, max_training_rows):
    from .classifier import run as classify
    return classify(f.full, result, c, max_training_rows)


TASKS = {1: task1, 2: task2, 3: task3, 4: task4}
BASE_COLUMNS = ["user_key", "parent_asin", "rating", "month", "review_date", "subcategory", "verified_purchase"]


def tune(spark, mode):
    """На полном массиве 8 shuffle-разделов дают слишком крупные разделы; AQE потом сольёт лишние."""
    if mode == "full":
        current = int(spark.conf.get("spark.sql.shuffle.partitions"))
        spark.conf.set("spark.sql.shuffle.partitions", str(max(current, 200)))


def run(spark, mode, tasks, max_training_rows):
    data, result = paths(mode)
    source = data / "processed" / "reviews"
    if not source.exists():
        raise FileNotFoundError(f"Нет {source}; сначала выполните prepare")
    tune(spark, mode)
    c = config()
    full = spark.read.parquet(str(source))
    # В кеш — только узкая проекция без текстов; при нехватке памяти Spark выгружает её на диск.
    base = full.select(*BASE_COLUMNS)

    if mode != "full":
        base = base.persist(StorageLevel.MEMORY_AND_DISK)
    products_path = data / "processed" / "products"
    products = (spark.read.parquet(str(products_path)) if products_path.exists()
                else spark.createDataFrame([], "parent_asin string, product_title string"))
    frames = SimpleNamespace(spark=spark, full=full, base=base, products=products)
    summary = {"mode": mode, "rows": base.count(), "tasks": {}}
    try:
        for t in tasks:
            clear_outputs(result, t)
            summary["tasks"][str(t)] = {"status": "running"}
            try:
                with measured(mode, f"analyze_task{t}") as log:
                    out = task5(frames, result, c, max_training_rows) if t == 5 else TASKS[t](frames, result, c)
                    out.setdefault("status", "ok")
                    summary["tasks"][str(t)] = out
                    log["marts"] = out.get("marts", {})
            except Exception as e:
                summary["tasks"][str(t)] = {"status": "failed", "error": str(e).splitlines()[0][:500]}
                raise
    finally:
        base.unpersist()
        old = result / "analysis_summary.json"
        if old.exists():  # частичный запуск (--tasks) не стирает сводку других задач
            prev = json.loads(old.read_text(encoding="utf-8"))
            merged = prev.get("tasks", {})
            merged.update(summary["tasks"])
            summary["tasks"] = merged
        write_json(old, summary)
    print("analyze: витрины в", result)
    return summary
