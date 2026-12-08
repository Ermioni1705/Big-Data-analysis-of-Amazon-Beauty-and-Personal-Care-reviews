"""Аналитические витрины по подготовленному Parquet (задачи 1–5).

Каждая витрина записывается через common.export в results/<mode>/<имя>/ (JSON Lines, один файл).
Публикуются только агрегаты: идентификаторы пользователей и тексты в витрины не попадают.
Выборки текстов для ручной проверки (задачи 3 и 4) лежат отдельно в results/<mode>/manual_check/
и в Elasticsearch не публикуются.

Обозначения: «низкая оценка» = 1–2 звезды, «высокая» = 4–5 звёзд.
Доля низких оценок = число отзывов с оценкой 1–2 / число отзывов с валидной оценкой.
"""
import math

from pyspark.sql import Window
from pyspark.sql import functions as F

from .common import config, paths, write_json, measured, export

Z95 = 1.959964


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


# ---------- задача 1: динамика и поведение пользователей ----------

def task1(df, result, c):
    s = {}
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
    users = (df.groupBy("user_key").agg(
        F.count(F.lit(1)).alias("n"), F.avg("rating").alias("avg_rating"),
        F.sum(low()).alias("low"), F.sum(high()).alias("high"))
        .select("*", (F.col("low") / F.col("n")).alias("low_share"),
                (F.col("high") / F.col("n")).alias("high_share"))
        .cache())
    total_reviews = df.count()
    bucket = (F.when(F.col("n") == 1, "01: 1").when(F.col("n") == 2, "02: 2")
              .when(F.col("n") <= 4, "03: 3-4").when(F.col("n") <= 9, "04: 5-9")
              .when(F.col("n") <= 19, "05: 10-19").when(F.col("n") <= 49, "06: 20-49").otherwise("07: 50+"))
    activity = (users.groupBy(bucket.alias("bucket")).agg(
        F.count(F.lit(1)).alias("users"), F.sum("n").alias("reviews"),
        F.sum("low").alias("low_reviews"), F.sum("high").alias("high_reviews"))
        .select(F.substring("bucket", 5, 10).alias("reviews_per_user"), F.col("bucket").alias("sort_key"),
                "users", "reviews",
                F.round(F.col("reviews") / F.lit(total_reviews), 4).alias("share_of_reviews"),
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
                     "share_of_reviews": round((r["reviews"] or 0) / max(total_reviews, 1), 4),
                     "users_mostly_low": r["mostly_low"] or 0, "users_mostly_high": r["mostly_high"] or 0,
                     "share_mostly_low": round((r["mostly_low"] or 0) / u, 4) if u else None,
                     "share_mostly_high": round((r["mostly_high"] or 0) / u, 4) if u else None,
                     "median_low_share": r["median_low_share"]})
    spark = df.sparkSession
    save(spark.createDataFrame(rows), result, "user_threshold_sensitivity", s)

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
    s["note"] = ("Доля 'в основном низких' = доля пользователей с low_share >= 0.5, "
                 "'в основном высоких' = high_share >= 0.9 среди пользователей с n >= порога.")
    return s


# ---------- задача 2: подкатегории ----------

def task2(df, result, c):
    s = {}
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
    table = [r.asDict() for r in g.collect() if r["subcategory"] != "Unknown"]
    known = sum(r["reviews"] for r in table)
    rows = []
    for t in sorted({0, threshold // 2, threshold, threshold * 2, threshold * 5}):
        inc = sorted((r for r in table if r["reviews"] >= t),
                     key=lambda r: r["low_reviews"] / r["reviews"], reverse=True)
        rows.append({"min_reviews": t, "is_base_threshold": t == threshold, "groups": len(inc),
                     "share_of_reviews": round(sum(r["reviews"] for r in inc) / max(known, 1), 4),
                     "worst_group": inc[0]["subcategory"] if inc else None,
                     "worst_low_share": round(inc[0]["low_reviews"] / inc[0]["reviews"], 4) if inc else None,
                     "best_group": inc[-1]["subcategory"] if inc else None,
                     "best_low_share": round(inc[-1]["low_reviews"] / inc[-1]["reviews"], 4) if inc else None,
                     "top3": ", ".join(r["subcategory"] for r in inc[:3])})
    save(df.sparkSession.createDataFrame(rows), result, "category_sensitivity", s)
    s["min_reviews"] = threshold
    s["groups_total"] = len(table)
    s["groups_included"] = sum(1 for r in table if r["reviews"] >= threshold)
    s["note"] = "Интервалы Уилсона — описательный ориентир: отзывы одного товара могут быть зависимы."
    return s


# ---------- задача 3: аспекты недовольства ----------

def task3(df, result, c):
    s = {}
    aspects = c["aspects"]
    text = F.lower(F.concat_ws(" ", "title", "text"))
    flags = df.select("rating", "subcategory", "title", "text",
                      *[text.rlike(rx).alias(a) for a, rx in aspects.items()])
    by_rating = (flags.groupBy("rating").agg(F.count(F.lit(1)).alias("reviews"),
                                             *[F.sum(F.col(a).cast("int")).alias(a) for a in aspects])
                 .collect())
    rows, compare = [], []
    for a in aspects:
        for r in by_rating:
            rows.append({"aspect": a, "rating": r["rating"], "reviews": r["reviews"], "mentions": r[a],
                         "share": round(r[a] / r["reviews"], 4)})
        lo_n = sum(r["reviews"] for r in by_rating if r["rating"] <= 2)
        lo_m = sum(r[a] for r in by_rating if r["rating"] <= 2)
        hi_n = sum(r["reviews"] for r in by_rating if r["rating"] >= 4)
        hi_m = sum(r[a] for r in by_rating if r["rating"] >= 4)
        lo_p, hi_p = lo_m / lo_n if lo_n else None, hi_m / hi_n if hi_n else None
        lo_ci, hi_ci = wilson(lo_m, lo_n), wilson(hi_m, hi_n)
        compare.append({"aspect": a, "pattern": aspects[a],
                        "low_reviews": lo_n, "low_mentions": lo_m, "low_share": round(lo_p, 4) if lo_p is not None else None,
                        "low_share_ci_low": lo_ci[0], "low_share_ci_high": lo_ci[1],
                        "high_reviews": hi_n, "high_mentions": hi_m,
                        "high_share": round(hi_p, 4) if hi_p is not None else None,
                        "high_share_ci_low": hi_ci[0], "high_share_ci_high": hi_ci[1],
                        "ratio_low_to_high": round(lo_p / hi_p, 3) if lo_p is not None and hi_p else None})
    spark = df.sparkSession
    save(spark.createDataFrame(sorted(rows, key=lambda r: (r["aspect"], r["rating"]))), result, "aspect_by_rating", s)
    save(spark.createDataFrame(compare), result, "aspect_stats", s)

    # Тепловая карта «аспект × подкатегория» по низким оценкам.
    heat = (flags.where("rating <= 2").groupBy("subcategory")
            .agg(F.count(F.lit(1)).alias("low_reviews"), *[F.sum(F.col(a).cast("int")).alias(a) for a in aspects])
            .where(F.col("low_reviews") >= int(c["minimum_category_reviews"])))
    stack = ", ".join(f"'{a}', `{a}`" for a in aspects)
    heat = heat.select("subcategory", "low_reviews",
                       F.expr(f"stack({len(aspects)}, {stack}) as (aspect, mentions)"))
    save(heat.select("*", F.round(F.col("mentions") / F.col("low_reviews"), 4).alias("share")),
         result, "aspect_by_category", s)

    # Выборка для ручной проверки словаря (не публикуется).
    sample = {}
    for a in aspects:
        picked = []
        for name, cond in (("low_with_mention", (F.col("rating") <= 2) & F.col(a)),
                           ("high_with_mention", (F.col("rating") >= 4) & F.col(a))):
            for r in flags.where(cond).orderBy(F.rand(42)).limit(10).collect():
                picked.append({"group": name, "rating": r["rating"],
                               "text": (r["title"] + ". " + r["text"])[:400],
                               "relevant": None})
        sample[a] = picked
    sample["_missed_check"] = [{"rating": r["rating"], "text": (r["title"] + ". " + r["text"])[:400],
                                "aspects_actually_present": None}
                               for r in flags.where((F.col("rating") <= 2) &
                                                    ~F.greatest(*[F.col(a) for a in aspects]))
                               .orderBy(F.rand(7)).limit(15).collect()]
    write_json(result / "manual_check" / "aspect_sample.json", sample)
    s["note"] = ("Упоминание аспекта не означает негатив к нему. Выборка для ручной проверки: "
                 "manual_check/aspect_sample.json (поле relevant заполняется вручную).")
    return s


# ---------- задача 4: аномальные изменения ----------

def task4(df, result, c):
    s = {}
    min_n = int(c["minimum_product_month_reviews"])
    min_hist = int(c["minimum_history_months"])
    z_limit = float(c["anomaly_z"])
    min_low = int(c.get("minimum_anomaly_low_reviews", 3))

    pm = (df.groupBy("parent_asin", "month").agg(
        F.count(F.lit(1)).alias("reviews"), F.sum(low()).alias("low_reviews"),
        F.first("product_title", ignorenulls=True).alias("product_title"),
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
              # Нулевой MAD: масштаб не меньше биномиальной ошибки при p0 = max(медиана, 1/n).
              .withColumn("p0", F.least(F.greatest(F.col("baseline_median"), 1 / F.col("reviews")), 1 - 1 / F.col("reviews")))
              .withColumn("scale", F.greatest(1.4826 * F.col("baseline_mad"),
                                              F.sqrt(F.col("p0") * (1 - F.col("p0")) / F.col("reviews"))))
              .withColumn("z_score", (F.col("low_share") - F.col("baseline_median")) / F.col("scale"))
              .withColumn("is_anomaly", (F.col("z_score") >= z_limit) & (F.col("low_reviews") >= min_low))
              .drop("hist", "abs_dev", "p0")
              .cache())
    cols = ["parent_asin", "product_title", "subcategory", "month",
            F.date_format("month", "yyyy-MM").alias("period"), "reviews", "low_reviews",
            F.round("low_share", 4).alias("low_share"), F.round("baseline_median", 4).alias("baseline_median"),
            F.round("baseline_mad", 4).alias("baseline_mad"), F.round("z_score", 2).alias("z_score"),
            "history_months", "is_anomaly"]
    flagged = scored.where("is_anomaly").select(*cols).orderBy(F.desc("z_score"))
    n_flags = save(flagged, result, "anomalies", s)
    # Временные ряды для графика: все оцениваемые месяцы товаров, где есть хотя бы один сигнал.
    series = pm.join(flagged.select("parent_asin").distinct(), "parent_asin") \
               .join(scored.select("parent_asin", "month", "baseline_median", "z_score", "is_anomaly"),
                     ["parent_asin", "month"], "left") \
               .select("parent_asin", "product_title", "subcategory", "month",
                       F.date_format("month", "yyyy-MM").alias("period"), "reviews", "low_reviews",
                       F.round("low_share", 4).alias("low_share"), F.round("baseline_median", 4).alias("baseline_median"),
                       F.round("z_score", 2).alias("z_score"),
                       F.coalesce("is_anomaly", F.lit(False)).alias("is_anomaly")) \
               .orderBy("parent_asin", "month")
    save(series, result, "anomaly_series", s)

    agg = scored.agg(F.countDistinct("parent_asin").alias("products"), F.count(F.lit(1)).alias("months")).first()
    s.update(products_checked=agg["products"], product_months_checked=agg["months"], anomalies=n_flags,
             rule={"min_reviews_per_month": min_n, "min_history_months": min_hist, "z_limit": z_limit,
                   "min_low_reviews": min_low,
                   "scale": "max(1.4826*MAD, sqrt(p0*(1-p0)/n)), p0 = max(медиана, 1/n)",
                   "baseline": "медиана доли низких оценок за все предыдущие оцениваемые месяцы товара"})

    # Примеры отзывов из отмеченных месяцев для ручной проверки причин (не публикуется).
    top = flagged.limit(5).collect()
    checks = []
    for r in top:
        texts = (df.where((F.col("parent_asin") == r["parent_asin"]) & (F.col("month") == r["month"]) &
                          (F.col("rating") <= 2))
                 .orderBy(F.rand(1)).limit(5).select("rating", "title", "text").collect())
        checks.append({"parent_asin": r["parent_asin"], "product_title": r["product_title"], "period": r["period"],
                       "low_share": r["low_share"], "baseline_median": r["baseline_median"], "z_score": r["z_score"],
                       "examples": [(t["title"] + ". " + t["text"])[:400] for t in texts],
                       "probable_cause": None})
    write_json(result / "manual_check" / "anomaly_sample.json", checks)
    scored.unpersist()
    s["note"] = "Разметки нет, поэтому точность детектора не заявляется; см. manual_check/anomaly_sample.json."
    return s


# ---------- задача 5: классификация ----------

def task5(df, result, c, max_training_rows):
    from .classifier import run as classify
    return classify(df, result, c, max_training_rows)


TASKS = {1: task1, 2: task2, 3: task3, 4: task4}


def run(spark, mode, tasks, max_training_rows):
    data, result = paths(mode)
    source = data / "processed" / "reviews"
    if not source.exists():
        raise FileNotFoundError(f"Нет {source}; сначала выполните prepare")
    c = config()
    df = spark.read.parquet(str(source)).cache()
    summary = {"mode": mode, "rows": df.count(), "tasks": {}}
    try:
        for t in tasks:
            with measured(mode, f"analyze_task{t}") as log:
                if t == 5:
                    out = task5(df, result, c, max_training_rows)
                else:
                    out = TASKS[t](df, result, c)
                summary["tasks"][str(t)] = out
                log["marts"] = out.get("marts", {})
    finally:
        df.unpersist()
        old = result / "analysis_summary.json"
        if old.exists():  # частичный запуск (--tasks) не стирает сводку других задач
            import json
            prev = json.loads(old.read_text(encoding="utf-8"))
            prev.get("tasks", {}).update(summary["tasks"])
            summary["tasks"] = prev.get("tasks", summary["tasks"])
        write_json(old, summary)
    print("analyze: витрины в", result)
    return summary
