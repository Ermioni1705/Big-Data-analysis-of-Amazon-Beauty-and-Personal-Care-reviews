"""Подготовка: очистка, дедупликация, обезличивание, нормализация карточек, соединение и Parquet.

Вход:  data/<mode>/raw/reviews.jsonl и meta.jsonl (pilot, demo)
       или data/<mode>/raw/reviews/part-*.jsonl и meta/part-*.jsonl (full).
Выход: data/<mode>/processed/reviews/  — Parquet, разбит по year;
       data/<mode>/processed/products/ — Parquet, одна строка на parent_asin;
       results/<mode>/quality.json и обновлённый data_manifest.json (storage.snapshot).
"""
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql import types as T

from .common import paths, write_json, measured
from . import storage

REVIEW_SCHEMA = T.StructType([
    T.StructField("rating", T.DoubleType()),
    T.StructField("title", T.StringType()),
    T.StructField("text", T.StringType()),
    T.StructField("asin", T.StringType()),
    T.StructField("parent_asin", T.StringType()),
    T.StructField("user_id", T.StringType()),
    T.StructField("timestamp", T.LongType()),
    T.StructField("helpful_vote", T.LongType()),
    T.StructField("verified_purchase", T.BooleanType()),
    T.StructField("_corrupt_record", T.StringType()),
])
META_SCHEMA = T.StructType([
    T.StructField("parent_asin", T.StringType()),
    T.StructField("main_category", T.StringType()),
    T.StructField("title", T.StringType()),
    T.StructField("categories", T.ArrayType(T.StringType())),
    T.StructField("rating_number", T.LongType()),
    T.StructField("store", T.StringType()),
    T.StructField("_corrupt_record", T.StringType()),
])
UNKNOWN = "Unknown"
SEP = "\u001f"  # разделитель полей ключа дедупликации; в обычном тексте не встречается


def source(raw, kind):
    """Каталог порций (full) или одиночный файл (pilot, demo)."""
    folder, single = Path(raw) / kind, Path(raw) / f"{kind}.jsonl"
    if folder.is_dir() and any(folder.glob("part-*.jsonl")):
        return str(folder / "part-*.jsonl")
    if single.exists():
        return str(single)
    raise FileNotFoundError(f"Нет исходных данных {kind} в {raw}; сначала выполните download")


def read_json(spark, path, schema):
    return (spark.read.schema(schema)
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .json(path))


def _blank(c):
    return F.col(c).isNull() | (F.trim(F.col(c)) == "")


def _str(c):
    return F.coalesce(F.col(c).cast("string"), F.lit(""))


def flag_reviews(df):
    """Добавляет флаги проблем. Строка валидна, если ни один из флагов bad_* / no_product_key не выставлен."""
    return df.select(
        "*",
        F.col("_corrupt_record").isNotNull().alias("bad_json"),
        (F.col("rating").isNull() | ~F.col("rating").isin(1.0, 2.0, 3.0, 4.0, 5.0)).alias("bad_rating"),
        (F.col("timestamp").isNull() | (F.col("timestamp") <= 0)).alias("bad_time"),
        _blank("parent_asin").alias("no_product_key"),
        (_blank("title") & _blank("text")).alias("no_text"),
    )


def _invalid():
    return F.col("bad_json") | F.col("bad_rating") | F.col("bad_time") | F.col("no_product_key")


def input_counters(flagged):
    """Один проход по исходным данным: сколько строк отброшено и почему."""
    ok_json = ~F.col("bad_json")
    n = lambda cond: F.sum(cond.cast("int"))
    return flagged.agg(
        F.count(F.lit(1)).alias("input_rows"),
        n(F.col("bad_json")).alias("corrupt_json"),
        n(ok_json & F.col("bad_rating")).alias("invalid_rating"),
        n(ok_json & F.col("bad_time")).alias("missing_timestamp"),
        n(ok_json & F.col("no_product_key")).alias("missing_parent_asin"),
        n(~_invalid() & F.col("no_text")).alias("valid_without_text"),
        n(~_invalid() & _blank("user_id")).alias("valid_without_user_id"),
        n(~_invalid()).alias("valid_rows"),
    ).first().asDict()


def clean_reviews(flagged):
    key = F.sha2(F.concat_ws(SEP, *[_str(c) for c in
                                    ("user_id", "parent_asin", "asin", "timestamp", "rating", "title", "text")]), 256)
    ts = F.timestamp_millis(F.col("timestamp"))
    return (flagged.where(~_invalid())
            .select(
                key.alias("review_key"),
                # Псевдоним пользователя нужен для статистики поведения (задача 1).
                # Исходный user_id в Parquet не попадает; наружу публикуются только агрегаты.
                # Пустой user_id не превращается в общий ключ: иначе все такие отзывы стали бы «одним пользователем».
                F.when(_blank("user_id"), F.lit(None).cast("string"))
                 .otherwise(F.sha2(F.concat(F.lit("beauty-user:"), F.trim("user_id")), 256)).alias("user_key"),
                F.trim("parent_asin").alias("parent_asin"),
                "asin",
                F.col("rating").cast("int").alias("rating"),
                F.coalesce(F.trim("title"), F.lit("")).alias("title"),
                F.coalesce(F.trim("text"), F.lit("")).alias("text"),
                F.coalesce("verified_purchase", F.lit(False)).alias("verified_purchase"),
                F.coalesce("helpful_vote", F.lit(0)).alias("helpful_vote"),
                ts.alias("review_ts"),
                F.to_date(ts).alias("review_date"),
                F.trunc(F.to_date(ts), "month").alias("month"),
                F.year(ts).alias("year"),
            )
            .dropDuplicates(["review_key"]))


def normalize_products(meta):
    """Одна строка на parent_asin: карточка с наибольшим rating_number, затем с самым длинным путём категорий."""
    m = meta.where(F.col("_corrupt_record").isNull() & ~_blank("parent_asin"))
    best = F.max_by(F.struct("main_category", "title", "categories", "store"),
                    F.struct(F.coalesce("rating_number", F.lit(-1)),
                             F.size(F.coalesce("categories", F.array().cast("array<string>")))))
    p = (m.groupBy(F.trim("parent_asin").alias("parent_asin"))
         .agg(best.alias("b"), F.count(F.lit(1)).alias("meta_rows")))
    cats = F.coalesce(F.col("b.categories"), F.array().cast("array<string>"))
    return p.select(
        "parent_asin",
        F.coalesce(F.col("b.main_category"), F.lit(UNKNOWN)).alias("main_category"),
        # Подкатегория = второй уровень пути: "Beauty & Personal Care" > "Skin Care" > ...
        F.coalesce(F.when(F.size(cats) >= 2, F.element_at(cats, 2)), F.lit(UNKNOWN)).alias("subcategory"),
        F.concat_ws(" > ", cats).alias("category_path"),
        F.col("b.title").alias("product_title"),
        F.col("b.store").alias("store"),
        "meta_rows",
    )


def run(spark, mode):
    data, result = paths(mode)
    raw, processed = data / "raw", data / "processed"
    result.mkdir(parents=True, exist_ok=True)
    if mode == "full":  # 8 shuffle-разделов на ~13 ГБ дают разделы по гигабайту; AQE сольёт лишние
        current = int(spark.conf.get("spark.sql.shuffle.partitions"))
        spark.conf.set("spark.sql.shuffle.partitions", str(max(current, 200)))
    with measured(mode, "prepare") as log:
        flagged = flag_reviews(read_json(spark, source(raw, "reviews"), REVIEW_SCHEMA))
        products = normalize_products(read_json(spark, source(raw, "meta"), META_SCHEMA))
        quality = input_counters(flagged)

        joined = (clean_reviews(flagged)
                  .join(products, "parent_asin", "left")
                  .withColumn("has_product", F.col("meta_rows").isNotNull())
                  .drop("meta_rows")
                  .fillna({"main_category": UNKNOWN, "subcategory": UNKNOWN, "category_path": ""}))
        (joined.repartition("year", "month")  # один файл на месяц внутри каталога года
         .write.mode("overwrite").partitionBy("year")
         .parquet(str(processed / "reviews")))
        products.write.mode("overwrite").parquet(str(processed / "products"))

        out = spark.read.parquet(str(processed / "reviews"))
        quality.update(out.agg(
            F.count(F.lit(1)).alias("output_rows"),
            F.sum((~F.col("has_product")).cast("int")).alias("reviews_without_product"),
            F.sum((F.col("subcategory") == UNKNOWN).cast("int")).alias("reviews_unknown_subcategory"),
            F.countDistinct("parent_asin").alias("reviewed_products"),
            F.countDistinct("user_key").alias("distinct_users"),
            F.sum(F.col("user_key").isNull().cast("int")).alias("reviews_without_user"),
            F.min("review_date").alias("first_date"),
            F.max("review_date").alias("last_date"),
            F.countDistinct("month").alias("months"),
        ).first().asDict())
        quality.update(spark.read.parquet(str(processed / "products")).agg(
            F.count(F.lit(1)).alias("products"),
            F.sum((F.col("meta_rows") > 1).cast("int")).alias("products_with_repeated_cards"),
            F.sum((F.col("subcategory") == UNKNOWN).cast("int")).alias("products_unknown_subcategory"),
        ).first().asDict())
        quality["duplicates_removed"] = quality["valid_rows"] - quality["output_rows"]
        quality["share_without_product"] = round(quality["reviews_without_product"] / max(quality["output_rows"], 1), 4)
        quality["rating_distribution"] = {str(r["rating"]): r["count"]
                                          for r in out.groupBy("rating").count().orderBy("rating").collect()}
        quality["rules"] = {
            "valid": "корректный JSON, rating из {1..5}, timestamp > 0, непустой parent_asin",
            "dedup": "SHA-256 от user_id, parent_asin, asin, timestamp, rating, title, text",
            "user": ("user_id заменён на SHA-256 псевдоним user_key; исходный идентификатор не сохраняется; "
                     "при пустом user_id user_key = null"),
            "products": "одна карточка на parent_asin: максимум rating_number, затем длина пути категорий",
            "subcategory": "второй уровень categories; без пути или без карточки — Unknown",
        }
        write_json(result / "quality.json", quality)
        storage.snapshot(mode, quality)
        log.update(input_rows=quality["input_rows"], output_rows=quality["output_rows"],
                   products=quality["products"])
        print(f"prepare: {quality['input_rows']} строк на входе -> {quality['output_rows']} в Parquet, "
              f"дублей удалено {quality['duplicates_removed']}, товаров {quality['products']}")
    return quality
