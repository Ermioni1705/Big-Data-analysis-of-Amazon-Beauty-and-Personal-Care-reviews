"""Синтетические данные для интеграционной проверки модуля обработки.

Команда `python main.py demo` создаёт в data/demo/raw файлы reviews.jsonl и meta.jsonl
той же структуры, что у Amazon Reviews 2023, а затем запускает prepare и analyze.
Данные искусственные: выводы по ним делать нельзя, они нужны только для проверки кода.
В набор специально добавлены дубли, неверные оценки, пустые даты, битая строка, пустые user_id,
отзывы без карточки товара и один товар с резким ростом низких оценок.
"""
import json
import random
from datetime import datetime, timezone

from .common import paths, write_json

SEED = 20231
SUBCATEGORIES = {
    # подкатегория: базовая вероятность оценки 1–2
    "Skin Care": 0.14,
    "Hair Care": 0.18,
    "Makeup": 0.22,
    "Fragrance": 0.12,
    "Oral Care": 0.10,
    "Foot, Hand & Nail Care": 0.20,
    "Small Niche": 0.30,  # мало отзывов: проверка порога объёма
}
LOW_WORDS = ["disappointed", "waste of money", "returned it", "terrible", "did not work",
             "broke out", "never again", "cheap", "refund", "worst"]
HIGH_WORDS = ["love it", "great", "works well", "highly recommend", "perfect",
              "amazing", "will buy again", "soft", "nice", "excellent"]
NEUTRAL = ["arrived on time", "bought for my wife", "second bottle", "daily use",
           "as described", "for travel", "gift", "size is ok"]
ASPECT_LOW = ["the bottle leaked", "the pump is broken", "packaging was damaged",
              "greasy texture", "sticky feeling", "strange smell", "the scent is too strong"]
ASPECT_HIGH = ["lovely scent", "lightweight texture", "absorbs quickly", "nice fragrance",
               "cute packaging"]


def _ms(year, month, day, rnd):
    dt = datetime(year, month, day, rnd.randint(0, 23), rnd.randint(0, 59), tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def _text(rating, rnd):
    if rating <= 2:
        words = rnd.sample(LOW_WORDS, 2) + rnd.sample(HIGH_WORDS, 1 if rnd.random() < 0.15 else 0)
        aspect = rnd.sample(ASPECT_LOW, 1) if rnd.random() < 0.45 else []
    elif rating >= 4:
        words = rnd.sample(HIGH_WORDS, 2) + rnd.sample(LOW_WORDS, 1 if rnd.random() < 0.10 else 0)
        aspect = rnd.sample(ASPECT_HIGH, 1) if rnd.random() < 0.30 else []
    else:
        words = [rnd.choice(LOW_WORDS), rnd.choice(HIGH_WORDS)]
        aspect = [rnd.choice(ASPECT_LOW + ASPECT_HIGH)] if rnd.random() < 0.3 else []
    parts = words + aspect + rnd.sample(NEUTRAL, 2)
    rnd.shuffle(parts)
    return parts[0].capitalize(), ". ".join(parts).capitalize() + "."


def generate(reviews=40000, products=400, users=6000):
    rnd = random.Random(SEED)
    data, _ = paths("demo")
    raw = data / "raw"
    raw.mkdir(parents=True, exist_ok=True)

    names = list(SUBCATEGORIES)
    weights = [1, 1, 1, 1, 1, 1, 0.03]
    catalog = []
    for i in range(products):
        sub = rnd.choices(names, weights)[0]
        catalog.append({"parent_asin": f"P{i:05d}", "sub": sub,
                        "low": min(0.6, max(0.02, rnd.gauss(SUBCATEGORIES[sub], 0.04)))})
    anomaly_product, anomaly_month = catalog[7]["parent_asin"], (2022, 6)
    catalog[7]["sub"] = "Skin Care"

    with (raw / "meta.jsonl").open("w", encoding="utf-8") as f:
        for i, p in enumerate(catalog):
            if i % 40 == 39:
                continue  # у части отзывов не будет карточки товара
            path = [] if i % 25 == 24 else ["Beauty & Personal Care", p["sub"], "Other"]
            row = {"main_category": "All Beauty", "title": f"Demo product {i}", "average_rating": None,
                   "rating_number": rnd.randint(5, 5000), "features": [], "description": [], "price": None,
                   "images": [], "videos": [], "store": f"Store {i % 30}", "categories": path,
                   "details": {}, "parent_asin": p["parent_asin"], "bought_together": None}
            f.write(json.dumps(row) + "\n")
            if i % 50 == 0:  # повтор карточки: нормализация до одной строки на parent_asin
                row["rating_number"] = 1
                f.write(json.dumps(row) + "\n")

    heavy_negative = {f"U{u:05d}" for u in range(users - 15, users)}  # 15 пользователей ставят в основном 1–2
    rows = []
    for _ in range(reviews):
        p = rnd.choice(catalog)
        year = rnd.choice([2020, 2021, 2022])
        month = rnd.randint(1, 12)
        day = rnd.randint(1, 28)
        if (year, month) == (2022, 12):
            day = rnd.randint(1, 14)  # последний месяц неполный
        if rnd.random() < 0.01:
            user = rnd.choice(sorted(heavy_negative))
        else:  # активность неравномерна: малые номера пишут чаще
            user = f"U{int((users - 15) * rnd.random() ** 3):05d}"
        low = p["low"]
        if p["parent_asin"] == anomaly_product and (year, month) == anomaly_month:
            low = 0.75
        if user in heavy_negative:
            low = 0.8
        if rnd.random() < low:
            rating = rnd.choice([1, 1, 2])
        else:
            rating = rnd.choices([3, 4, 5], [0.15, 0.3, 0.55])[0]
        title, text = _text(rating, rnd)
        rows.append({"rating": float(rating), "title": title, "text": text, "images": [],
                     "asin": p["parent_asin"] + "-A", "parent_asin": p["parent_asin"], "user_id": user,
                     "timestamp": _ms(year, month, day, rnd), "helpful_vote": rnd.randint(0, 5),
                     "verified_purchase": rnd.random() < 0.9})
    # Для аномалии нужен достаточный объём в месяцах товара
    for year in (2021, 2022):
        for month in range(1, 13):
            for _ in range(25):
                rating = 1 if ((year, month) == anomaly_month and rnd.random() < 0.7) else \
                    (1 if rnd.random() < 0.1 else 5)
                title, text = _text(rating, rnd)
                rows.append({"rating": float(rating), "title": title, "text": text, "images": [],
                             "asin": anomaly_product + "-A", "parent_asin": anomaly_product,
                             "user_id": f"U{rnd.randint(0, users - 1):05d}",
                             "timestamp": _ms(year, month, rnd.randint(1, 14 if (year, month) == (2022, 12) else 28), rnd),
                             "helpful_vote": 0, "verified_purchase": True})
    dirty = [dict(rows[0], rating=0.0), dict(rows[1], rating=None), dict(rows[2], timestamp=None),
             dict(rows[3], parent_asin=None)]
    for i, r in enumerate(rnd.sample(rows, 60)):  # пустой user_id не должен склеиваться в одного «пользователя»
        r["user_id"] = "" if i % 2 else None
    duplicates = [dict(r) for r in rnd.sample(rows, 300)]
    rows += dirty + duplicates
    rnd.shuffle(rows)
    with (raw / "reviews.jsonl").open("w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")
        f.write('{"rating": 5.0, "title": "broken json\n')  # битая строка

    manifest = {"mode": "demo", "dataset": "synthetic", "synthetic": True, "seed": SEED,
                "files": [{"kind": k, "bytes": (raw / f"{k}.jsonl").stat().st_size} for k in ("reviews", "meta")],
                "warning": "Синтетические данные для проверки кода; не использовать для выводов."}
    write_json(data / "data_manifest.json", manifest)
    print("demo data:", len(rows), "review rows,", products, "products")


def run():
    from .common import spark_session
    from . import prepare, analyze
    generate()
    spark = spark_session()
    try:
        prepare.run(spark, "demo")
        analyze.run(spark, "demo", [1, 2, 3, 4, 5], 200000)
    finally:
        spark.stop()
