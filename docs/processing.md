# Модуль 2: подготовка, обработка и аналитика (PySpark)

Файлы: `src/prepare.py`, `src/analyze.py`, `src/classifier.py`, `src/benchmark.py`, `src/demo.py`.
Общие файлы (`main.py`, `src/common.py`, `src/storage.py`, `config/settings.json`) не изменялись.

## Команды

```bash
docker compose run --rm app --mode demo demo                 # синтетика: генерация + prepare + analyze
docker compose run --rm app --mode pilot prepare             # raw JSONL -> Parquet
docker compose run --rm app --mode pilot analyze             # все 5 задач
docker compose run --rm app --mode pilot analyze --tasks 1,2 # выборочно
docker compose run --rm app --mode full benchmark --repeats 3
```

Аргумент `--mode` у команды `demo` не нужен: она всегда пишет в `data/demo` и `results/demo`.

## Подготовка (prepare)

| Шаг | Правило |
|---|---|
| Чтение | явная схема, PERMISSIVE: битые строки JSON считаются, а не роняют задачу |
| Валидность | rating из {1..5}, timestamp > 0, непустой parent_asin |
| Дедупликация | SHA-256 от user_id, parent_asin, asin, timestamp, rating, title, text |
| Обезличивание | `user_id` → `user_key` = SHA-256 с префиксом; исходный id не сохраняется; пустой `user_id` → `user_key = null` (такие отзывы не считаются одним пользователем и не входят в статистику пользователей) |
| Карточки | одна строка на parent_asin: максимум rating_number, затем самый длинный путь категорий |
| Подкатегория | второй уровень `categories`; без пути или без карточки — `Unknown` |
| Соединение | left join: отзывы без карточки сохраняются (`has_product = false`) |

Выход: `data/<mode>/processed/reviews/` (Parquet, `year=`), `data/<mode>/processed/products/`,
`results/<mode>/quality.json`, вызов `storage.snapshot(mode, quality)`.

Поля `processed/reviews`: review_key, user_key, parent_asin, asin, rating (int), title, text,
verified_purchase, helpful_vote, review_ts, review_date, month (date, 1-е число), year,
main_category, subcategory, category_path, product_title, store, has_product.

## Витрины для Elasticsearch (results/<mode>/<имя>/part-*.json, JSON Lines)

Даты — строки `yyyy-MM-dd`, периоды — `yyyy-MM`. Доли — от 0 до 1.
Идентификаторов пользователей и текстов отзывов в витринах нет.

| Витрина | Задача | Строка = | Поля |
|---|---|---|---|
| monthly_stats | 1 | месяц | month, period, reviews, avg_rating, low_reviews, high_reviews, verified_reviews, low_share, high_share, low_share_ci_low, low_share_ci_high, is_partial |
| user_activity | 1 | группа по числу отзывов | reviews_per_user, sort_key, users, reviews, share_of_reviews, low_share, high_share |
| user_threshold_sensitivity | 1 | порог min_reviews | min_reviews, is_base_threshold, users, share_of_reviews, users_mostly_low, users_mostly_high, share_mostly_low, share_mostly_high, median_low_share |
| user_share_distribution | 1 | интервал доли 0.1 | share_from, share_to, users_by_low_share, users_by_high_share, min_reviews |
| category_stats | 2 | подкатегория | subcategory, reviews, avg_rating, r1..r5, r1_share..r5_share, low_reviews, low_share, low_share_ci_low, low_share_ci_high, included, min_reviews |
| category_sensitivity | 2 | порог | min_reviews, is_base_threshold, groups, share_of_reviews, worst_group, worst_low_share, best_group, best_low_share, top3 |
| aspect_stats | 3 | аспект | aspect, pattern, low_reviews, low_mentions, low_share (+ci), high_reviews, high_mentions, high_share (+ci), ratio_low_to_high |
| aspect_by_rating | 3 | аспект × оценка | aspect, rating, reviews, mentions, share — для тепловой карты |
| aspect_by_category | 3 | аспект × подкатегория (только 1–2★) | subcategory, low_reviews, aspect, mentions, share |
| anomalies | 4 | отмеченный месяц товара | parent_asin, product_title, subcategory, month, period, reviews, low_reviews, low_share, baseline_median, baseline_mad, z_score, history_months, is_anomaly |
| anomaly_series | 4 | месяц товара с сигналом | parent_asin, product_title, subcategory, month, period, reviews, low_reviews, low_share, baseline_median, z_score, is_anomaly |
| classification_metrics | 5 | модель × часть | model, split (validation/test), threshold, macro_f1, pr_auc, roc_auc, precision_low, recall_low, f1_low, f1_high, accuracy, tp, fp, fn, tn, n, low_share, selected, status |
| confusion | 5 | модель × факт × прогноз (тест) | model, actual, predicted, count, selected |
| classification_errors_by_category | 5 | подкатегория (тест) | subcategory, test_reviews, low_reviews, errors, error_rate, false_negatives, false_positives, miss_rate_low, enough_reviews, model |
| classification_top_terms | 5 | слово | term, weight, direction (low/high) |
| benchmark_summary | замеры | режим Spark | master, cores, repeats, rows, median_seconds, min_seconds, max_seconds, median_rows_per_second, speedup_vs_local1, efficiency, median_startup_seconds |
| benchmark_runs | замеры | один прогон | master, cores, repeat, rows, seconds, rows_per_second, startup_seconds, stages, cpu_count |

Если классификация пропущена, `classification_metrics` содержит одну строку `status = skipped` и `reason`,
а `confusion`, `classification_errors_by_category` и `classification_top_terms` существуют, но пусты.

Перед запуском каждой задачи её прежние витрины и файлы ручной проверки удаляются, поэтому после
повторного запуска или пропуска не остаётся устаревших результатов. Витрины, собранные из Python,
создаются с явными схемами: пустой результат даёт пустую витрину, а не ошибку.
В `analysis_summary.json` у каждой задачи есть `status`: ok, skipped или failed (с текстом ошибки).

Сводки: `results/<mode>/analysis_summary.json` (параметры, периоды, размеры частей, правила),
`results/<mode>/benchmark.json`.

Не для публикации (ручная проверка): `results/<mode>/manual_check/aspect_sample.json`,
`results/<mode>/manual_check/anomaly_sample.json` — содержат фрагменты текстов.

## Методика кратко

1. **Динамика.** Неполный период — первый месяц, начатый не с 1-го числа, или последний, закончившийся раньше конца месяца.
   Пользователи: «в основном низкие» — low_share ≥ 0.5, «в основном высокие» — high_share ≥ 0.9 при n ≥ порога
   (по умолчанию 10; проверяются 5, 10, 20, 50).
2. **Подкатегории.** Интервал Уилсона 95%. Порог `minimum_category_reviews`; чувствительность: 0, ½, ×1, ×2, ×5.
3. **Аспекты.** Регулярные выражения из `settings.json → aspects`, поиск по заголовку и тексту.
   Доли нормированы на размер группы (1–2★ и 4–5★). Упоминание не равно негативу.
4. **Аномалии.** Месяц товара оценивается при n ≥ `minimum_product_month_reviews` и истории ≥ `minimum_history_months`
   оцениваемых месяцев. База — медиана доли низких оценок прошлых месяцев; масштаб = max(1.4826·MAD, √(p0(1−p0)/n)),
   p0 = max(медиана, 1/n) — это правило для нулевого MAD. Сигнал: z ≥ `anomaly_z` и не меньше 3 низких оценок.
5. **Классификация.** Разбиение по месяцам ≈ 70/15/15, тест — самый поздний период; совпадающие тексты удаляются
   из более поздних частей. Модели: мажоритарный класс, словарь негативных слов, TF-IDF(слова)+LR,
   TF-IDF(слова+биграммы)+LR, веса классов. Порог и выбор модели — по macro-F1 на валидации.
   Порог ищется с шагом 0,001: оценка переводится в целое floor(score·1000) одинаково при выборе
   и при применении порога, поэтому метрика на валидации совпадает с найденным максимумом.
   Мажоритарный класс определяется по обучающей выборке; отзывы без заголовка и текста исключаются.

## Память и полный массив

- В кеш `analyze` попадает только узкая проекция без текстов (user_key, parent_asin, rating, month,
  review_date, subcategory, verified_purchase) с уровнем MEMORY_AND_DISK.
- Тексты читаются из Parquet по требованию: задача 3 — один проход «подкатегория × оценка» для всех
  агрегатов и ограниченная подвыборка (~200 тыс.) для ручной проверки; задача 4 — один проход
  с broadcast-соединением для примеров; задача 5 — объёмы периодов по узким столбцам, тексты только
  у отобранных (не более max_training_rows) строк каждой части.
- В режиме full число shuffle-разделов поднимается до 200 (AQE объединяет лишние), чтобы разделы
  дедупликации и агрегатов не занимали по гигабайту.

Необязательные параметры (если нет в `settings.json`, берутся значения по умолчанию):
`minimum_user_reviews` = 10, `minimum_anomaly_low_reviews` = 3, `minimum_error_group_reviews` = 50.
