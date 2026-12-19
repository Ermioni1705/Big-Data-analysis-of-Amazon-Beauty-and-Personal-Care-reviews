"""Генерация объектов Kibana (визуализации Vega-Lite + дашборд) в формате NDJSON.

Vega-Lite читает данные прямо из алиасов Elasticsearch, поэтому не нужны Data View, а графики
с доверительными интервалами, тепловыми картами и отметками аномалий описаны явно.
Фильтры и поиск дашборда применяются к данным через "%context%".
"""
from __future__ import annotations

import json

LOW, HIGH, GREY = "#9d395e", "#604698", "#746c80"
SCHEMA = "https://vega.github.io/schema/vega-lite/v5.json"
FIT = {"type": "fit", "contains": "padding"}


def dashboard_id(mode):
    return f"amazon-beauty-{mode}-dashboard"


def _vid(mode, key):
    return f"amazon-beauty-{mode}-vis-{key}"


def _data(alias, fields, size=10000):
    return {"url": {"%context%": True, "index": alias, "body": {"size": size, "_source": fields}},
            "format": {"property": "hits.hits"}}


def _src(name):
    return f"datum._source.{name}"


def _calc(**exprs):
    return [{"calculate": e, "as": k} for k, e in exprs.items()]


def _base(title, alias, fields, size=10000, fit=True):
    spec = {"$schema": SCHEMA, "title": title, "data": _data(alias, fields, size)}
    if fit:
        spec.update({"autosize": FIT, "width": "container", "height": "container"})
    return spec


PERIOD = "datum._source.is_partial ? 'неполный месяц' : 'полный месяц'"
PERIOD_COLOR = {"field": "period", "type": "nominal", "title": None,
                "scale": {"domain": ["полный месяц", "неполный месяц"], "range": [HIGH, GREY]}}
MONTH_X = {"field": "month_date", "type": "temporal", "title": "Месяц",
           "axis": {"format": "%Y", "tickCount": 12}}


def spec_monthly_reviews(a):
    s = _base("Число отзывов по месяцам", a["monthly_stats"], ["month", "reviews", "is_partial"])
    s["transform"] = _calc(month_date="toDate(datum._source.month)", reviews=_src("reviews"), period=PERIOD)
    s["mark"] = {"type": "bar", "tooltip": True}
    s["encoding"] = {"x": MONTH_X, "y": {"field": "reviews", "type": "quantitative", "title": "Отзывов"},
                     "color": PERIOD_COLOR}
    return s


def spec_monthly_low(a):
    s = _base("Доля оценок 1–2 по месяцам (отдельная шкала)", a["monthly_stats"], ["month", "low_share", "is_partial"])
    s["transform"] = _calc(month_date="toDate(datum._source.month)", low=_src("low_share"), period=PERIOD)
    s["encoding"] = {"x": MONTH_X, "y": {"field": "low", "type": "quantitative", "title": "Доля оценок 1–2",
                                         "axis": {"format": ".0%"}, "scale": {"zero": False}}}
    s["layer"] = [{"mark": {"type": "line", "color": LOW}},
                  {"mark": {"type": "point", "filled": True, "size": 55, "tooltip": True},
                   "encoding": {"color": PERIOD_COLOR}}]
    return s


def spec_user_bins(a):
    s = _base("Активность пользователей: число пользователей по интервалам", a["user_activity"],
              ["reviews_per_user", "sort_key", "users"])
    s["transform"] = _calc(bin=_src("reviews_per_user"), ord=_src("sort_key"), users=_src("users"))
    s["mark"] = {"type": "bar", "color": GREY, "tooltip": True}
    s["encoding"] = {"x": {"field": "bin", "type": "ordinal", "sort": {"field": "ord", "op": "min"},
                           "title": "Число отзывов у пользователя"},
                     "y": {"field": "users", "type": "quantitative", "scale": {"type": "symlog"},
                           "title": "Пользователей (лог. шкала)"}}
    return s


def spec_user_shares(a):
    s = _base("Как меняется состав пользователей при повышении порога", a["user_threshold_sensitivity"],
              ["min_reviews","share_mostly_low","share_mostly_high"])
    s["transform"] = _calc(bin=_src("min_reviews"), ord=_src("min_reviews"),
                           low=_src("share_mostly_low"),high=_src("share_mostly_high")) + [
        {"fold": ["low", "high"], "as": ["kind", "share"]}]
    s["mark"] = {"type": "line", "point": True, "tooltip": True}
    s["encoding"] = {"x": {"field": "bin", "type": "ordinal", "sort": {"field": "ord", "op": "min"},
                           "title": "Число отзывов у пользователя"},
                     "y": {"field": "share", "type": "quantitative", "axis": {"format": ".0%"}, "title": "Доля"},
                     "color": {"field": "kind", "type": "nominal", "title": None,
                               "scale": {"domain": ["low", "high"], "range": [LOW, HIGH]},
                               "legend": {"labelExpr": "datum.value == 'low' ? 'преобладают 1–2' : 'преобладают 4–5'"}}}
    return s


def spec_category_ci(a):
    s = _base("Доля оценок 1–2 по подкатегориям (интервал Уилсона 95 %)", a["category_stats"],
              ["included", "subcategory", "reviews", "low_share", "low_share_ci_low", "low_share_ci_high"])
    s["transform"] = [{"filter":"datum._source.included === true"}] + _calc(category=_src("subcategory"), n=_src("reviews"), low=_src("low_share"),
                           lo=_src("low_share_ci_low"), hi=_src("low_share_ci_high"))
    y = {"field": "category", "type": "nominal", "sort": {"field": "low", "op": "min", "order": "descending"},
         "title": None}
    s["encoding"] = {"y": y}
    s["layer"] = [
        {"mark": {"type": "rule", "color": GREY, "strokeWidth": 2},
         "encoding": {"x": {"field": "lo", "type": "quantitative", "axis": {"format": ".0%"},
                            "title": "Доля оценок 1–2", "scale": {"zero": False}},
                      "x2": {"field": "hi"}}},
        {"mark": {"type": "point", "filled": True, "color": LOW, "size": 70, "tooltip": True},
         "encoding": {"x": {"field": "low", "type": "quantitative"},
                      "tooltip": [{"field": "category", "title": "Подкатегория"},
                                  {"field": "n", "title": "Отзывов"},
                                  {"field": "low", "title": "Доля 1–2", "format": ".1%"},
                                  {"field": "lo", "title": "Нижняя граница", "format": ".1%"},
                                  {"field": "hi", "title": "Верхняя граница", "format": ".1%"}]}}]
    return s


def spec_category_ratings(a):
    fields = ["included","subcategory","low_share"] + [f"r{i}_share" for i in range(1, 6)]
    s = _base("Распределение оценок 1–5 по подкатегориям", a["category_stats"], fields)
    s["transform"] = [{"filter":"datum._source.included === true"}] + _calc(category=_src("subcategory"), low=_src("low_share"),
                           **{f"r{i}": _src(f"r{i}_share") for i in range(1, 6)}) + [
        {"fold": [f"r{i}" for i in range(1, 6)], "as": ["rating", "share"]}]
    s["mark"] = {"type": "bar", "tooltip": True}
    s["encoding"] = {
        "y": {"field": "category", "type": "nominal", "title": None,
              "sort": {"field": "low", "op": "min", "order": "descending"}},
        "x": {"field": "share", "type": "quantitative", "stack": "normalize", "axis": {"format": ".0%"},
              "title": "Доля отзывов"},
        "color": {"field": "rating", "type": "nominal", "title": "Оценка",
                  "scale": {"domain": [f"r{i}" for i in range(1, 6)],
                            "range": [LOW, "#d98b6a", "#c9ced4", "#7c9fcf", HIGH]},
                  "legend": {"labelExpr": "slice(datum.value, 1)"}},
        "order": {"field": "rating", "type": "ordinal", "sort": "ascending"}}
    return s


def spec_aspects(a):
    s = _base("Упоминания аспектов: отзывы 1–2 и 4–5 (доля от отзывов группы)", a["aspect_stats"],
              ["aspect","low_share","high_share","low_mentions","high_mentions","low_reviews","high_reviews"])
    s["transform"] = _calc(aspect=_src("aspect"),low=_src("low_share"),high=_src("high_share")) + [
        {"fold":["low","high"],"as":["kind","share"]}] + _calc(
        grp="datum.kind === 'low' ? '1–2 звезды' : '4–5 звёзд'",
        mentions="datum.kind === 'low' ? datum._source.low_mentions : datum._source.high_mentions",
        n="datum.kind === 'low' ? datum._source.low_reviews : datum._source.high_reviews")
    s["encoding"] = {"x": {"field": "grp", "type": "nominal", "title": None, "axis": {"labelAngle": 0},
                           "sort": ["1–2 звезды", "4–5 звёзд"]},
                     "y": {"field": "aspect", "type": "nominal", "title": None}}
    s["layer"] = [
        {"mark": {"type": "rect", "tooltip": True},
         "encoding": {"color": {"field": "share", "type": "quantitative", "title": "Доля",
                                "scale": {"scheme": "lightorange"}, "legend": {"format": ".0%"}},
                      "tooltip": [{"field": "aspect", "title": "Аспект"}, {"field": "grp", "title": "Группа"},
                                  {"field": "mentions", "title": "Упоминаний"},
                                  {"field": "n", "title": "Отзывов в группе"},
                                  {"field": "share", "title": "Доля", "format": ".1%"}]}},
        {"mark": {"type": "text", "color": "#17202a"},
         "encoding": {"text": {"field": "share", "type": "quantitative", "format": ".1%"}}}]
    return s


def spec_anomalies(a):
    asin=a["example"]
    # One product, one bucket per calendar month; no hits window or sample.
    spec=_base("История товара "+asin+" · точки — доступные месяцы",a["anomaly_series"],[])
    spec["data"]={"url":{"index":a["anomaly_series"],"body":{"size":0,"query":{"bool":{"must":["%dashboard_context-must_clause%"],"must_not":["%dashboard_context-must_not_clause%"],"filter":["%dashboard_context-filter_clause%",{"term":{"parent_asin":asin}}]}},
        "aggs":{"months":{"date_histogram":{"field":"month","calendar_interval":"month","min_doc_count":1},
        "aggs":{"share":{"avg":{"field":"low_share"}},"median":{"avg":{"field":"baseline_median"}},
                "signals":{"filter":{"term":{"is_anomaly":True}}}}}}}},
        "format":{"property":"aggregations.months.buckets"}}
    x={"field":"key","type":"temporal","title":"Месяц"}
    def point(field,title,color,shape):
        return {"transform":[{"filter":"isValid(datum."+field+".value)"}],"mark":{"type":"point","shape":shape,"color":color,"filled":True,"tooltip":True},
                "encoding":{"x":x,"y":{"field":field+".value","type":"quantitative","title":"Доля оценок 1–2","axis":{"format":".0%"}}}}
    observed=point("share","Доля",HIGH,"circle"); base=point("median","Медиана",GREY,"circle")
    base["mark"]={"type":"tick","color":GREY,"thickness":2,"tooltip":True}
    signal=point("share","Сигнал",LOW,"diamond");signal["transform"].append({"filter":"datum.signals.doc_count > 0"})
    signal["mark"]["size"]=120
    spec["title"]+=" · ромб — сигнал, штрих — медиана"
    spec["layer"]=[observed,base,signal]
    return spec

_VARIANT = "datum._source.model"
def spec_class_metrics(a):
    s = _base("Выбранная модель: macro-F1 и PR-AUC (тест)", a["classification_metrics"],
              ["model", "split", "selected", "macro_f1", "pr_auc"])
    s["transform"] = [
        {"filter": "datum._source.split === 'test' && datum._source.selected"}
    ] + _calc(variant=_VARIANT, macro_f1=_src("macro_f1"), pr_auc=_src("pr_auc")) + [
        {"fold": ["macro_f1", "pr_auc"], "as": ["metric", "value"]},
        {"filter": "isValid(datum.value)"},
        {"calculate": "datum.metric === 'macro_f1' ? 'Macro-F1' : 'PR-AUC (1–2)'",
         "as": "metric_label"}
    ]
    metric_order = ["Macro-F1", "PR-AUC (1–2)"]
    s["encoding"] = {
        "y": {"field": "variant", "type": "nominal", "title": None,
              "sort": {"field": "macro_f1", "op": "max", "order": "descending"}},
        "yOffset": {"field": "metric_label", "type": "nominal", "sort": metric_order},
        "x": {"field": "value", "type": "quantitative", "title": "Значение", "stack": None,
              "scale": {"domain": [0, 1.1]},
              "axis": {"values": [0, 0.2, 0.4, 0.6, 0.8, 1], "format": ".1f"}}
    }
    s["layer"] = [
        {"mark": {"type": "bar", "tooltip": True},
         "encoding": {
             "color": {"field": "metric_label", "type": "nominal", "title": None,
                       "scale": {"domain": metric_order, "range": [HIGH, LOW]}},
             "tooltip": [
                 {"field": "variant", "title": "Модель"},
                 {"field": "metric_label", "title": "Метрика"},
                 {"field": "value", "type": "quantitative", "format": ".4f", "title": "Значение"}
             ]
         }},
        {"mark": {"type": "text", "align": "left", "dx": 5, "fontSize": 12,
                  "fontWeight": "bold"},
         "encoding": {"text": {"field": "value", "type": "quantitative", "format": ".4f"}}}
    ]
    return s


def spec_confusion(a):
    s = _base("Матрицы ошибок", a["confusion"], ["model", "selected", "actual", "predicted", "count"], fit=False)
    s["transform"] = [{"filter":"datum._source.selected"}]+_calc(variant=_VARIANT, actual=_src("actual"), predicted=_src("predicted"), cnt=_src("count"))
    s["facet"] = {"column": {"field": "variant", "type": "nominal", "title": None}}
    s["spec"] = {"width": 150, "height": 150,
                 "encoding": {"x": {"field": "predicted", "type": "nominal", "title": "Предсказано"},
                              "y": {"field": "actual", "type": "nominal", "title": "Факт"}},
                 "layer": [{"mark": "rect", "encoding": {"color": {"field": "cnt", "type": "quantitative",
                                                                      "scale": {"scheme": "blues"}, "title": "Отзывов"}}},
                           {"mark": {"type": "text", "color": "#17202a"},
                            "encoding": {"text": {"field": "cnt", "type": "quantitative", "format": ","}}}]}
    return s


def spec_validation(a):
    s=spec_class_metrics(a)
    s["title"]="Выбор модели · валидация"
    s["transform"][0]={"filter":"datum._source.split === 'validation'"}
    return s

def spec_heat(a):
    s=_base("Аспекты по оценкам",a["aspect_by_rating"],["aspect","rating","share"])
    s["transform"]=_calc(aspect=_src("aspect"),rating=_src("rating"),share=_src("share"))
    s["mark"]={"type":"rect","tooltip":True}
    s["encoding"]={"x":{"field":"rating","type":"ordinal","title":"Оценка"},"y":{"field":"aspect","type":"nominal","title":"Аспект"},
    "color":{"field":"share","type":"quantitative","title":"Доля","scale":{"scheme":"purples"},"legend":{"format":".0%"}}}
    return s

def spec_benchmark(a):
    s=_base("Время Spark · медиана повторов",a["benchmark_summary"],["master","median_seconds"])
    s["transform"]=_calc(master=_src("master"),seconds=_src("median_seconds")); s["mark"]={"type":"bar","color":HIGH,"tooltip":True}
    s["encoding"]={"x":{"field":"seconds","type":"quantitative","title":"Секунды"},"y":{"field":"master","type":"ordinal","title":"Режим"}}
    return s

CAVEATS = """**Как читать дашборд.** Звёздные оценки — слабая метка настроения. Упоминание аспекта в отзыве
не доказывает недовольство этим аспектом. Сигналы аномалий требуют ручной проверки.
Неполные месяцы выделены серым. Публикуются только агрегаты: идентификаторов пользователей и текстов отзывов в индексах нет."""

# ключ, функция, нужные витрины, позиция (x, y, w, h)
PANELS = [
    ("monthly-reviews", spec_monthly_reviews, ["monthly_stats"], (0, 7, 24, 15)),
    ("monthly-low", spec_monthly_low, ["monthly_stats"], (24, 7, 24, 15)),
    ("user-bins", spec_user_bins, ["user_activity"], (0, 22, 24, 15)),
    ("user-shares", spec_user_shares, ["user_threshold_sensitivity"], (24, 22, 24, 15)),
    ("category-ci", spec_category_ci, ["category_stats"], (0, 37, 24, 18)),
    ("category-ratings", spec_category_ratings, ["category_stats"], (24, 37, 24, 18)),
    ("aspects", spec_aspects, ["aspect_stats"], (0, 55, 24, 18)),
    ("anomalies", spec_anomalies, ["anomalies","anomaly_series"], (24, 55, 24, 18)),
    ("validation", spec_validation, ["classification_metrics"], (0,88,24,15)),
    ("heat", spec_heat, ["aspect_by_rating"], (24,88,24,15)),
    ("benchmark", spec_benchmark, ["benchmark_summary"], (0,103,48,14)),
    ("class-metrics", spec_class_metrics, ["classification_metrics"], (0, 73, 24, 15)),
    ("confusion", spec_confusion, ["confusion"], (24, 73, 24, 15)),
]

_SEARCH = {"searchSourceJSON": json.dumps({"query": {"language": "kuery", "query": ""}, "filter": []})}


def _vis(mode, key, title, vis_type, params):
    return {
        "id": _vid(mode, key), "type": "visualization", "coreMigrationVersion": "8.8.0",
        "attributes": {"title": title, "description": "",
                       "visState": json.dumps({"title": title, "type": vis_type, "aggs": [], "params": params}),
                       "uiStateJSON": "{}", "version": 1, "kibanaSavedObjectMeta": _SEARCH},
        "references": [],
    }


def build(mode, alias_fn, only_available=None, example=None):
    """Возвращает список saved objects. only_available — множество витрин, для которых есть данные."""
    aliases={n:alias_fn(mode,n) for _,_,needs,_ in PANELS for n in needs}
    aliases["example"]=example
    objects, panels, refs = [], [], []
    objects.append(_vis(mode, "caveats", "Как читать дашборд", "markdown",
                        {"markdown": CAVEATS, "fontSize": 12, "openLinksInNewTab": False}))
    panels.append((("caveats"), (0, 0, 48, 7)))
    for key, fn, needs, pos in PANELS:
        if only_available is not None and not all(n in only_available for n in needs):
            continue
        if key=="anomalies" and not example: continue
        spec = fn(aliases)
        title = spec["title"]
        objects.append(_vis(mode, key, title, "vega", {"spec": json.dumps(spec, ensure_ascii=False, indent=2)}))
        panels.append((key, pos))
    panels_json = []
    for i, (key, (x, y, w, h)) in enumerate(panels):
        panels_json.append({"version": "8.19.0", "type": "visualization",
                            "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(i)},
                            "panelIndex": str(i), "embeddableConfig": {}, "panelRefName": f"panel_{i}"})
        refs.append({"name": f"panel_{i}", "type": "visualization", "id": _vid(mode, key)})
    objects.append({
        "id": dashboard_id(mode), "type": "dashboard", "coreMigrationVersion": "8.8.0",
        "attributes": {"title": f"Amazon Beauty & Personal Care — отзывы ({mode})",
                       "description": "Динамика оценок, подкатегории, аспекты, аномалии, классификатор",
                       "panelsJSON": json.dumps(panels_json), "optionsJSON": json.dumps({"useMargins": True, "hidePanelTitles": False}),
                       "timeRestore": False, "version": 1, "kibanaSavedObjectMeta": _SEARCH},
        "references": refs,
    })
    return objects
