"""Замер параллелизма одной машины: local[1] против local[2] и local[4].

Каждый прогон запускается отдельным процессом (main.py benchmark-worker), чтобы JVM и кэши
не переходили из одного прогона в другой. Прогоны чередуются (1, 2, 4, 1, 2, 4, ...), чтобы
фоновая нагрузка машины влияла на все режимы одинаково. Нагрузка одинакова для всех режимов:
чтение подготовленного Parquet и агрегаты задач 1–3 (без обучения модели).
Это оценка локального параллелизма, а не горизонтального масштабирования.
"""
import json
import os
import statistics
import subprocess
import sys
import time

from .common import ROOT, paths, write_json, measured, config

MASTERS = ["local[1]", "local[2]", "local[4]"]


def worker(mode, master):
    from pyspark.sql import functions as F
    from .common import spark_session
    data, _ = paths(mode)
    source = data / "processed" / "reviews"
    if not source.exists():
        raise FileNotFoundError(f"Нет {source}; сначала выполните prepare")
    started = time.perf_counter()
    spark = spark_session(master)
    startup = time.perf_counter() - started
    try:
        aspects = config()["aspects"]
        stages = {}
        t0 = time.perf_counter()
        df = spark.read.parquet(str(source))
        low = (F.col("rating") <= 2).cast("int")

        t = time.perf_counter()
        rows = df.count()
        stages["scan_count"] = time.perf_counter() - t

        t = time.perf_counter()
        df.groupBy("month").agg(F.count(F.lit(1)), F.avg("rating"), F.sum(low)).collect()
        stages["monthly"] = time.perf_counter() - t

        t = time.perf_counter()
        df.groupBy("subcategory", "rating").count().collect()
        stages["categories"] = time.perf_counter() - t

        t = time.perf_counter()
        text = F.lower(F.concat_ws(" ", "title", "text"))
        df.groupBy("rating").agg(*[F.sum(text.rlike(rx).cast("int")).alias(a) for a, rx in aspects.items()]).collect()
        stages["aspects"] = time.perf_counter() - t

        t = time.perf_counter()
        df.groupBy("user_key").agg(F.count(F.lit(1)).alias("n"), F.sum(low).alias("low")) \
          .agg(F.sum("n"), F.max("n")).collect()
        stages["users"] = time.perf_counter() - t

        seconds = time.perf_counter() - t0
    finally:
        spark.stop()
    return {"mode": mode, "master": master, "cores": int(master[6:-1]) if master[6:-1].isdigit() else None,
            "rows": rows, "seconds": round(seconds, 4), "rows_per_second": round(rows / seconds, 1),
            "startup_seconds": round(startup, 4), "stages": {k: round(v, 4) for k, v in stages.items()},
            "cpu_count": os.cpu_count()}


def _write_lines(directory, rows):
    """Тот же формат, что у common.export: каталог с JSON Lines."""
    directory.mkdir(parents=True, exist_ok=True)
    for old in directory.glob("part-*"):
        old.unlink()
    with (directory / "part-00000.json").open("w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")


def run(mode, repeats):
    _, result = paths(mode)
    tmp = result / "benchmark_tmp"
    tmp.mkdir(parents=True, exist_ok=True)
    runs = []
    with measured(mode, "benchmark") as log:
        for rep in range(1, repeats + 1):
            for master in MASTERS:
                out = tmp / f"{master.replace('[', '_').replace(']', '')}_{rep}.json"
                cmd = [sys.executable, "main.py", "--mode", mode, "benchmark-worker",
                       "--master", master, "--output", str(out)]
                print(f"benchmark: повтор {rep}/{repeats}, {master}", flush=True)
                subprocess.run(cmd, cwd=ROOT, check=True)
                r = json.loads(out.read_text(encoding="utf-8"))
                r["repeat"] = rep
                runs.append(r)

        base = statistics.median(r["seconds"] for r in runs if r["master"] == "local[1]")
        summary = []
        for master in MASTERS:
            mine = [r for r in runs if r["master"] == master]
            med = statistics.median(r["seconds"] for r in mine)
            cores = mine[0]["cores"]
            summary.append({"master": master, "cores": cores, "repeats": len(mine), "rows": mine[0]["rows"],
                            "median_seconds": round(med, 4),
                            "min_seconds": min(r["seconds"] for r in mine),
                            "max_seconds": max(r["seconds"] for r in mine),
                            "median_rows_per_second": round(mine[0]["rows"] / med, 1),
                            "speedup_vs_local1": round(base / med, 3),
                            "efficiency": round(base / med / cores, 3) if cores else None,
                            "median_startup_seconds": round(statistics.median(r["startup_seconds"] for r in mine), 4)})
        _write_lines(result / "benchmark_runs", runs)
        _write_lines(result / "benchmark_summary", summary)
        cpu = os.cpu_count() or 1
        report = {"mode": mode, "repeats": repeats, "cpu_count": cpu, "summary": summary,
                  "note": ("Параллелизм одной машины. Ускорение ниже числа ядер из-за накладных расходов: "
                           "запуск задач Spark, shuffle между стадиями, чтение с диска и сериализация. "
                           "Время запуска JVM в замер не входит (startup_seconds приведено отдельно).")}
        if cpu < 4:
            report["warning"] = f"На машине {cpu} ядра(ер): local[4] не может дать ускорение больше {cpu}."
        write_json(result / "benchmark.json", report)
        for f in tmp.glob("*.json"):
            f.unlink()
        tmp.rmdir()
        log["summary"] = summary
    for s in summary:
        print(f"{s['master']}: медиана {s['median_seconds']} с, ускорение {s['speedup_vs_local1']}")
    return report
