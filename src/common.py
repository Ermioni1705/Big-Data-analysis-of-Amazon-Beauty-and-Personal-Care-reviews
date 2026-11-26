"""Общие пути, схемы, журнал измерений и запуск Spark."""
import json, os, sys, time, platform, hashlib
from pathlib import Path
from contextlib import contextmanager
ROOT = Path(__file__).resolve().parents[1]

def write_json(path, value):
    path = Path(path); path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    tmp.replace(path)

def config():
    return json.loads((ROOT / "config/settings.json").read_text(encoding="utf-8"))

def paths(mode):
    if mode not in ("pilot", "full", "demo"):
        raise ValueError("Неизвестный режим")
    return ROOT / "data" / mode, ROOT / "results" / mode

def size(path):
    p = Path(path)
    return sum(x.stat().st_size for x in p.rglob("*") if x.is_file()) if p.is_dir() else (p.stat().st_size if p.exists() else 0)

def sha(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for b in iter(lambda: f.read(1024*1024), b""): h.update(b)
    return h.hexdigest()

@contextmanager
def measured(mode, stage):
    started = time.perf_counter()
    event = {"stage": stage, "mode": mode, "started_utc": __import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
             "python": sys.version.split()[0], "platform": platform.platform(), "cpu_count": os.cpu_count()}
    try:
        yield event
        event["status"] = "ok"
    except Exception as e:
        event.update(status="failed", error=str(e)); raise
    finally:
        event["seconds"] = round(time.perf_counter()-started, 4)
        _, result = paths(mode); result.mkdir(parents=True, exist_ok=True)
        with (result / "experiments.jsonl").open("a", encoding="utf-8") as f:
            f.write(json.dumps(event, ensure_ascii=False, default=str)+"\n")
        print(stage, event["status"], event["seconds"], "с")

def spark_session(master=None):
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    from pyspark.sql import SparkSession
    c = config()
    if (master or c["spark_master"]).startswith("local"):
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    s = (SparkSession.builder.master(master or c["spark_master"]).appName("BeautyReviews")
         .config("spark.sql.session.timeZone","UTC")
         .config("spark.sql.shuffle.partitions",str(c["shuffle_partitions"]))
         .config("spark.driver.memory",c["driver_memory"])
         .config("spark.sql.adaptive.enabled","true").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    return s

def export(df, result, name):
    """Большие витрины записываются распределённо; все строки на драйвер не собираются."""
    dest = Path(result) / name
    df.write.mode("overwrite").json(str(dest))
    return dest
