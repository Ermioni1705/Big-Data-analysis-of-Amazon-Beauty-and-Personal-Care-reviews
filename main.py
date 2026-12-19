"""Единая точка входа. Запускать из корня проекта."""
import argparse,os,sys,json,subprocess,re
from pathlib import Path
from src.common import ROOT,paths,write_json,spark_session,config
os.chdir(ROOT)
def main():
    parser=argparse.ArgumentParser(description="Beauty Reviews Big Data")
    parser.add_argument("--mode",choices=["pilot","full","demo"],default="pilot")
    commands=parser.add_subparsers(dest="command",required=True)
    commands.add_parser("doctor")
    p=commands.add_parser("download");p.add_argument("--limit",type=int)
    p=commands.add_parser("verify");p.add_argument("--deep",action="store_true")
    commands.add_parser("prepare")
    p=commands.add_parser("analyze");p.add_argument("--tasks",default="1,2,3,4,5");p.add_argument("--max-training-rows",type=int,default=200000)
    p=commands.add_parser("publish");p.add_argument("--dry-run",action="store_true")
    p=commands.add_parser("dashboard");p.add_argument("--import-now",action="store_true")
    commands.add_parser("report")
    commands.add_parser("demo")
    p=commands.add_parser("benchmark");p.add_argument("--repeats",type=int,default=3)
    p=commands.add_parser("benchmark-worker");p.add_argument("--master",required=True);p.add_argument("--output",required=True)
    a=parser.parse_args()
    if a.command=="doctor":
        import platform,importlib.metadata
        java=subprocess.run(["java","-version"],capture_output=True,text=True)
        version=java.stderr+java.stdout;print(sys.version);print(version)
        match=re.search(r'version "(\d+)',version)
        if not match or int(match.group(1)) not in (17,21):raise RuntimeError("Для этого проекта нужна Java 17 или 21; Java 25 не поддерживается Spark 4.0.1")
        s=spark_session()
        try:print("SPARK_OK:",s.range(10).count())
        finally:s.stop()
    elif a.command=="download":
        from src.ingest import run
        run(a.mode,a.limit)
    elif a.command=="verify":
        from src.verify import run
        run(a.mode,a.deep)
        from src.source_manifest import bind
        bind(a.mode)
    elif a.command=="demo":
        from src.demo import run
        run()
    elif a.command in ("prepare","analyze"):
        s=spark_session()
        try:
            if a.command=="prepare":
                from src.prepare import run
                run(s,a.mode)
            else:
                from src.analyze import run
                tasks=[int(x) for x in a.tasks.split(",")]
                if not tasks or any(t not in range(1,6) for t in tasks):raise ValueError("Номера задач: 1,2,3,4,5")
                if a.max_training_rows<2:raise ValueError("max-training-rows >= 2")
                run(s,a.mode,tasks,a.max_training_rows)
        finally:s.stop()
    elif a.command=="publish":
        from src.publish import run
        run(a.mode,a.dry_run)
    elif a.command=="dashboard":
        from src.publish import dashboard
        dashboard(a.mode,a.import_now)
    elif a.command=="report":
        from src.report import run
        run(a.mode)
    elif a.command=="benchmark":
        from src.benchmark import run
        if a.repeats<1:raise ValueError("repeats >= 1")
        run(a.mode,a.repeats)
    elif a.command=="benchmark-worker":
        from src.benchmark import worker
        write_json(a.output,worker(a.mode,a.master))
if __name__=="__main__":
    try:main()
    except Exception as e:
        print("ОШИБКА:",e,file=sys.stderr)
        if os.environ.get("BEAUTY_DEBUG"):raise
        sys.exit(1)
