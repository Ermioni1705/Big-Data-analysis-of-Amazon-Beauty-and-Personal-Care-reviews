"""Загрузка с возобновлением, CRC архива, контрольные суммы, порции JSONL."""
import gzip, json, shutil, time
import hashlib
from pathlib import Path
import requests
from .common import config, paths, write_json, sha, measured

def progress(stage, done=0, total=0, started=None, **extra):
    elapsed = max(time.monotonic() - started, 0.001) if started is not None else 0
    speed = extra.get("transferred", done) / elapsed if elapsed else 0
    event = dict(stage=stage, done=done, total=total, speed=speed,
                 eta=(total-done)/speed if total and speed and total>=done else None, **extra)
    print("PROGRESS " + json.dumps(event, ensure_ascii=False), flush=True)
    percent = f"{done/total:.1%}" if total else "?"
    if extra.get("unit") == "rows":
        print(f"{stage}: {percent} | {done} / {total} rows", flush=True); return
    print(f"{stage}: {percent} | {done/1048576:.2f} / {total/1048576:.2f} MiB | {speed/1048576:.2f} MiB/s", flush=True)

def download_file(url, target):
    target = Path(target); target.parent.mkdir(parents=True, exist_ok=True)
    part = target.with_suffix(target.suffix+".part")
    if target.exists():
        progress("reuse " + target.name, target.stat().st_size, target.stat().st_size)
        return
    for attempt in range(3):
        offset = part.stat().st_size if part.exists() else 0
        headers = {"Accept-Encoding":"identity"}
        if offset: headers["Range"] = f"bytes={offset}-"
        try:
            with requests.get(url, stream=True, headers=headers, timeout=(20,120)) as r:
                if r.status_code == 416 and offset and r.headers.get("Content-Range") == f"bytes */{offset}":
                    part.replace(target); return
                r.raise_for_status()
                append = offset > 0 and r.status_code == 206
                if append and not r.headers.get("Content-Range", "").startswith(f"bytes {offset}-"):
                    raise ValueError("Неверный диапазон ответа")
                done = offset if append else 0
                length = int(r.headers.get("Content-Length",0))
                total = done + length if length else 0
                if append:
                    end = r.headers["Content-Range"].split("/")[-1]
                    if end.isdigit(): total = int(end)
                started = last = time.monotonic(); initial = done
                progress("download " + target.name, done, total)
                with part.open("ab" if append else "wb", buffering=4*1024*1024) as f:
                    for chunk in r.iter_content(1024*1024):
                        if chunk: f.write(chunk); done += len(chunk)
                        now = time.monotonic()
                        if now-last >= 1:
                            progress("download " + target.name, done, total, started, transferred=done-initial); last=now
                if total and done != total: raise IOError("Неполный архив")
                part.replace(target)
                progress("download " + target.name, done, total)
                return
        except (requests.RequestException, OSError) as e:
            print(f"Download attempt {attempt+1}/3: {e}", flush=True)
            if attempt == 2 or (isinstance(e, requests.HTTPError) and e.response is not None and e.response.status_code in (401,403,404)): raise
            time.sleep(2**attempt)

def remote_lines(url):
    with requests.get(url, stream=True, timeout=(20,120)) as r:
        r.raise_for_status()
        with gzip.GzipFile(fileobj=r.raw) as f:
            for row in f: yield row

def full_unpack(archive, directory):
    archive, directory = Path(archive), Path(directory)
    shard_bytes = config()["shard_bytes"]  # Конфигурация читается один раз.
    if shard_bytes <= 0: raise ValueError("shard_bytes должен быть положительным")
    tmp = directory.with_name(directory.name+".tmp")
    if tmp.exists(): shutil.rmtree(tmp)
    tmp.mkdir(parents=True)
    n = rows = bytes_written = shard_size = 0; shard = None
    total = archive.stat().st_size; started = last = time.monotonic()
    progress("unpack " + archive.name, 0, total, rows=0, unpacked_bytes=0)
    try:
        with archive.open("rb", buffering=4*1024*1024) as compressed:
            with gzip.GzipFile(fileobj=compressed) as src:
                for row in src:
                    if shard is None or shard_size >= shard_bytes:
                        if shard: shard.close()
                        shard = (tmp / f"part-{n:06d}.jsonl").open("wb", buffering=4*1024*1024)
                        n += 1; shard_size = 0
                    shard.write(row); length = len(row)
                    shard_size += length; bytes_written += length; rows += 1
                    if rows % 8192 == 0 and time.monotonic()-last >= 1:
                        progress("unpack " + archive.name, compressed.tell(), total, started, rows=rows, unpacked_bytes=bytes_written)
                        last = time.monotonic()
        if shard: shard.close(); shard = None
        if directory.exists(): shutil.rmtree(directory)
        tmp.replace(directory)
        progress("unpack " + archive.name, total, total, started, rows=rows, unpacked_bytes=bytes_written, crc_checked=True)
    finally:
        if shard: shard.close()
    return bytes_written

def archive_sha(archive):
    h = hashlib.sha256(); done=0; total=archive.stat().st_size; started=last=time.monotonic()
    progress("sha256 " + archive.name, 0, total)
    with archive.open("rb") as f:
        for chunk in iter(lambda: f.read(4*1024*1024), b""):
            h.update(chunk); done += len(chunk)
            if time.monotonic()-last >= 1:
                progress("sha256 " + archive.name, done, total, started); last=time.monotonic()
    progress("sha256 " + archive.name, done, total, started)
    return h.hexdigest()

def run(mode, limit=None):
    if mode == "demo": raise ValueError("demo создаётся только командой demo")
    c = config(); data, result = paths(mode); raw = data/"raw"; raw.mkdir(parents=True,exist_ok=True)
    manifest = {"mode": mode, "dataset": "Amazon Reviews 2023", "synthetic": False, "files": []}
    with measured(mode,"download") as log:
        if mode == "full":
            for kind in ("reviews","meta"):
                url = c["source_"+kind]; archive = raw/(kind+".jsonl.gz")
                download_file(url,archive)
                unpacked = full_unpack(archive,raw/kind)
                manifest["files"].append({"kind":kind,"url":url,"archive_bytes":archive.stat().st_size,
                    "sha256":archive_sha(archive),"unpacked_bytes":unpacked,"gzip_crc_checked":True})
        else:
            count = limit or c["pilot_reviews"]
            if count <= 0: raise ValueError("limit должен быть положительным")
            keys=set(); tmp=raw/"reviews.tmp"
            with tmp.open("wb") as f:
                for i,row in enumerate(remote_lines(c["source_reviews"])):
                    f.write(row); obj=json.loads(row); keys.add(obj.get("parent_asin"))
                    if (i+1)%1000==0: progress("pilot reviews", i+1, count, unit="rows")
                    if i+1>=count: break
            if tmp.stat().st_size==0: raise ValueError("Пустой ответ источника")
            tmp.replace(raw/"reviews.jsonl")
            found=set(); scanned=0; tmp=raw/"meta.tmp"
            with tmp.open("wb") as f:
                for row in remote_lines(c["source_meta"]):
                    scanned+=1; obj=json.loads(row); key=obj.get("parent_asin")
                    if key in keys: f.write(row); found.add(key)
                    if scanned%5000==0: progress("pilot metadata", scanned, c["pilot_meta_scan"], unit="rows", matched=len(found))
                    if len(found)>=len(keys) or scanned>=c["pilot_meta_scan"]: break
            tmp.replace(raw/"meta.jsonl")
            manifest.update(meta_scanned=scanned,matched_products=len(found),requested_products=len(keys),
                warning="Первые строки служат отладке; пилот нерепрезентативен. CRC всего удалённого архива не проверен.")
            for kind in ("reviews","meta"):
                p=raw/(kind+".jsonl")
                manifest["files"].append({"kind":kind,"url":c["source_"+kind],"bytes":p.stat().st_size,"sha256":sha(p)})
        write_json(data/"data_manifest.json",manifest)
        log["manifest"]=str(data/"data_manifest.json")
