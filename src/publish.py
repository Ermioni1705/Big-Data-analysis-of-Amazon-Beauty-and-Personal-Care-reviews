"""Модуль 3: публикация витрин в Elasticsearch и импорт дашбордов в Kibana.

Схема публикации (без простоя и без «полупубликации»):
  1. каждая витрина читается и проверяется (схема, диапазоны, запрет user_id/текстов);
  2. создаётся НОВЫЙ индекс amazon_beauty_<mode>_<витрина>_<метка времени> со строгим mapping;
  3. данные загружаются через Bulk API, ошибки отдельных документов приводят к отказу;
  4. после refresh число документов сверяется с числом строк витрины;
  5. только если все витрины прошли проверку, одним атомарным запросом _aliases
     алиасы amazon_beauty_<mode>_<витрина> переключаются на новые индексы;
  6. до отправки _aliases сбой отменяет загрузку; при потере ответа индексы сохраняются для сверки.
Публикуются только агрегаты: идентификаторы пользователей и тексты отзывов не индексируются.
"""
from __future__ import annotations

import json
import os
import sys
import time
from uuid import uuid4
from .common import write_json
from datetime import datetime, timezone
from pathlib import Path

from . import marts

PREFIX = "amazon_beauty"
BULK_CHUNK = 2000


class PublishError(RuntimeError):
    pass


def _in_docker() -> bool:
    return Path("/.dockerenv").exists()


def es_url() -> str:
    return os.environ.get("ES_URL") or os.environ.get("ELASTICSEARCH_URL") or ("http://elasticsearch:9200" if _in_docker() else "http://localhost:9200")


def kibana_url() -> str:
    return os.environ.get("KIBANA_URL") or ("http://kibana:5601" if _in_docker() else "http://localhost:5601")


def alias_name(mode: str, name: str) -> str:
    return f"{PREFIX}_{mode}_{name}"


def _session():
    import requests
    s = requests.Session()
    user, pwd = os.environ.get("ELASTIC_USER"), os.environ.get("ELASTIC_PASSWORD")
    if user and pwd:
        s.auth = (user, pwd)
    return s


def _call(s, method, url, ok=(200,), retries=3, **kw):
    last = None
    for attempt in range(retries):
        try:
            r = s.request(method, url, timeout=120, **kw)
        except Exception as e:  # сетевые сбои
            last = e
            time.sleep(1.5 * (attempt + 1))
            continue
        if r.status_code in (429, 502, 503):
            last = PublishError(f"{method} {url}: HTTP {r.status_code}")
            time.sleep(1.5 * (attempt + 1))
            continue
        if r.status_code not in ok:
            raise PublishError(f"{method} {url}: HTTP {r.status_code}: {r.text[:400]}")
        return r
    raise PublishError(f"{method} {url}: не удалось выполнить запрос ({last})")


def _wait_ready(s, base, timeout=90):
    end = time.time() + timeout
    while time.time() < end:
        try:
            r = s.get(f"{base}/_cluster/health", params={"wait_for_status": "yellow", "timeout": "5s"}, timeout=10)
            if r.status_code == 200:
                return r.json()
        except Exception:
            pass
        time.sleep(3)
    raise PublishError(f"Elasticsearch недоступен по адресу {base}. Запустите: docker compose up -d elasticsearch")


def _bulk(s, base, index, rows):
    sent = 0
    for i in range(0, len(rows), BULK_CHUNK):
        lines = []
        for j, row in enumerate(rows[i:i + BULK_CHUNK], start=i):
            lines.append(json.dumps({"index": {"_index": index, "_id": str(j)}}))
            lines.append(json.dumps(row, ensure_ascii=False))
        body = ("\n".join(lines) + "\n").encode("utf-8")
        r = _call(s, "POST", f"{base}/_bulk", headers={"Content-Type": "application/x-ndjson"}, data=body)
        res = r.json()
        if len(res.get("items",[])) != len(lines)//2: raise PublishError("Неполный ответ Bulk API")
        if res.get("errors"):
            errs = [it["index"]["error"] for it in res["items"] if it["index"].get("error")]
            raise PublishError(f"Bulk: {len(errs)} ошибок в индексе {index}; пример: {errs[0]}")
        sent += len(res["items"])
    return sent


def _collect(mode):
    """Читает все витрины. Возвращает (данные, проблемы, предупреждения)."""
    data, errors, notes = marts.collect(marts.results_dir(mode))
    problems = [f"{n}: {v}" for n,v in errors.items()]
    warnings = [f"{n}: {v}" for n,v in notes.items()]
    summary_path=marts.results_dir(mode)/"analysis_summary.json"
    if summary_path.exists():
        tasks=json.loads(summary_path.read_text(encoding="utf-8")).get("tasks",{})
        for number,task in tasks.items():
            if task.get("status") not in ("ok","skipped"):
                problems.append(f"Задача {number}: {task.get('status')} — предыдущая публикация сохраняется")
    if not data: problems.append("Нет подтверждённых витрин для публикации")
    return data, problems, warnings


def run(mode: str, dry_run: bool = False) -> dict:
    data, problems, warnings = _collect(mode)
    print(f"Режим: {mode} | Elasticsearch: {es_url()} | {'DRY-RUN' if dry_run else 'публикация'}")
    for name, rows in data.items():
        print(f"  {name:<24} {len(rows):>8} док.  → алиас {alias_name(mode, name)}")
    for w in warnings:
        print(f"  ! {w}")
    for p in problems:
        print(f"  ✗ {p}")

    if problems:
        print("Публикация остановлена: исправьте витрины (алиасы и индексы не тронуты).")
        raise SystemExit(1)
    if dry_run:
        print("Проверка пройдена. Dry-run: в Elasticsearch ничего не отправлено.")
        return {"status": "dry-run-ok", "docs": {n: len(r) for n, r in data.items()}}

    base = es_url()
    s = _session()
    _wait_ready(s, base)
    ts = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S%f")+"_"+uuid4().hex[:8]
    created: dict[str, str] = {}
    switching = False
    try:
        for name, rows in data.items():
            index = f"{alias_name(mode, name)}_{ts}"
            _call(s, "PUT", f"{base}/{index}", json={
                "settings": {"number_of_shards": 1, "number_of_replicas": 0},
                "mappings": marts.index_mapping(name)})
            created[name] = index
            _bulk(s, base, index, rows)
            _call(s, "POST", f"{base}/{index}/_refresh")
            cnt = _call(s, "GET", f"{base}/{index}/_count").json()["count"]
            if cnt != len(rows):
                raise PublishError(f"{name}: в индексе {cnt} документов, ожидалось {len(rows)}")
            print(f"  ✓ {name}: {cnt} документов проверено")
        # Include old aliases for now-skipped tasks so stale results disappear together.
        old = {n: _indices_of_alias(s, base, alias_name(mode,n)) for n in marts.SCHEMAS}
        actions, reverse = [], []
        for n, previous in old.items():
            alias = alias_name(mode,n)
            for idx in previous:
                actions.append({"remove":{"index":idx,"alias":alias,"must_exist":True}})
                reverse.append({"add":{"index":idx,"alias":alias}})
            if n in created:
                actions.append({"add":{"index":created[n],"alias":alias}})
                reverse.insert(0,{"remove":{"index":created[n],"alias":alias,"must_exist":True}})
        txn = marts.results_dir(mode)/"publication_history"/ts
        write_json(txn/"rollback.json",{"actions":reverse})
        write_json(txn/"intended.json",{"before":old,"after":created})
        switching = True
        reply = _call(s,"POST",base+"/_aliases",retries=1,json={"actions":actions}).json()
        if reply.get("acknowledged") is not True or reply.get("errors"):
            raise PublishError("Не подтверждено переключение алиасов")
    except Exception:
        if switching:
            print("Состояние алиасов требует сверки с intended.json. Индексы сохранены.")
        else:
            for idx in created.values():
                try: _call(s,"DELETE",base+"/"+idx,ok=(200,404),retries=1)
                except Exception as exc: print("Не удалось очистить",idx,exc)
        raise

    manifest = {
        "status": "ok", "mode": mode, "published_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "elasticsearch": base,
        "marts": {n: {"index": created[n], "alias": alias_name(mode, n), "documents": len(data[n])} for n in created},
    }
    out = marts.results_dir(mode)
    out.mkdir(parents=True, exist_ok=True)
    write_json(out / "publish_manifest.json", manifest)
    write_json(txn / "published.json", manifest)
    print("Готово: алиасы переключены, манифест сохранён в publish_manifest.json")
    return manifest


def _indices_of_alias(s, base, alias):
    r = s.get(f"{base}/_alias/{alias}", timeout=30)
    if r.status_code == 404:
        return []
    r.raise_for_status()
    return list(r.json().keys())


def dashboard(mode: str, import_now: bool = False) -> Path:
    """Формирует dashboards/kibana_<mode>.ndjson и, при import_now, импортирует его в Kibana."""
    from . import dashboards
    rdir = marts.results_dir(mode)
    data, errors, notes = marts.collect(rdir)
    if errors: raise PublishError(str(errors))
    if not data: raise PublishError("Нет подтверждённых витрин")
    best=max(data.get("anomalies",[]), key=lambda r:r["z_score"], default={})
    objects = dashboards.build(mode, alias_name, {k for k,v in data.items() if v},best.get("parent_asin"))
    out_dir = Path("dashboards")
    out_dir.mkdir(exist_ok=True)
    path = out_dir / f"kibana_{mode}.ndjson"
    path.write_text("\n".join(json.dumps(o, ensure_ascii=False) for o in objects) + "\n", encoding="utf-8")
    print(f"Сохранено: {path} ({len(objects)} объектов: визуализации и дашборд)")
    if not import_now:
        print("Импорт вручную: Kibana → Stack Management → Saved Objects → Import; или добавьте --import-now.")
        return path

    base = kibana_url()
    s = _session()
    deadline = time.time() + 120
    while True:
        try:
            r = s.get(f"{base}/api/status", timeout=10)
            if r.status_code == 200 and r.json().get("status", {}).get("overall", {}).get("level") == "available":
                break
        except Exception:
            pass
        if time.time() > deadline:
            raise PublishError(f"Kibana недоступна по адресу {base}. Запустите: docker compose up -d kibana")
        time.sleep(4)
    with path.open("rb") as fh:
        r = _call(s, "POST", f"{base}/api/saved_objects/_import", params={"overwrite": "true"},
                  headers={"kbn-xsrf": "true"}, files={"file": (path.name, fh.read(), "application/ndjson")})
    res = r.json()
    if not res.get("success"):
        raise PublishError(f"Kibana отклонила импорт: {json.dumps(res.get('errors', res), ensure_ascii=False)[:600]}")
    print(f"Импортировано объектов: {res.get('successCount')}. Дашборд: "
          f"{base}/app/dashboards#/view/{dashboards.dashboard_id(mode)}")
    return path


if __name__ == "__main__":  # python -m src.publish <mode> [--dry-run]
    m = sys.argv[1] if len(sys.argv) > 1 else "pilot"
    run(m, "--dry-run" in sys.argv)
