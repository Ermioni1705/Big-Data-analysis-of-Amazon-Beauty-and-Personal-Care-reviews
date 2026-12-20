"""Привязка отчёта проверки к исходному манифесту, отдельно от производной статистики."""
import hashlib, json
from pathlib import Path
from .common import paths, write_json

def digest(b): return hashlib.sha256(b).hexdigest()
def projection(data):
    obj=json.loads(data)
    if not isinstance(obj,dict): raise ValueError("Ожидался объект")
    # Исключаем только известную сводку snapshot. Неизвестные поля остаются под контролем.
    if isinstance(obj.get('storage'),dict):
        keep={k:v for k,v in obj['storage'].items() if k not in
              ('raw_bytes','processed_bytes','review_rows','products','quality_file')}
        if keep: obj['storage']=keep
        else: obj.pop('storage')
    return obj
def key(data): return digest(json.dumps(projection(data),ensure_ascii=False,sort_keys=True,separators=(',',':')).encode())
def bind(mode):
    data,out=paths(mode); report=out/'verification.json'
    raw=(data/'data_manifest.json').read_bytes(); v=json.loads(report.read_text(encoding='utf-8'))
    if v.get('status')=='ok' and digest(raw)==v.get('manifest_sha256'):
        write_json(out/'verified_source.json',{'manifest_sha256':v['manifest_sha256'],'source_sha256':key(raw)})
def changed(raw,report,side):
    expected=report.get('manifest_sha256')
    if digest(raw)==expected: return False
    if side.get('manifest_sha256')==expected and expected and side.get('source_sha256')==key(raw): return False
    # Старый отчёт до первого prepare: проверяем именно SHA прежних байтов.
    if 'storage' in json.loads(raw):
        legacy=json.dumps(projection(raw),ensure_ascii=False,indent=2)
        return not any(digest(v.encode())==expected for v in (legacy,legacy.replace('\n','\r\n')))
    return True
