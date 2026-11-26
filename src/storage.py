"""Инвентаризация файлового хранилища; Parquet не объявляется СУБД."""
import json
from .common import paths,size,write_json
def snapshot(mode,quality):
    data,result=paths(mode);p=data/"data_manifest.json"
    manifest=json.loads(p.read_text(encoding="utf-8")) if p.exists() else {"mode":mode,"synthetic":mode=="demo","source":"local import"}
    manifest["storage"]={"raw_bytes":size(data/"raw"),"processed_bytes":size(data/"processed"),
        "review_rows":quality["output_rows"],"products":quality["products"],"quality_file":str(result/"quality.json")}
    write_json(p,manifest)
