"""Контракт публичных агрегатов PySpark. Читаем только известные part-файлы."""
import json
import math
from datetime import date
from .common import paths

FORBIDDEN_FIELDS = {"user_id","user_key","review_key","reviewerid","reviewer_name","title","text","body","review_text"}
GROUPS = {
 1: "monthly_stats user_activity user_threshold_sensitivity user_share_distribution",
 2: "category_stats category_sensitivity", 3: "aspect_stats aspect_by_rating aspect_by_category",
 4: "anomalies anomaly_series", 5: "classification_metrics confusion classification_errors_by_category classification_top_terms"}
OWNER = {n: str(i) for i, ns in GROUPS.items() for n in ns.split()}
STAGES = "scan_count monthly categories aspects users".split()
FIELDS = {
    'anomalies': {'parent_asin': 'keyword', 'product_title': 'keyword', 'subcategory': 'keyword', 'month': 'date', 'period': 'keyword', 'reviews': 'long', 'low_reviews': 'long', 'low_share': 'double', 'baseline_median': 'double', 'baseline_mad': 'double', 'z_score': 'double', 'history_months': 'long', 'is_anomaly': 'boolean'},
    'anomaly_series': {'parent_asin': 'keyword', 'product_title': 'keyword', 'subcategory': 'keyword', 'month': 'date', 'period': 'keyword', 'reviews': 'long', 'low_reviews': 'long', 'low_share': 'double', 'is_anomaly': 'boolean', 'baseline_median': 'double', 'z_score': 'double'},
    'aspect_by_category': {'subcategory': 'keyword', 'low_reviews': 'long', 'aspect': 'keyword', 'mentions': 'long', 'share': 'double'},
    'aspect_by_rating': {'aspect': 'keyword', 'rating': 'long', 'reviews': 'long', 'mentions': 'long', 'share': 'double'},
    'aspect_stats': {'aspect': 'keyword', 'pattern': 'keyword', 'low_reviews': 'long', 'low_mentions': 'long', 'low_share': 'double', 'low_share_ci_low': 'double', 'low_share_ci_high': 'double', 'high_reviews': 'long', 'high_mentions': 'long', 'high_share': 'double', 'high_share_ci_low': 'double', 'high_share_ci_high': 'double', 'ratio_low_to_high': 'double'},
    'benchmark_runs': {'mode': 'keyword', 'master': 'keyword', 'cores': 'long', 'rows': 'long', 'seconds': 'double', 'rows_per_second': 'double', 'startup_seconds': 'double', 'stages': 'object', 'cpu_count': 'long', 'repeat': 'long'},
    'benchmark_summary': {'master': 'keyword', 'cores': 'long', 'repeats': 'long', 'rows': 'long', 'median_seconds': 'double', 'min_seconds': 'double', 'max_seconds': 'double', 'median_rows_per_second': 'double', 'speedup_vs_local1': 'double', 'efficiency': 'double', 'median_startup_seconds': 'double'},
    'category_sensitivity': {'min_reviews': 'long', 'is_base_threshold': 'boolean', 'groups': 'long', 'share_of_reviews': 'double', 'worst_group': 'keyword', 'worst_low_share': 'double', 'best_group': 'keyword', 'best_low_share': 'double', 'top3': 'keyword'},
    'category_stats': {'subcategory': 'keyword', 'reviews': 'long', 'avg_rating': 'double', 'r1': 'long', 'r2': 'long', 'r3': 'long', 'r4': 'long', 'r5': 'long', 'low_reviews': 'long', 'r1_share': 'double', 'r2_share': 'double', 'r3_share': 'double', 'r4_share': 'double', 'r5_share': 'double', 'low_share': 'double', 'low_share_ci_low': 'double', 'low_share_ci_high': 'double', 'included': 'boolean', 'min_reviews': 'long'},
    'classification_errors_by_category': {'subcategory': 'keyword', 'test_reviews': 'long', 'low_reviews': 'long', 'errors': 'long', 'false_negatives': 'long', 'false_positives': 'long', 'error_rate': 'double', 'miss_rate_low': 'double', 'enough_reviews': 'boolean', 'model': 'keyword'},
    'classification_metrics': {'model': 'keyword', 'split': 'keyword', 'status': 'keyword', 'macro_f1': 'double', 'pr_auc': 'double', 'roc_auc': 'double', 'precision_low': 'double', 'recall_low': 'double', 'f1_low': 'double', 'f1_high': 'double', 'accuracy': 'double', 'tp': 'long', 'fp': 'long', 'fn': 'long', 'tn': 'long', 'n': 'long', 'low_share': 'double', 'selected': 'boolean', 'threshold': 'double', 'reason': 'keyword'},
    'classification_top_terms': {'term': 'keyword', 'weight': 'double', 'direction': 'keyword'},
    'confusion': {'model': 'keyword', 'actual': 'keyword', 'predicted': 'keyword', 'count': 'long', 'selected': 'boolean'},
    'monthly_stats': {'month': 'date', 'reviews': 'long', 'avg_rating': 'double', 'low_reviews': 'long', 'high_reviews': 'long', 'verified_reviews': 'long', 'period': 'keyword', 'low_share': 'double', 'high_share': 'double', 'low_share_ci_low': 'double', 'low_share_ci_high': 'double', 'is_partial': 'boolean'},
    'user_activity': {'reviews_per_user': 'keyword', 'sort_key': 'keyword', 'users': 'long', 'reviews': 'long', 'share_of_reviews': 'double', 'low_share': 'double', 'high_share': 'double'},
    'user_share_distribution': {'share_from': 'double', 'share_to': 'double', 'users_by_low_share': 'long', 'users_by_high_share': 'long', 'min_reviews': 'long'},
    'user_threshold_sensitivity': {'min_reviews': 'long', 'is_base_threshold': 'boolean', 'users': 'long', 'share_of_reviews': 'double', 'users_mostly_low': 'long', 'users_mostly_high': 'long', 'share_mostly_low': 'double', 'share_mostly_high': 'double', 'median_low_share': 'double'},
}
REQUIRED = {
 'monthly_stats':'month period reviews low_share is_partial', 'user_activity':'sort_key reviews_per_user users',
 'user_threshold_sensitivity':'min_reviews users','user_share_distribution':'share_from share_to min_reviews',
 'category_stats':'subcategory reviews included low_share low_share_ci_low low_share_ci_high r1_share r2_share r3_share r4_share r5_share',
 'category_sensitivity':'min_reviews groups','aspect_stats':'aspect low_mentions high_mentions',
 'aspect_by_rating':'aspect rating reviews mentions','aspect_by_category':'aspect subcategory mentions',
 'anomalies':'parent_asin month period low_share is_anomaly z_score', 'anomaly_series':'parent_asin month period low_share is_anomaly',
 'classification_metrics':'status', 'classification_top_terms':'term weight direction','confusion':'model selected actual predicted count',
 'classification_errors_by_category':'model subcategory errors test_reviews','benchmark_runs':'master repeat rows seconds stages',
 'benchmark_summary':'master repeats median_seconds'}
SCHEMAS={k:{'fields':v,'required':REQUIRED[k].split()} for k,v in FIELDS.items()}

def results_dir(mode): return paths(mode)[1]

def index_mapping(name):
    props={k:{'type':t} for k,t in FIELDS[name].items()}
    if 'month' in props: props['month']['format']='strict_date'
    if 'stages' in props: props['stages'].update(dynamic='strict',properties={k:{'type':'double'} for k in STAGES})
    return {'dynamic':'strict','properties':props}

def validate(name,r):
    if not isinstance(r,dict): raise ValueError('ожидался JSON-объект')
    schema=SCHEMAS[name]; fields=schema['fields']
    if set(r)-fields.keys(): raise ValueError('поля вне публичной схемы: '+', '.join(sorted(r.keys()-fields.keys())))
    needed=list(schema['required'])
    if name=='classification_metrics':
        if r.get('status')=='skipped': needed+=['reason']
        elif r.get('status')=='ok': needed+='model split selected macro_f1 pr_auc n'.split()
        else: raise ValueError('неизвестный статус модели')
    if any(r.get(k) is None for k in needed): raise ValueError('нет обязательных полей')
    if name=='classification_metrics' and r.get('status')=='ok' and r.get('split') not in ('test','validation'): raise ValueError('неизвестная часть выборки')
    if name=='anomalies' and r.get('is_anomaly') is not True: raise ValueError('ожидался сигнал')
    if name=='category_stats':
        if abs(sum(r[f'r{i}_share'] for i in range(1,6))-1)>.001: raise ValueError('сумма долей оценок')
        if not r['low_share_ci_low']-.000051<=r['low_share']<=r['low_share_ci_high']+.000051: raise ValueError('интервал Уилсона')
    for k,v in r.items():
        if v is None: continue
        t=fields[k]
        valid=(type(v) is str if t in ('keyword','date') else type(v) is bool if t=='boolean'
               else type(v) is int and 0<=v<2**63 if t=='long' else type(v) in (int,float) and math.isfinite(v) if t=='double'
               else isinstance(v,dict) and not(v.keys()-set(STAGES)) and all(type(x) in (float,int) and math.isfinite(x) and x>=0 for x in v.values()))
        if not valid: raise ValueError('тип/значение '+k)
        if t=='date' and date.fromisoformat(v).isoformat()!=v: raise ValueError('дата '+k)
        if ('share' in k and t=='double' or k in ('macro_f1','pr_auc','roc_auc','accuracy','precision_low','recall_low','f1_low','f1_high','error_rate','miss_rate_low')) and not 0<=v<=1: raise ValueError('доля вне диапазона: '+k)
    return r

def read(root,name):
    d=root/name
    if not d.is_dir(): return [],[],[],False
    rows=[]; count=0; issues=[]
    files=sorted(p for p in d.glob('part-*') if p.suffix in {'.json','.jsonl','.ndjson'})
    if not files and not (d/'_SUCCESS').exists(): return [],[f'{name}: отсутствуют части и маркер завершения'],[],True
    for p in files:
        with p.open(encoding='utf-8') as f:
            for i,line in enumerate(f,1):
                if not line.strip(): continue
                try: rows.append(validate(name,json.loads(line)))
                except (TypeError,ValueError) as exc:
                    count+=1
                    if count<=3: issues.append(f'{name}/{p.name}:{i}: {exc}')
    if count: issues.append(f'{name}: некорректных строк: {count}')
    return rows,issues,[],True

def load(mode,name): return read(results_dir(mode),name)

def collect(root):
    data,errors,notes={},{},{}
    def obj(path):
        return json.loads(path.read_text(encoding='utf-8')) if path.exists() else {}
    summary=obj(root/'analysis_summary.json')
    for name in FIELDS:
        owner=OWNER.get(name)
        task=summary.get('tasks',{}).get(owner,{}) if owner else {}
        if owner and task.get('status')!='ok':
            notes[name]=task.get('reason') or task.get('error') or task.get('status','нет подтверждения'); continue
        rows,err,_,found=read(root,name)
        if not found:
            if owner or (root/'benchmark.json').exists(): errors[name]='отсутствует витрина'
            else: notes[name]='замеры отсутствуют'
        elif err: errors[name]='; '.join(err)
        elif (expected:=task.get('marts',{}).get(name)) is not None and len(rows)!=expected:
            errors[name]=f'ожидалось {expected} строк, прочитано {len(rows)}'
        else: data[name]=rows
    return data,errors,notes
