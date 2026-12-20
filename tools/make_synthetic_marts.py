"""Изолированный тест публикации. Создаёт только новый каталог в системном temp."""
import argparse,json,tempfile
from pathlib import Path
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--sandbox',action='store_true',required=True);p.parse_args()
    root=Path(tempfile.mkdtemp(prefix='beauty-test-'))/'results'/'demo'
    root.mkdir(parents=True)
    rows=[{'month':'2020-01-01','period':'2020-01','reviews':10,'low_share':0.2,'is_partial':False}]
    marts={'monthly_stats':rows,'user_activity':[{'sort_key':'01','reviews_per_user':'1','users':10}],
          'user_share_distribution':[],'user_threshold_sensitivity':[]}
    for n,items in marts.items():
        d=root/n;d.mkdir();(d/'part-00000.json').write_text(''.join(json.dumps(r)+'\n' for r in items),encoding='utf8')
    (root/'analysis_summary.json').write_text(json.dumps({'mode':'demo','tasks':{'1':{'status':'ok','marts':{k:len(v) for k,v in marts.items()}}}}),encoding='utf8')
    print(root)
if __name__=='__main__':main()
