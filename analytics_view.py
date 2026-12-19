"""Общее представление для локального интерфейса и автономного отчёта."""
import json, math
from datetime import date
from html import escape
from pathlib import Path
from src import marts
from src.charts import chart_forest, chart_stacked, _svg, _text

def obj(p):
    return json.loads(p.read_text(encoding="utf-8")) if p.is_file() else {}

def f(v,pct=False):
    if v is None: return "—"
    if type(v) is bool: return "Да" if v else "Нет"
    if type(v) is int and not pct: return f"{v:,}".replace(","," ")
    if type(v) in (int,float):
        if not math.isfinite(v): return "—"
        return (f"{v*100:.2f}".rstrip("0").rstrip(".")+" %" if pct else f"{v:.4f}".rstrip("0").rstrip(".")).replace(".",",")
    return escape(str(v))

def grid(items):
    return '<div class="metrics">'+''.join(f'<div><span>{k}</span><strong>{v}</strong></div>' for k,v in items)+'</div>'

def table(rows, cols):
    if not rows: return '<p class="muted">Нет записей.</p>'
    return '<div class="scroll" tabindex="0"><table><thead><tr>'+''.join('<th>'+label+'</th>' for _,label,*_ in cols)+'</tr></thead><tbody>'+''.join('<tr>'+''.join('<td>'+f(r.get(k),bool(p))+'</td>' for k,label,*p in cols)+'</tr>' for r in rows)+'</tbody></table></div>'

def details(label,body):
    return '<details><summary>'+label+'</summary>'+body+'</details>'

def figure(title, graphic, caption):
    return '<figure><h3>'+title+'</h3>'+graphic+'<figcaption>'+caption+'</figcaption></figure>'

def timeline(rows,key,description,example=False):
    # Dates drive spacing; missing calendar months break lines rather than implying observations.
    records=sorted((r for r in rows if r.get(key) is not None),key=lambda r:r['month'])
    if not records: return '<p class="muted">Нет наблюдений.</p>'
    months=[date.fromisoformat(r['month']).year*12+date.fromisoformat(r['month']).month for r in records]
    lo,hi=months[0],months[-1]; pct=key=='low_share'
    ceiling=max([r[key] for r in records]+([r['baseline_median'] for r in records if r.get('baseline_median') is not None] if example else []))
    step=10**math.floor(math.log10(ceiling or 1)); ceiling=next(k*step for k in (1,2,3,4,5,6,8,10,12) if k*step >= (ceiling or 1))
    if pct: ceiling=min(1,ceiling)
    X=lambda m:60+570*(m-lo)/max(1,hi-lo)
    Y=lambda v:173-145*v/ceiling
    def short(v):
        return f(v,True) if pct else (f(v/1000)+' тыс.' if v>=1000 else f(round(v)))
    out=[]
    for i in range(5):
        v=ceiling*i/4; y=Y(v)
        out+=[f'<path d="M60 {y:.2f}H630" stroke="#e4deea"/>',_text(52,y+4,short(round(v,3) if pct else round(v/100)*100 if v>=1000 else v),12,'end','#665c70')]
    for j in sorted({round((len(records)-1)*i/3) for i in range(4)}):
        out.append(_text(X(months[j]),198,records[j]['period'],12,'middle','#665c70'))
    for field,color in ([(key,'#68448e'),('baseline_median','#39766a')] if example else [(key,'#68448e')]):
        path=[]; prev=None
        for m,r in zip(months,records):
            v=r.get(field)
            if v is None: prev=None; continue
            x,y=X(m),Y(v)
            path.append(('L' if prev==m-1 else 'M')+f'{x:.1f} {y:.1f}'); prev=m
            special=(example and r.get('is_anomaly') and field==key) or (r.get('is_partial') and field==key)
            radius=4 if special else 1.8 if len(records)<100 else 1.2
            tip=f(r['period'])+' · '+('Медиана: ' if field=='baseline_median' else '')+f(v,pct)+(' · сигнал' if special and example else ' · неполный месяц' if special else '')
            out.append(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{radius}" fill="{("#ac3c66" if example else "#865821") if special else color}"><title>{tip}</title></circle>')
        out.insert(4,'<path d="'+' '.join(path)+'" stroke="'+color+'" stroke-width="1.7" fill="none" '+('stroke-dasharray="5 3"' if field=='baseline_median' else '')+'/>')
    return '<div class="plot">'+_svg(665,208,''.join(out),description)+'</div>'

def bars(rows,label,key,pct=False):
    valid=[r for r in rows if r.get(key) is not None]
    maximum=max((r[key] for r in valid),default=1) or 1
    return ''.join('<div class="bar"><span>'+f(r.get(label))+'</span><i><em style="width:'+str(100*r[key]/maximum)+'%"></em></i><b>'+f(r[key],pct)+'</b></div>' for r in valid) or '<p>Нет записей.</p>'

def dynamics(D,T):
    m=D['monthly_stats']; partial=', '.join(f(r['period']) for r in m if r.get('is_partial'))
    return '<div class="pair">'+figure('Сколько отзывов оставляли',timeline(m,'reviews','Количество отзывов по месяцам'),'Отзывы за месяц · '+('неполный период: '+partial if partial else 'доступные месяцы'))+figure('Как менялась доля низких оценок',timeline(m,'low_share','Доля 1–2 звёзд'),'Доля отзывов с одной или двумя звёздами за месяц.')+'</div>'+details('Месяцы и точные значения · '+f(len(m)),table(m,[('period','Месяц'),('reviews','Отзывы'),('avg_rating','Средняя оценка'),('low_share','Доля 1–2 ★',1),('is_partial','Неполный')]))+details('Активность пользователей и чувствительность к порогу',bars(sorted(D['user_activity'],key=lambda r:r['sort_key']),'reviews_per_user','users')+table(D['user_threshold_sensitivity'],[('min_reviews','Минимум отзывов'),('users','Пользователи'),('share_mostly_low','Преимущественно низкие',1),('share_mostly_high','Преимущественно высокие',1)])+table(D['user_share_distribution'],[('share_from','Доля от',1),('share_to','До',1),('users_by_low_share','По низким оценкам'),('users_by_high_share','По высоким')]))
def categories(D,T):
    rows=sorted([r for r in D['category_stats'] if r['included']],key=lambda r:-r['low_share'])
    top=rows[:8]
    s='<p>Порог прошли <b>'+f(len(rows))+'</b> из '+f(len(D['category_stats']))+' подкатегорий. На графиках — до восьми с наибольшей долей оценок 1–2.</p>'
    if top:
        s+='<div class="pair">'+figure('Доля низких оценок',chart_forest([(r['subcategory'],r['low_share'],r['low_share_ci_low'],r['low_share_ci_high'],r['reviews']) for r in top],'Интервалы Уилсона'),'Точка — наблюдаемая доля, отрезок — 95%-й интервал Уилсона.')+figure('Распределение звёзд',chart_stacked([(r['subcategory'],[r[f'r{i}_share'] for i in range(1,6)]) for r in top],'Распределение оценок'),'Каждая полоса соответствует всем отзывам подкатегории.')+'</div>'
    return s+details('Подкатегории, прошедшие порог',table(rows,[('subcategory','Подкатегория'),('reviews','Отзывы'),('low_share','Доля 1–2 ★',1),('low_share_ci_low','ДИ от',1),('low_share_ci_high','ДИ до',1)]))+details('Сравнить пороги',table(D['category_sensitivity'],[('min_reviews','Минимум отзывов'),('groups','Группы'),('share_of_reviews','Доля отзывов',1)]))
def aspects(D,T):
    rows=D['aspect_by_rating']; values={(r['aspect'],r['rating']):r.get('share') for r in rows}
    maximum=max((v for v in values.values() if v is not None),default=1) or 1
    labels={'texture':'Текстура','scent':'Запах','packaging':'Упаковка'}
    cells='<tr><th>Аспект</th>'+''.join(f'<th>{i} ★</th>' for i in range(1,6))+'</tr>'
    for a in sorted({r['aspect'] for r in rows}):
        cells+='<tr><th>'+f(labels.get(a,a))+'</th>'
        for i in range(1,6):
            v=values.get((a,i));cells+=f'<td style="background:rgba(131,86,165,{.32*v/maximum if v is not None else 0:.3f})">{f(v,True)}</td>'
        cells+='</tr>'
    return '<p>Как часто в отзывах с каждой оценкой встречаются слова об уходе и упаковке.</p><div class="scroll"><table class="heat">'+cells+'</table></div>'+details('Сравнить отзывы с 1–2 и 4–5 звёздами',table(D['aspect_stats'],[('aspect','Аспект'),('low_share','Упоминания при 1–2 ★',1),('high_share','При 4–5 ★',1),('ratio_low_to_high','Отношение долей')]))
def anomalies(D,T):
    rows=sorted(D['anomalies'],key=lambda r:(-r['z_score'],r['parent_asin'],r['month']))
    s=grid([('Сигналы · товар × месяц',f(len(rows))),('Товаров проверено',f(T.get('products_checked'))),('Периодов проверено',f(T.get('product_months_checked')))])
    s+='<p>Сигнал означает, что доля отзывов с 1–2 звёздами необычно высока для этого товара относительно его предыдущих месяцев. Причину нужно проверять отдельно.</p>'
    if not rows:return s+'<p>В витрине нет отмеченных периодов.</p>'
    sample=list(dict.fromkeys(r['parent_asin'] for r in rows))[:5]
    series={a:[] for a in sample}
    for r in D['anomaly_series']:
        if r['parent_asin'] in series: series[r['parent_asin']].append(r)
    for i,a in enumerate(sample):
        signal=next(r for r in rows if r['parent_asin']==a)
        label=f(signal.get('product_title') or a)
        content='<p>'+label+' · '+f(a)+'</p>'+timeline(series[a],'low_share','Динамика низких оценок '+a,True)+'<p class="legend"><span><b>●</b> Доля 1–2 ★</span><span>– – Медиана истории</span><span><strong>●</strong> Сигнал</span></p>'
        if i==0:s+=figure('Товар с наибольшим отклонением',content,'Показаны все доступные оцениваемые месяцы этого товара. Пропуски не соединяются.')
        else:s+=details('История товара '+f(a),content)
    return s+details('15 самых сильных сигналов' if len(rows)>=15 else 'Сигналы по силе отклонения',table(rows[:15],[('product_title','Товар'),('period','Месяц'),('reviews','Отзывы'),('low_share','Доля 1–2 ★',1),('baseline_median','Медиана',1),('z_score','Z')]))
def classifier(D,T):
    rows=D['classification_metrics']; cols=[('model','Модель'),('macro_f1','Macro-F1'),('pr_auc','PR-AUC'),('accuracy','Accuracy'),('n','Отзывы')]
    selected=[r for r in rows if r.get('selected') and r.get('split')=='test']
    s='<p>Модель и порог выбраны по Macro-F1 на валидации. Ниже — проверка на более поздних отзывах, не участвовавших в выборе.</p>'+table(selected,cols)+details('Метрики на валидации',table([r for r in rows if r.get('split')=='validation'],cols))+details('Матрица ошибок выбранной модели · тест',table([r for r in D['confusion'] if r.get('selected')],[('actual','Факт'),('predicted','Прогноз'),('count','Отзывы')]))
    return s+details('Какие слова связаны с низкими и высокими оценками','<p>Коэффициенты модели на отдельных словах (tfidf_unigram_lr). Чем больше модуль веса, тем сильнее связь.</p><div class="pair">'+''.join('<div><h3>'+title+'</h3>'+table(sorted((r for r in D['classification_top_terms'] if r.get('direction')==k),key=lambda r:-abs(r['weight'])),[('term','Слово'),('weight','Вес')])+'</div>' for k,title in [('low','Низкие оценки'),('high','Высокие оценки')])+'</div>')
CSS="""
:root{color-scheme:light;--ink:#302439;--muted:#62576b;--line:#e1d9e6;--accent:#65428a}*{box-sizing:border-box}body{margin:0;color:var(--ink);font:16px/1.55 system-ui,sans-serif;background:linear-gradient(125deg,#e6ddf2,#f6eef6 55%,#eee7f3) fixed}main{max-width:1220px;margin:auto;padding:28px clamp(14px,3vw,48px) 64px}header,section,aside{background:#fffdfefe;border:1px solid var(--line);border-radius:20px;padding:clamp(18px,3vw,32px);margin:0 0 14px}header{background:radial-gradient(ellipse at 95% 8%,#d7c1e9,transparent 54%),linear-gradient(110deg,#fffaff,#eae0f2);padding:clamp(24px,4vw,46px)}.topline,.links,nav,.legend{display:flex;align-items:center;gap:12px;flex-wrap:wrap}.topline{justify-content:space-between}h1{font:500 clamp(34px,5vw,60px)/1.08 Georgia,serif;letter-spacing:-.04em;margin:22px 0 12px}h2{font-size:clamp(20px,2.4vw,27px);letter-spacing:-.035em;line-height:1.2;margin:0 0 15px}h3{font-size:17px;line-height:1.35;margin:0 0 12px}p{margin:8px 0 14px}a{color:var(--accent);text-underline-offset:3px}nav{gap:5px}nav a,.links a{display:inline-block;padding:6px 12px;border:1px solid #c9bad3;background:#fffb;border-radius:20px;text-decoration:none;font-size:14px}nav a[aria-current]{background:#60417e;color:white;border-color:#60417e}.links{padding:2px 0 15px;gap:6px}.links a{background:transparent;border-color:transparent}.links a:hover{background:#fff}.eyebrow{font-size:12px;color:#70597d;font-weight:720;letter-spacing:.09em;text-transform:uppercase}.metrics,.pair{display:grid;gap:12px;grid-template-columns:repeat(auto-fit,minmax(min(100%,145px),1fr))}.metrics>div{border-left:3px solid #cbb3dc;padding:6px 12px;background:#f7f2fa;border-radius:0 9px 9px 0}.metrics span{display:block;font-size:13px;color:var(--muted)}.metrics strong{font-size:clamp(20px,2vw,27px);letter-spacing:-.04em;font-variant-numeric:tabular-nums}.pair{grid-template-columns:repeat(2,minmax(0,1fr))}.pair>div,.pair>figure{min-width:0}figure{margin:8px 0 14px;border:1px solid var(--line);border-radius:13px;padding:16px;background:#fff}.plot{overflow-x:auto}svg{display:block;width:100%;height:auto}figure svg{display:block;width:100%;height:auto;max-height:310px}figcaption,.muted,.legend{font-size:14px;color:var(--muted)}figcaption{border-top:1px solid var(--line);margin-top:10px;padding-top:8px}.legend b{color:#68448e}.legend span{color:#39766a}.legend strong{color:#ac3c66}.scroll{overflow:auto}table{border-collapse:collapse;width:100%;font-variant-numeric:tabular-nums;font-size:14px}th,td{text-align:left;padding:9px;border-bottom:1px solid var(--line)}th{color:var(--muted);font-weight:600}.heat td{font-weight:650}.heat th,.heat td{text-align:center}.heat th:first-child{text-align:left}details{border-top:1px solid var(--line);padding:10px 0}summary{cursor:pointer;color:var(--accent);font-weight:620}summary:hover,a:hover{text-decoration:underline}details[open]>summary{margin-bottom:10px}.bar{display:grid;grid-template-columns:minmax(80px,1fr) 2fr 95px;align-items:center;gap:10px;font-size:14px;margin:.55em 0}.bar i{background:#eee7f3;border-radius:8px;height:9px}.bar em{background:#8463a2;border-radius:8px;display:block;height:100%}.bar b{text-align:right}section:target{outline:2px solid #b89cce;scroll-margin:12px}:focus-visible{outline:3px solid #77449b;outline-offset:2px}.notice{padding:10px 16px;border-left:3px solid #946282;background:#fff8fc}.stamp{display:block;margin-bottom:8px}footer{padding:14px;color:var(--muted)}@media(max-width:850px){.pair{grid-template-columns:1fr}}@media(max-width:600px){main{padding:10px}.links{gap:0}.links a{padding:5px 8px}.plot text{font-size:19px}.pair svg text{font-size:17px}.pair figure{overflow:auto}.pair figure>svg{min-width:550px}.metrics{grid-template-columns:1fr 1fr}figure{padding:9px}.topline{align-items:flex-start}.eyebrow{font-size:11px}.bar{grid-template-columns:1fr 1fr 70px}}@media print{body{background:white}.links,nav,.back{display:none}main{padding:0}section{break-inside:auto}figure{break-inside:avoid}}
"""
def render(root,mode,standalone=False):
    root=Path(root); result=root/'results'/mode
    D,errors,notes=marts.collect(result)
    quality=obj(result/'quality.json');summary=obj(result/'analysis_summary.json'); tasks=summary.get('tasks',{})
    ver=obj(result/'verification.json'); pub=obj(result/'publish_manifest.json')
    titles=['Динамика отзывов','Подкатегории','Аспекты ухода','Аномальные изменения','Классификация']
    modes={'full':'Полный','pilot':'Пилотный','demo':'Демо'}
    nav='' if standalone else '<nav aria-label="Набор данных">'+''.join(f'<a href="/analytics?mode={k}" '+('aria-current="page"' if k==mode else '')+'>'+label+'</a>' for k,label in modes.items())+'</nav>'
    back='' if standalone else '<a class="back" href="/">← Управление</a>'
    intro='<header><div class="topline"><span class="eyebrow">Amazon · Beauty &amp; Personal Care</span>'+nav+'</div><h1>Отзывы, оценки и аналитика ухода</h1><p>'+modes[mode]+' набор · '+f(quality.get('first_date'))+' — '+f(quality.get('last_date'))+'</p>'+back+'</header>'
    if mode!='full':intro+='<p class="notice">'+('Синтетические данные для демонстрации.' if mode=='demo' else 'Пилотная выборка: первые записи не представляют весь массив.')+'</p>'
    names=['Объём данных',*titles,'Скорость Spark']
    intro+='<div class="links">'+''.join(f'<a href="#s{i}">{v}</a>' for i,v in enumerate(names))+'</div>'
    def sec(i,content):return f'<section id="s{i}"><span class="eyebrow stamp">{"Набор данных" if i==0 else "Измерения" if i==6 else f"Анализ / 0{i}"}</span><h2>{names[i]}</h2>'+content+'</section>'
    raw=sum(d['unpacked_bytes'] for d in ver['datasets'])/2**30 if ver.get('status')=='ok' and ver.get('datasets') and all('unpacked_bytes' in d for d in ver['datasets']) else None
    body=sec(0,grid([(label,f(quality.get(k))) for k,label in [('input_rows','Исходные отзывы'),('output_rows','После очистки'),('duplicates_removed','Удалено дублей'),('products','Карточки товаров')]])+details('Проверка и полнота данных',grid([('JSONL после распаковки',f(round(raw,2))+' ГиБ' if raw is not None else '—'),('Некорректные JSONL-строки',f(ver.get('invalid_json_rows')) if ver.get('deep') else '—'),('Отзывы без карточки',f(quality.get('reviews_without_product'))),('Отзывы без пользователя',f(quality.get('reviews_without_user')))])))
    for i,func in enumerate((dynamics,categories,aspects,anomalies,classifier),1):
        task=tasks.get(str(i),{}); state=task.get('status')
        problems=[n+': '+e for n,e in errors.items() if marts.OWNER.get(n)==str(i)]
        if state!='ok':
            content='<p>'+{'skipped':'Задача пропущена','running':'Идёт расчёт','failed':'Ошибка расчёта'}.get(state,'Нет подтверждённого результата')+'. '+f(task.get('reason') or task.get('error') or '')+'</p>'
        elif problems:content='<p class="notice">'+f('; '.join(problems))+'</p>'
        else:content=func(D,task)
        body+=sec(i,content)
    bench=D.get('benchmark_summary',[])
    body+=sec(6,figure('Время обработки по режимам',bars(bench,'master','median_seconds'),'Медиана в секундах. Короче полоса — быстрее обработка.')+table(bench,[('master','Режим'),('repeats','Повторов'),('median_seconds','Медиана, с'),('speedup_vs_local1','Ускорение, ×'),('efficiency','Эффективность',1)]) if bench else '<p>'+f(errors.get('benchmark_summary','Нет результатов замеров.'))+'</p>')
    publication='Сохранённая публикация: '+f(pub.get('published_at'))+' · витрин: '+f(len(pub.get('marts',{}))) if pub.get('status')=='ok' else 'Нет подтверждения публикации в Elasticsearch.'
    body+='<aside><h2>Границы интерпретации</h2><p>Звёзды служат приближённой меткой настроения. Упоминание запаха или текстуры само по себе не означает недовольства. У сигналов аномалий нет ручной разметки; их точность не измерялась. Отзывы на один товар могут быть зависимы.</p><p>'+publication+'</p></aside>'
    return '<!doctype html><html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Отзывы, оценки и аналитика ухода</title><style>'+CSS+'</style></head><body><main>'+intro+body+'</main></body></html>'
