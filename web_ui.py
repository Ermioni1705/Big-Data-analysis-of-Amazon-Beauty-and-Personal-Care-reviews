"""Локальная панель управления Docker Compose. Только стандартная библиотека Python."""
import re
import json, subprocess, threading, os, webbrowser, sys
from pathlib import Path
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from collections import deque
from analytics_view import render as render_analytics
ROOT=Path(__file__).resolve().parent
LOCK=threading.Lock(); LOG=deque(maxlen=250); STATE={'running':False,'exit':None,'progress':{},'mode':'full','command':''}
COMMANDS={'download','prepare','analyze','publish','dashboard','report','doctor','benchmark','verify','verify-deep','demo','dashboard-import','publish-check'}

def worker(mode, command, limit, tasks, cap):
    try:
        args=['docker','compose','run','--rm','-T','app','--mode',mode,command]
        if command=='verify-deep': args[-1:]=['verify','--deep']
        if command=='download' and mode=='pilot': args+=['--limit',str(limit)]
        if command=='analyze': args+=['--tasks',','.join(map(str,tasks)),'--max-training-rows',str(cap)]
        if command=='publish-check': args[-1:]=['publish','--dry-run']
        if command=='dashboard-import': args[-1:]=['dashboard','--import-now']
        p=subprocess.Popen(args,cwd=ROOT,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,encoding='utf-8',errors='replace')
        for line in p.stdout:
            line=line.rstrip()
            with LOCK:
                if line.startswith('PROGRESS '):
                    try: STATE['progress']=json.loads(line[9:])
                    except ValueError: LOG.append(line)
                elif (stages:=re.findall(r'Stage (\d+):[^\]]*?\((\d+)\s*\+\s*(\d+)\)\s*/\s*(\d+)',line)):
                    st,done,active,total=stages[-1]
                    STATE['progress']={'stage':'Spark · стадия '+st,'unit':'tasks','done':int(done),'total':int(total)}
                else:
                    if STATE['progress'].get('unit')=='tasks': STATE['progress']={}
                    LOG.append(line)
        code=p.wait()
    except Exception as e:
        with LOCK: LOG.append(str(e))
        code=1
    with LOCK: STATE.update(running=False,exit=code,progress={})

def files(mode):
    raw=ROOT/'data'/mode/'raw'; out=[]
    if raw.exists():
        for p in sorted(raw.iterdir()):
            try:
                size=p.stat().st_size if p.is_file() else sum(f.stat().st_size for f in p.rglob('*') if f.is_file())
                out.append({'name':p.name,'bytes':size})
            except OSError: pass
    return out

def verification(mode):
    try:
        path=ROOT/'results'/mode/'verification.json'
        report=json.loads(path.read_text(encoding='utf-8'))
        manifest=ROOT/'data'/mode/'data_manifest.json'
        from src.source_manifest import changed
        side=path.with_name('verified_source.json')
        try:
            report['manifest_changed']=changed(manifest.read_bytes(),report,json.loads(side.read_text(encoding='utf-8')) if side.exists() else {})
        except (ValueError,OSError,TypeError,AttributeError):
            report['manifest_changed']=True
        return report
    except (OSError, ValueError): return None

HTML=r'''<!doctype html>
<html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Отзывы и аналитика</title>
<style>
:root{color-scheme:light;--paper:#fffdfb;--bg:#f7f4f0;--ink:#282322;--mute:#655d58;--line:#e6ddd6;--accent:#693c53;--rose:#f4e7ed;--green:#315c46}
*{box-sizing:border-box}html{scroll-behavior:smooth}body{margin:0;background:var(--bg);color:var(--ink);font:14px/1.5 system-ui,sans-serif}a{color:inherit;text-decoration:none}button,select,input{font:inherit;color:inherit}button,select,summary{cursor:pointer}button:focus-visible,a:focus-visible,input:focus-visible,select:focus-visible,summary:focus-visible{outline:2px solid var(--accent);outline-offset:3px}[hidden]{display:none!important}
.shell{max-width:1500px;margin:auto;display:grid;grid-template-columns:206px minmax(0,1fr);min-height:100vh}.rail{position:sticky;top:0;height:100vh;display:flex;flex-direction:column;padding:26px 18px;background:#f1ebe6;border-right:1px solid var(--line)}.rail-title{display:flex;gap:10px;align-items:center;margin:0 0 32px;font-weight:650}.mark{border-radius:9px;background:var(--rose);color:var(--accent);display:grid;place-items:center;width:31px;height:31px}.mark svg,.nav svg{width:17px;height:17px;fill:none;stroke:currentColor;stroke-width:1.6;stroke-linecap:round;stroke-linejoin:round}.nav{display:flex;align-items:center;gap:10px;padding:10px 11px;color:var(--mute);border-radius:7px;margin:2px 0}.nav:hover,.nav[aria-current]{background:var(--paper);color:var(--accent)}.nav[aria-current]{font-weight:700}.external{margin-top:auto;border-top:1px solid var(--line);padding:14px 10px 0;color:var(--mute)}
main{min-width:0;padding:32px clamp(18px,4vw,56px) 38px}.page{max-width:1050px;margin:auto}.top{display:flex;align-items:center;justify-content:space-between;gap:12px;padding-bottom:20px;border-bottom:1px solid var(--line);margin-bottom:23px}.top h1{font:normal clamp(24px,3vw,38px)/1.2 Georgia,serif;margin:0;letter-spacing:-.032em}.status{border-radius:999px;background:#ede6e0;color:#514641;padding:5px 11px;font-size:12px;white-space:nowrap}.status[data-tone=ok]{background:#e9f2e9;color:var(--green)}.status[data-tone=error]{background:#f6e4e8;color:#852743}.status::before{content:'';display:inline-block;width:6px;height:6px;margin-right:7px;vertical-align:2px;background:currentColor;border-radius:50%}
.columns{display:grid;grid-template-columns:1.12fr 1fr;gap:16px;align-items:stretch}.card{min-width:0;border:1px solid var(--line);border-radius:12px;background:var(--paper);padding:18px}.section{margin-top:16px;scroll-margin-top:16px}h2{font-size:16px;margin:0 0 12px}.controls{display:grid;gap:13px}.controls label{display:grid;gap:5px;font-size:12px;font-weight:650}.controls select,.controls input,.search{padding:8px 10px;background:#fff;border:1px solid #d9cfc8;border-radius:6px;width:100%}.fields{display:grid;grid-template-columns:1fr 1fr;gap:10px}.fields:has(#limit-field[hidden]){grid-template-columns:1fr}.primary{justify-self:start;background:var(--accent);color:white;border:0;border-radius:7px;padding:8px 15px;font-weight:650}.primary:hover{background:#542c41}.primary:disabled{opacity:.55;cursor:wait}#error{color:#852743;font-size:13px}
#stage{min-height:22px;color:var(--mute);margin:0 0 8px}progress{width:100%;height:9px;accent-color:var(--accent)}.metrics{display:grid;grid-template-columns:1.4fr 1fr .75fr;gap:8px;padding-top:13px;margin-top:12px;border-top:1px solid var(--line)}.metric{overflow-wrap:anywhere}.metric span{display:block;font-size:11px;color:var(--mute);margin-bottom:4px}.metric b{font-size:13px;font-weight:650}#rows{color:var(--mute);margin-bottom:0;font-size:12px}
.section-head{display:flex;align-items:center;justify-content:space-between;gap:12px;margin-bottom:8px}.section-head h2{margin:0}.search{width:min(220px,48%);font-size:13px}table{width:100%;border-collapse:collapse;font-size:13px;table-layout:fixed}th,td{text-align:left;padding:9px 5px;border-bottom:1px solid var(--line);overflow-wrap:anywhere}th{font-weight:650;color:var(--mute)}th:last-child,td:last-child{width:29%;text-align:right}tbody tr:last-child td{border:0}.empty{color:var(--mute)}summary{font-weight:650}pre{white-space:pre-wrap;overflow-wrap:anywhere;max-height:280px;overflow:auto;background:#f3eeea;padding:13px;border-radius:7px;color:#50433e;font:12px/1.55 monospace;margin-bottom:0}
@media(max-width:800px){.shell{grid-template-columns:1fr}.rail{top:auto;position:static;height:auto;display:flex;flex-direction:row;gap:4px;flex-wrap:wrap;padding:8px 12px;border-right:0;border-bottom:1px solid var(--line)}.rail-title{display:none}.nav{padding:7px;margin:0;gap:5px;font-size:12px}.external{margin:0 0 0 auto;border:0;padding:7px;font-size:12px}main{padding-top:20px}}
@media(max-width:560px){.columns{grid-template-columns:1fr}.top{align-items:flex-start;flex-direction:column;gap:8px}.card{padding:14px}}
@media(prefers-reduced-motion:reduce){html{scroll-behavior:auto}}
:root{--paper:#f9f3ff;--bg:#c4afea;--ink:#29203e;--mute:#594a70;--line:#fcf5ffcf;--accent:#633e9c;--rose:#e7d7fa}
body{background:radial-gradient(ellipse at 15% 8%,#efb6e8 0,transparent 39%),radial-gradient(ellipse at 90% 86%,#ebbbeb 0,transparent 44%),linear-gradient(133deg,#ac93df 0%,#e0d0f7 54%,#a894e1 100%);background-attachment:fixed}
.shell{max-width:1260px;margin:32px auto;min-height:0;padding:0 18px;grid-template-columns:104px minmax(0,1fr);gap:14px;align-items:start}
.rail,main{border:1px solid var(--line);background:#f7edff87;backdrop-filter:blur(18px);border-radius:24px;box-shadow:0 20px 48px #4f307223,inset 0 1px #fff9}
.rail{position:sticky;top:32px;height:auto;padding:12px 7px}.rail-title{display:grid;place-items:center;margin:3px 0 12px}.mark{width:39px;height:39px;border-radius:13px;background:#e4d0f7;color:#59358b}.mark svg{width:21px;height:21px}
.nav{display:grid;justify-items:center;gap:4px;padding:9px 3px;margin:2px 0;font-size:12px;color:#49375f;border-radius:12px}.nav:hover,.nav[aria-current]{background:#f9f0ffc9;color:#543280}.external{margin:10px 0 0;padding:9px 2px 3px;border-color:#ad93cb5e;text-align:center;font-size:12px}
main{padding:clamp(15px,3vw,32px)}.top{padding:19px 20px;margin-bottom:14px;border:1px solid var(--line);border-radius:16px;background:linear-gradient(115deg,#f9edffdd,#e9d2faaf 60%,#d9c4f5aa)}.top h1{font:650 clamp(19px,2.65vw,33px)/1.2 system-ui,sans-serif;letter-spacing:-.033em}.status{background:#faf2ffbd;color:#533a76}.status[data-tone=ok]{background:#e8f5ee}.status[data-tone=error]{background:#ffe7f2}
.columns{gap:12px}.section{margin-top:12px}.card{background:#faf4ffcf;border:1px solid #fff;border-radius:17px;box-shadow:0 6px 16px #67468c0e;padding:17px}.controls{gap:11px}.controls label,.metric span{font-size:12px}.controls select,.controls input,.search{background:#fffc;border-color:#c8b3e3;border-radius:9px;min-height:37px}.primary{border-radius:10px;background:#633e9c;padding:9px 17px}.primary:hover{background:#543184}.metrics{border-color:#d7c8e8}.metric b{font-size:14px}.section-head{min-height:36px}th,td{border-color:#e4d8ef}pre{background:#eee3f7;color:#392c4e}table{font-size:14px}
@media(max-width:800px){.shell{grid-template-columns:1fr;margin:12px auto;padding:0 11px;gap:9px}.rail{position:static;flex-direction:row;justify-content:space-around;padding:6px;border-radius:17px}.rail-title{display:none}.nav{display:flex;gap:5px;padding:7px}.external{margin:0;padding:7px;border:0;align-self:center}main{border-radius:19px}}
@media(max-width:560px){.top{padding:14px}.card{padding:14px}}
</style></head><body>
<div class="shell">
<nav class="rail" aria-label="Разделы"><div class="rail-title"><span class="mark"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M19 4C9 4 5 9 5 15a5 5 0 0 0 5 5c6 0 10-6 9-16ZM5 20 15 9"/></svg></span></div>
<a class="nav" href="#operations" aria-current="location"><svg viewBox="0 0 24 24" aria-hidden="true"><rect x="4" y="5" width="16" height="14" rx="2"/><path d="M4 10h16M10 10v9"/></svg>Обзор</a>
<a class="nav" href="#collection"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M3 7h7l2 3h9v9H3Z"/></svg>Файлы</a>
<a class="nav" href="#integrity"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M12 3 4 6v6c0 5 8 9 8 9s8-4 8-9V6Z M8 12l3 3 5-6"/></svg>Контроль</a>
<a class="nav" href="#history"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M6 4h12v16H6zM9 9h6m-6 4h6"/></svg>Журнал</a>
<a class="nav" id="analytics-link" href="/analytics?mode=full">Аналитика</a>
<a class="external" id="kib" href="http://localhost:5601" target="_blank" rel="noopener">Kibana ↗</a><a class="external" id="report-link" href="/report?mode=full" hidden target="_blank" rel="noopener">HTML-отчёт ↗</a></nav>
<main><div class="page"><header class="top"><h1>Отзывы, оценки и аналитика ухода</h1><div id="status" class="status" role="status">Ожидание</div></header>
<div class="columns" id="operations">
<section class="card"><h2>Запуск операции</h2>
<form id="launch" class="controls"><div class="fields"><label>Набор данных<select id="mode"><option value="full">Полный</option><option value="pilot">Пилотный</option><option value="demo">Демо</option></select></label><label id="limit-field" hidden>Лимит отзывов<input id="limit" type="number" min="1" step="1" value="20000" required></label></div>
<label>Операция<select id="cmd"><option value="demo">Полный сценарий Demo</option><option value="download">Сбор данных</option><option value="verify">Проверка целостности</option><option value="verify-deep">Полная проверка JSONL</option><option value="prepare">Подготовка</option><option value="analyze">Аналитика</option><option value="publish">Публикация результатов</option><option value="publish-check">Проверить публикацию (без записи)</option><option value="dashboard">Сформировать дашборд</option><option value="dashboard-import">Сформировать и импортировать в Kibana</option><option value="report">HTML-отчёт</option><option value="benchmark">Замеры производительности</option><option value="doctor">Диагностика</option></select></label>
<fieldset id="analysis-options" hidden><legend>Аналитические задачи</legend><label style="display:inline-flex;align-items:center;margin-right:10px"><input type="checkbox" name="task" style="width:auto;min-height:0" value="1" checked>Динамика</label><label style="display:inline-flex;align-items:center;margin-right:10px"><input type="checkbox" name="task" style="width:auto;min-height:0" value="2" checked>Подкатегории</label><label style="display:inline-flex;align-items:center;margin-right:10px"><input type="checkbox" name="task" style="width:auto;min-height:0" value="3" checked>Аспекты</label><label style="display:inline-flex;align-items:center;margin-right:10px"><input type="checkbox" name="task" style="width:auto;min-height:0" value="4" checked>Аномалии</label><label style="display:inline-flex;align-items:center;margin-right:10px"><input type="checkbox" name="task" style="width:auto;min-height:0" value="5" checked>Классификация</label><label>Лимит строк на каждую выборку<input id="cap" type="number" min="2" step="1" value="50000"></label></fieldset>
<button class="primary" id="start">Запустить</button><output id="error" role="alert" hidden></output></form></section>
<section class="card"><h2>Ход операции <span id="percent" hidden style="font-size:13px;color:var(--accent);margin-left:6px"></span></h2><p id="stage">Операция не запущена</p><progress aria-label="Ход операции" id="bar" max="100" value="0"></progress><div class="metrics"><div class="metric"><span>Обработано</span><b id="amount">—</b></div><div class="metric"><span>Скорость</span><b id="speed">—</b></div><div class="metric"><span>Осталось</span><b id="eta">—</b></div></div><p id="rows" hidden></p></section></div>
<section class="card section" id="collection"><div class="section-head"><h2>Файлы набора</h2><input id="search" class="search" type="search" aria-label="Поиск по имени файла" placeholder="Поиск по имени"></div><table><thead><tr><th scope="col">Имя</th><th scope="col">Объём</th></tr></thead><tbody id="files"></tbody></table></section>
<section class="card section" id="integrity"><div class="section-head"><h2>Целостность хранилища</h2><span id="verify-status" class="status">Не проверено</span></div>
<p id="verify-date" class="empty">Отчёт о проверке пока отсутствует.</p>
<div class="metrics"><div class="metric"><span>Файлы / архивы</span><b id="verify-count">—</b></div><div class="metric"><span>Фрагменты JSONL</span><b id="verify-parts">—</b></div><div class="metric"><span>Некорректные строки</span><b id="verify-invalid">—</b></div></div>
<table><thead><tr><th>Набор</th><th>Записи</th><th>Результат</th></tr></thead><tbody id="verify-datasets"></tbody></table>
<pre id="verify-errors" hidden></pre><p class="empty">Отображается результат последнего запуска проверки, а не непрерывный контроль файлов.</p></section>
<details class="card section" id="history"><summary>Журнал операций</summary><pre id="log">Журнал пуст</pre></details></div></main></div>
<script>
const $=id=>document.getElementById(id), mb=n=>Number.isFinite(n)?(n/1048576).toFixed(2)+' МиБ':'—', number=n=>Number.isFinite(n)?n.toLocaleString('ru-RU'):'—';
let sending=false,running=false, polling=false;
function sync(){
 const demo=$('mode').value==='demo', cmd=$('cmd');
 for(const option of cmd.options)option.disabled=(demo&&['download','verify','verify-deep'].includes(option.value))||(!demo&&option.value==='demo');
 $('analytics-link').href='/analytics?mode='+$('mode').value;
 if(cmd.selectedOptions[0].disabled)cmd.value=demo?'demo':'publish-check';
 $('analysis-options').hidden=cmd.value!=='analyze';$('analysis-options').disabled=cmd.value!=='analyze';
 $('report-link').href='/report?mode='+$('mode').value;
 $('kib').href='http://localhost:5601/app/dashboards#/view/amazon-beauty-'+$('mode').value+'-dashboard';
 const pilot=$('mode').value==='pilot'&&cmd.value==='download';
 $('limit-field').hidden=!pilot;$('limit').disabled=!pilot;
}
$('cmd').onchange=sync;$('mode').onchange=()=>{sync();drawFiles([]);drawVerification(null);poll()};
for(const item of document.querySelectorAll('.nav'))item.onclick=()=>{document.querySelector('.nav[aria-current]')?.removeAttribute('aria-current');item.setAttribute('aria-current','location');if(item.hash==='#history')$('history').open=true};
let listed=[];
function drawFiles(files=listed){
 listed=files;
 const query=$('search').value.trim().toLocaleLowerCase('ru-RU');
 const visible=files.filter(f=>f.name.toLocaleLowerCase('ru-RU').includes(query));
 const tr=(...values)=>{const row=document.createElement('tr');for(const value of values){const td=document.createElement('td');td.textContent=value;row.append(td)}return row};
 if(!visible.length){const row=tr(files.length?'Ничего не найдено':'Файлов пока нет','—');row.className='empty';$('files').replaceChildren(row);return}
 $('files').replaceChildren(...visible.map(f=>tr(f.name,mb(f.bytes))));
}
$('search').oninput=()=>drawFiles();
function drawVerification(v){
 const status=$('verify-status'); status.textContent=!v?'Не проверено':v.manifest_changed?'Исходный манифест не подтверждён':v.status==='ok'?(v.deep?'Полная проверка пройдена':'Базовая проверка пройдена'):'Есть ошибки';
 status.dataset.tone=!v?'':v.manifest_changed||v.status!=='ok'?'error':'ok';
 $('verify-date').textContent=v?'Последняя проверка: '+(v.finished_utc||'—')+' · '+number(v.seconds)+' с':'Отчёт о проверке пока отсутствует.';
 $('verify-count').textContent=v?number(v.files_checked):'—';
 $('verify-parts').textContent=v?number((v.datasets||[]).reduce((a,d)=>a+d.fragments,0)):'—';
 $('verify-invalid').textContent=v&&v.deep?number(v.invalid_json_rows):'Не проверялись';
 const rows=(v?.datasets||[]).map(d=>{const tr=document.createElement('tr');for(const value of [d.kind==='reviews'?'Отзывы':'Метаданные',number(d.rows),d.status==='ok'?'OK':'Ошибка']){const td=document.createElement('td');td.textContent=value;tr.append(td)}return tr});
 $('verify-datasets').replaceChildren(...rows);
 $('verify-errors').textContent=(v?.errors||[]).join('\n');$('verify-errors').hidden=!$('verify-errors').textContent;
}
async function poll(){
 if(polling)return;polling=true;const selected=$('mode').value;
 try{
  const r=await fetch('/state?mode='+selected,{cache:'no-store'});if(!r.ok)throw new Error();const s=await r.json(),p=s.progress||{};
  running=s.running;$('start').disabled=sending||running;
  const status=$('status');status.textContent=running?'В работе':s.exit===null?'Ожидание':s.exit===0?'Готово':'Ошибка · '+s.exit;
  if(running) $('start').textContent='Выполняется…';else $('start').textContent='Запустить';
  status.dataset.tone=s.exit===0?'ok':s.exit!==null?'error':'';
  $('stage').textContent=p.stage|| (running?('Выполняется · '+($('cmd').querySelector('option[value="'+s.command+'"]')?.textContent||s.command)):s.exit===0?'Операция завершена':s.exit!==null?'Операция завершилась с ошибкой':'Операция не запущена');
  if(p.total>0)$('bar').value=Math.max(0,Math.min(100,p.done/p.total*100));else if(running)$('bar').removeAttribute('value');else $('bar').value=s.exit===0?100:0;
  const percent=$('percent');
  percent.hidden=!(p.total>0 && Number.isFinite(p.done));
  percent.textContent=percent.hidden?'':Math.round($('bar').value)+'% этапа';
  $('amount').textContent=p.stage?(p.unit==='tasks'?number(p.done)+' / '+number(p.total)+' задач стадии':p.unit==='rows'?number(p.done)+' / '+number(p.total)+' строк':mb(p.done)+' / '+mb(p.total)):'—';
  $('speed').textContent=p.speed?(p.unit==='rows'?number(Math.round(p.speed))+' строк/с':mb(p.speed)+'/с'):'—';
  $('eta').textContent=p.eta!=null?Math.ceil(p.eta)+' с':'—';
  $('rows').textContent=p.rows!=null?'Распаковано: '+number(p.rows)+' строк · '+mb(p.unpacked_bytes):p.matched!=null?'Найдено товаров: '+number(p.matched):'';
  $('rows').hidden=!$('rows').textContent;
  if(selected===$('mode').value){drawFiles(s.files);drawVerification(s.verification);$('report-link').hidden=!s.has_report}
  const log=$('log'),bottom=log.scrollHeight-log.scrollTop-log.clientHeight<40;
  if(s.exit!==null&&s.exit!==0&&s.log.length&&log.textContent!==s.log.join('\n'))$('history').open=true;
  log.textContent=s.log.join('\n')||'Журнал пуст';if(bottom)log.scrollTop=log.scrollHeight;
 }catch(e){$('status').textContent='Нет связи';$('status').dataset.tone='error'}
 finally{polling=false;if(selected!==$('mode').value)poll()}
}
$('launch').onsubmit=async e=>{
 e.preventDefault();if(running||sending)return;sending=true;$('start').disabled=true;$('error').hidden=true;
 try{
  const r=await fetch('/start',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({mode:$('mode').value,command:$('cmd').value,tasks:[...document.querySelectorAll('[name=task]:checked')].map(x=>Number(x.value)),cap:Number($('cap').value),limit:$('limit').disabled?20000:Number($('limit').value)})});
  const s=await r.json();if(!r.ok)throw new Error(s.error||'Не удалось запустить операцию');running=true;
 }catch(e){$('error').textContent=e.message;$('error').hidden=false}
 finally{sending=false;$('start').disabled=running;poll()}
};
sync();drawFiles([]);poll();setInterval(poll,1500);
</script></body></html>
'''

class Handler(BaseHTTPRequestHandler):
    def log_message(self,*args): pass
    def send(self, data, status=200, kind='application/json'):
        b = (json.dumps(data, ensure_ascii=False) if kind == 'application/json' else data).encode('utf-8')
        try:
            self.send_response(status)
            self.send_header('Content-Type', kind + '; charset=utf-8')
            self.send_header('Content-Length', str(len(b)))
            self.send_header('Cache-Control', 'no-store')
            self.end_headers()
            self.wfile.write(b)
        except (ConnectionAbortedError, ConnectionResetError, BrokenPipeError):
            return

    def do_GET(self):
        if self.path == '/':
            self.send(HTML, kind='text/html')
            return
        if self.path.startswith('/analytics?mode='):
            mode = self.path.split('=', 1)[1]
            if mode not in ('demo', 'pilot', 'full'):
                self.send({'error': 'Invalid mode'}, 400)
                return
            self.send(render_analytics(ROOT, mode), kind='text/html')
            return
        if self.path.startswith('/report?mode='):
            mode=self.path.split('=',1)[1]
            if mode not in ('full','demo','pilot'): self.send({'error':'Invalid mode'},400); return
            file=ROOT/'results'/mode/'report/report.html'
            if file.is_file(): self.send(file.read_text(encoding='utf-8'),kind='text/html')
            else: self.send('Отчёт ещё не сформирован.',404,'text/plain')
            return
        if self.path.startswith('/state?mode='):
            mode = self.path.split('=', 1)[1]
            mode = mode if mode in ('pilot', 'full', 'demo') else 'full'
            with LOCK:
                s = {**STATE, 'log': list(LOG)}
            s['has_report']=(ROOT/'results'/mode/'report/report.html').is_file()
            s['files'] = files(mode)
            s['verification'] = verification(mode)
            self.send(s)
            return
        self.send({'error': 'Not found'}, 404)

    def do_POST(self):
        if self.path!='/start': self.send({'error':'Not found'},404); return
        if self.headers.get('Origin') not in ('http://127.0.0.1:8765','http://localhost:8765'): self.send({'error':'Invalid origin'},403); return
        try:
            n=int(self.headers.get('Content-Length',0))
            if not 0<n<4096:raise ValueError
            d=json.loads(self.rfile.read(n)); mode=d['mode']; command=d['command']; limit=int(d['limit'])
            if mode not in ('full','pilot','demo') or command not in COMMANDS or limit<1 or (mode=='demo' and command in ('download','verify','verify-deep')) or (command=='demo' and mode!='demo'):raise ValueError
            tasks=d.get('tasks',[1,2,3,4,5]); cap=d.get('cap',50000)
            if command=='analyze' and (type(cap) is not int or cap<2 or not isinstance(tasks,list) or not tasks or any(type(t) is not int or not 1<=t<=5 for t in tasks) or len(tasks)!=len(set(tasks))): raise ValueError
        except Exception: self.send({'error':'Проверьте параметры: выберите задачи и лимит строк не меньше двух.'},400); return
        with LOCK:
            if STATE['running']: self.send({'error':'Операция уже выполняется'},409); return
            try:
                check=subprocess.run(['docker','compose','ps','--status','running','--format','json','app'],cwd=ROOT,capture_output=True,text=True,timeout=10)
                if check.returncode: raise RuntimeError(check.stderr)
                if check.stdout.strip() not in ('','[]'): self.send({'error':'Контейнер app уже работает. Завершите предыдущий запуск.'},409); return
            except Exception as e: self.send({'error':str(e)},503); return
            STATE.update(running=True,exit=None,progress={},mode=mode,command=command); LOG.clear(); threading.Thread(target=worker,args=(mode,command,limit,tasks,cap),daemon=True).start()
        self.send({'ok':True})

if __name__ == '__main__':
    server = ThreadingHTTPServer(('127.0.0.1', 8765), Handler)

    print('http://127.0.0.1:8765', flush=True)
    webbrowser.open('http://127.0.0.1:8765')

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print('\nСервер остановлен.')
    finally:
        server.server_close()
