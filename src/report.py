"""Автономный отчёт с общими SVG и проверенным контрактом витрин."""
from analytics_view import render
from .common import ROOT, paths
def run(mode):
    out=paths(mode)[1]/'report'/'report.html'
    html=render(ROOT,mode,standalone=True)
    out.parent.mkdir(parents=True,exist_ok=True)
    tmp=out.with_suffix('.html.tmp')
    tmp.write_text(html,encoding='utf-8'); tmp.replace(out)
    print('Отчёт:',out)
    return out
