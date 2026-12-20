"""Встроенные SVG: оси и диаграммы Антона."""
from html import escape
LOW, HIGH, GREY, INK, LINE = "#a0375e", "#7954a0", "#716777", "#34273e", "#ded7e2"
RATING_COLORS = [LOW, "#d98b6a", "#c9ced4", "#7c9fcf", HIGH]
PALETTE = [HIGH, LOW, "#2f7d5b", "#8a5fb0", "#c28a1d", "#3a8fa3"]


def _n(v):
    return f"{int(round(v)):,}".replace(",", "\u00a0")


def _p(v, d=1):
    return f"{v * 100:.{d}f}".replace(".", ",") + "\u00a0%"


def _f(v, d=3):
    return f"{v:.{d}f}".replace(".", ",")


def _e(x):
    return escape(str(x), quote=True)


def _svg(w, h, body, label):
    return (f'<svg viewBox="0 0 {w} {h}" role="img" aria-label="{_e(label)}" '
            f'xmlns="http://www.w3.org/2000/svg">{body}</svg>')


def _text(x, y, s, size=11, anchor="start", fill=INK, extra=""):
    return f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size}" text-anchor="{anchor}" fill="{fill}" {extra}>{_e(s)}</text>'


def _axis_y(x0, x1, y0, y1, vmin, vmax, fmt, ticks=4):
    out = []
    for i in range(ticks + 1):
        v = vmin + (vmax - vmin) * i / ticks
        y = y1 - (y1 - y0) * i / ticks
        out.append(f'<line x1="{x0}" x2="{x1}" y1="{y:.1f}" y2="{y:.1f}" stroke="{LINE}" stroke-width="1"/>')
        out.append(_text(x0 - 6, y + 4, fmt(v), 10, "end", GREY))
    return "".join(out)


def _xlabels(labels, xs, y, every):
    return "".join(_text(x, y, lab, 10, "middle", GREY) for i, (lab, x) in enumerate(zip(labels, xs)) if i % every == 0)


def chart_bars(labels, values, partial, title):
    w, h, l, r, t, b = 760, 260, 56, 12, 12, 34
    vmax = max(values) * 1.08 or 1
    n = len(values)
    bw = (w - l - r) / n
    body = _axis_y(l, w - r, t, h - b, 0, vmax, _n)
    xs = []
    for i, v in enumerate(values):
        x = l + i * bw
        hh = (h - t - b) * v / vmax
        xs.append(x + bw / 2)
        body += (f'<rect x="{x + 0.5:.1f}" y="{h - b - hh:.1f}" width="{max(bw - 1, 1):.1f}" height="{hh:.1f}" '
                 f'fill="{GREY if partial[i] else HIGH}"><title>{_e(labels[i])}: {_n(v)}</title></rect>')
    body += _xlabels(labels, xs, h - 14, max(1, n // 10))
    return _svg(w, h, body, title)


def chart_line(labels, values, partial, title, color=LOW):
    w, h, l, r, t, b = 760, 260, 56, 12, 12, 34
    lo, hi = min(values), max(values)
    pad = (hi - lo) * 0.15 or 0.01
    lo, hi = max(0, lo - pad), hi + pad
    n = len(values)
    xs = [l + (w - l - r) * (i + 0.5) / n for i in range(n)]
    ys = [h - b - (h - t - b) * (v - lo) / (hi - lo) for v in values]
    body = _axis_y(l, w - r, t, h - b, lo, hi, lambda v: _p(v, 0))
    pts = " ".join("%.1f,%.1f" % (x, y) for x, y in zip(xs, ys))
    body += f'<polyline fill="none" stroke="{color}" stroke-width="1.8" points="{pts}"/>'
    for i, (x, y) in enumerate(zip(xs, ys)):
        body += (f'<circle cx="{x:.1f}" cy="{y:.1f}" r="3" fill="{GREY if partial[i] else color}">'
                 f'<title>{_e(labels[i])}: {_p(values[i])}</title></circle>')
    body += _xlabels(labels, xs, h - 14, max(1, n // 10))
    return _svg(w, h, body, title)


def chart_forest(rows, title):
    """rows: (подпись, значение, нижняя, верхняя, n)."""
    rh, l, r, t = 26, 190, 70, 10
    w, h = 760, t + rh * len(rows) + 34
    lo = max(0, min(x[2] for x in rows) - 0.01)
    hi = max(x[3] for x in rows) + 0.01
    sx = lambda v: l + (w - l - r) * (v - lo) / (hi - lo)
    body = ""
    for i in range(5):
        v = lo + (hi - lo) * i / 4
        x = sx(v)
        body += f'<line x1="{x:.1f}" x2="{x:.1f}" y1="{t}" y2="{h - 30}" stroke="{LINE}"/>' + _text(x, h - 14, _p(v, 0), 10, "middle", GREY)
    for i, (lab, v, a, bnd, n) in enumerate(rows):
        y = t + rh * i + rh / 2
        body += _text(l - 8, y + 4, (lab[:24]+"…" if len(lab)>25 else lab), 11, "end")
        body += f'<line x1="{sx(a):.1f}" x2="{sx(bnd):.1f}" y1="{y}" y2="{y}" stroke="{GREY}" stroke-width="2.5"/>'
        body += f'<circle cx="{sx(v):.1f}" cy="{y}" r="4.5" fill="{LOW}"><title>{_e(lab)}: {_p(v)} [{_p(a)}; {_p(bnd)}], n={_n(n)}</title></circle>'
        body += _text(w - r + 8, y + 4, f"n={_n(n)}", 10, "start", GREY)
    return _svg(w, h, body, title)


def chart_stacked(rows, title):
    """rows: (подпись, [доли 1..5])."""
    rh, l, r, t = 26, 190, 20, 10
    w, h = 760, t + rh * len(rows) + 30
    body = ""
    for i, (lab, shares) in enumerate(rows):
        y = t + rh * i
        body += _text(l - 8, y + rh / 2 + 3, (lab[:24]+"…" if len(lab)>25 else lab), 11, "end")
        x = l
        tot = sum(shares) or 1
        for k, s in enumerate(shares):
            wd = (w - l - r) * s / tot
            body += f'<rect x="{x:.1f}" y="{y + 3}" width="{wd:.1f}" height="{rh - 8}" fill="{RATING_COLORS[k]}"><title>{_e(lab)}, {k + 1}★: {_p(s)}</title></rect>'
            x += wd
    for k in range(5):
        x = l + k * 70
        body += f'<rect x="{x}" y="{h - 18}" width="10" height="10" fill="{RATING_COLORS[k]}"/>' + _text(x + 14, h - 9, f"{k + 1}★", 10, "start", GREY)
    return _svg(w, h, body, title)
