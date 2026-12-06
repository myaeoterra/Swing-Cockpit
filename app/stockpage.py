"""
Swing Cockpit v3.3 - stock detail page (/stock/NVDA).

Server-rendered SVG chart (no external JavaScript or CDN):
  candlesticks + volume, SMA20/50/200, 52-week closing high, trade-plan levels
  (entry / stop / 2R), open paper-trade levels, paper-trade entry/exit markers,
  logged signal markers, earnings markers, hover read-out.
Plus: header (last, change, MQS, priority, tags, watchlist), trade plan + paper buy,
key stats vs SPY, MQS history, earnings history with reaction, signals with forward
returns, paper trades, alerts and note for this stock.

Prices on the chart use the CURRENT share basis (adjusted closes rescaled by the latest
raw/adjusted ratio), so they line up with today's quotes and trade levels.
Pure rendering: all data is gathered by swing_cockpit.stock_data().
"""
from __future__ import annotations

import html, json, math

import numpy as np
import pandas as pd

E = html.escape
RANGES = {"3m": 63, "6m": 126, "1y": 252, "2y": 504}
TAG_COL = {"BREAKOUT": "#2563eb", "NEAR_HIGH": "#0891b2", "EARN_GAP": "#7c3aed",
           "PULLBACK": "#d97706", "VOL_SURGE": "#db2777"}
W, L, R, TOP, PH, GAP, VH, BOT = 1000, 8, 74, 12, 360, 18, 80, 26
H = TOP + PH + GAP + VH + BOT


def pct(x, d=1):
    return "" if x is None or (isinstance(x, float) and not math.isfinite(x)) else f"{x * 100:+.{d}f}%"


def num(x, spec=".2f", suffix=""):
    return "" if x is None or (isinstance(x, float) and not math.isfinite(x)) else format(x, spec) + suffix


def cls(x):
    return "pos" if x is not None and x > 0 else "neg" if x is not None and x < 0 else ""


def slink(sym, text=None):
    base = sym.replace(".US", "")
    return f"<a class='sl' href='/stock/{E(base)}'>{E(text if text is not None else base)}</a>"


# ----------------------------- CHART ----------------------------------------
def chart_svg(d, levels, markers, earn_days, hi52):
    """d: DataFrame (date index) with open/high/low/close/volume/sma20/sma50/sma200 on current basis."""
    n = len(d)
    if n < 2:
        return "<div class='mut'>Not enough price history.</div>", "[]"
    slot = (W - L - R) / n
    bw = max(1.0, slot * 0.68)
    lo, hi = float(d["low"].min()), float(d["high"].max())
    for p, *_ in levels:
        if lo * 0.7 <= p <= hi * 1.3:
            lo, hi = min(lo, p), max(hi, p)
    if hi52 and lo * 0.7 <= hi52 <= hi * 1.3:
        hi = max(hi, hi52)
    pad = (hi - lo) * 0.04 or hi * 0.02 or 1
    lo, hi = lo - pad, hi + pad
    vmax = float(d["volume"].max()) or 1.0
    x = lambda i: L + slot * (i + 0.5)
    yp = lambda v: TOP + (hi - v) / (hi - lo) * PH
    vt = TOP + PH + GAP
    yv = lambda v: vt + VH - v / vmax * VH
    out = []
    # grid + price labels
    for k in range(6):
        v = lo + (hi - lo) * k / 5
        y = yp(v)
        out.append(f"<line x1='{L}' x2='{W - R}' y1='{y:.1f}' y2='{y:.1f}' class='g'/>"
                   f"<text x='{W - R + 4}' y='{y + 4:.1f}' class='ax'>{v:,.2f}</text>")
    # month labels
    months = d.index.to_period("M")
    step = 1 if n <= 140 else 2 if n <= 300 else 3
    shown = 0
    for i in range(1, n):
        if months[i] != months[i - 1]:
            if shown % step == 0:
                lab = d.index[i].strftime("%b" if d.index[i].month != 1 else "%b %Y")
                out.append(f"<line x1='{x(i):.1f}' x2='{x(i):.1f}' y1='{TOP}' y2='{vt + VH}' class='g'/>"
                           f"<text x='{x(i):.1f}' y='{H - 8}' class='ax' text-anchor='middle'>{lab}</text>")
            shown += 1
    # volume + candles
    o, h, l, c, vol = (d[k].to_numpy(float) for k in ("open", "high", "low", "close", "volume"))
    for i in range(n):
        up = c[i] >= o[i]
        col = "#16a34a" if up else "#dc2626"
        out.append(f"<rect x='{x(i) - bw / 2:.1f}' y='{yv(vol[i]):.1f}' width='{bw:.1f}' height='{vt + VH - yv(vol[i]):.1f}' "
                   f"fill='{col}' opacity='.35'/>")
        out.append(f"<line x1='{x(i):.1f}' x2='{x(i):.1f}' y1='{yp(h[i]):.1f}' y2='{yp(l[i]):.1f}' stroke='{col}'/>")
        top, bot = yp(max(o[i], c[i])), yp(min(o[i], c[i]))
        out.append(f"<rect x='{x(i) - bw / 2:.1f}' y='{top:.1f}' width='{bw:.1f}' height='{max(bot - top, 0.8):.1f}' fill='{col}'/>")
    # SMAs
    for k, col in (("sma20", "#f59e0b"), ("sma50", "#2563eb"), ("sma200", "#7c3aed")):
        seg, segs = [], []
        for i, v in enumerate(d[k].to_numpy(float)):
            if math.isfinite(v):
                seg.append(f"{x(i):.1f},{yp(v):.1f}")
            elif seg:
                segs.append(seg); seg = []
        if seg:
            segs.append(seg)
        for s in segs:
            if len(s) > 1:
                out.append(f"<polyline fill='none' stroke='{col}' stroke-width='1.6' points='{' '.join(s)}'/>")
    # 52W high
    if hi52 and lo <= hi52 <= hi:
        out.append(f"<line x1='{L}' x2='{W - R}' y1='{yp(hi52):.1f}' y2='{yp(hi52):.1f}' stroke='#64748b' stroke-dasharray='2 3'/>"
                   f"<text x='{L + 4}' y='{yp(hi52) - 3:.1f}' class='lv' fill='#64748b'>52W high {hi52:,.2f}</text>")
    # levels (price, label, colour, dashed)
    used = []
    for p, lab, col, dash in levels:
        if not lo <= p <= hi:
            continue
        y = yp(p)
        ty = y + 4
        while any(abs(ty - u) < 11 for u in used):
            ty += 11
        used.append(ty)
        out.append(f"<line x1='{L}' x2='{W - R}' y1='{y:.1f}' y2='{y:.1f}' stroke='{col}' stroke-width='1.3'"
                   f"{' stroke-dasharray=\"6 4\"' if dash else ''}/>"
                   f"<rect x='{W - R + 1}' y='{ty - 10:.1f}' width='{R - 2}' height='13' fill='{col}' rx='2'/>"
                   f"<text x='{W - R + 4}' y='{ty:.1f}' class='lvw'>{E(lab)} {p:,.2f}</text>")
    # earnings markers
    idx = d.index
    for ed in earn_days:
        i = idx.searchsorted(ed)
        if 0 <= i < n:
            out.append(f"<g><title>Earnings {ed.date()}</title><path d='M{x(i) - 5:.1f},{TOP + PH} l5,-9 l5,9 z' fill='#7c3aed'/>"
                       f"<text x='{x(i):.1f}' y='{TOP + PH - 11}' class='ax' text-anchor='middle' fill='#7c3aed'>E</text></g>")
    # signal / trade markers
    for dt, kind, label, col in markers:
        i = idx.searchsorted(pd.Timestamp(dt))
        if not 0 <= i < n or idx[i] != pd.Timestamp(dt):
            continue
        if kind == "signal":
            out.append(f"<g><title>{E(label)}</title><circle cx='{x(i):.1f}' cy='{yp(h[i]) - 7:.1f}' r='3.2' fill='{col}'/></g>")
        elif kind == "entry":
            y = yp(l[i]) + 6
            out.append(f"<g><title>{E(label)}</title><path d='M{x(i):.1f},{y:.1f} l6,10 l-12,0 z' fill='{col}'/></g>")
        elif kind == "exit":
            y = yp(h[i]) - 6
            out.append(f"<g><title>{E(label)}</title><path d='M{x(i):.1f},{y:.1f} l6,-10 l-12,0 z' fill='{col}'/></g>")
    out.append(f"<line id='ck-xh' x1='-10' x2='-10' y1='{TOP}' y2='{vt + VH}' stroke='#94a3b8' stroke-dasharray='3 3'/>")
    out.append(f"<rect id='ck-hit' x='{L}' y='{TOP}' width='{W - L - R}' height='{vt + VH - TOP}' fill='transparent'/>")
    svg = (f"<svg id='ck-chart' viewBox='0 0 {W} {H}' width='100%' role='img' "
           f"aria-label='Daily candlestick chart, {n} sessions' data-l='{L}' data-slot='{slot:.4f}' data-w='{W}'>"
           + "".join(out) + "</svg>")
    data = [[str(dt.date()), round(float(o[i]), 2), round(float(h[i]), 2), round(float(l[i]), 2),
             round(float(c[i]), 2), int(vol[i])] for i, dt in enumerate(idx)]
    return svg, json.dumps(data).replace("</", "<\\/")


CHART_JS = r"""
(function(){
 var svg=document.getElementById('ck-chart'), tip=document.getElementById('ck-tip'), src=document.getElementById('ck-cdata');
 if(!svg||!tip||!src) return;
 var D=JSON.parse(src.textContent), L=+svg.dataset.l, S=+svg.dataset.slot, W=+svg.dataset.w, xh=document.getElementById('ck-xh');
 function f(v){return Number(v).toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2});}
 function show(i){ if(i<0||i>=D.length) return; var r=D[i], p=i>0?D[i-1][4]:null;
  var ch=p?((r[4]/p-1)*100).toFixed(2)+'%':'';
  tip.textContent=r[0]+'  O '+f(r[1])+'  H '+f(r[2])+'  L '+f(r[3])+'  C '+f(r[4])+'  '+(ch&&ch[0]!=='-'?'+':'')+ch+'  Vol '+Number(r[5]).toLocaleString('en-US');
  var x=L+S*(i+0.5); xh.setAttribute('x1',x); xh.setAttribute('x2',x);}
 function at(e){var b=svg.getBoundingClientRect(); var vx=(e.clientX-b.left)/b.width*W; return Math.floor((vx-L)/S);}
 svg.addEventListener('mousemove',function(e){show(at(e));});
 svg.addEventListener('touchstart',function(e){ if(e.touches[0]) show(at(e.touches[0])); },{passive:true});
 svg.addEventListener('mouseleave',function(){ show(D.length-1); });
 show(D.length-1);
})();
"""

CHART_CSS = """
#ck .chart{position:relative;background:var(--card);border:1px solid var(--bd);border-radius:8px;padding:6px}
#ck .chart svg text{font:11px Segoe UI,Arial,sans-serif}
#ck .chart .ax{fill:var(--mut)} #ck .chart .g{stroke:var(--bd);stroke-width:1}
#ck .chart .lv{font-size:10px} #ck .chart .lvw{fill:#fff;font-size:10px;font-weight:600}
#ck .tip{font:12px Consolas,monospace;padding:4px 6px;color:var(--fg);min-height:18px;font-variant-numeric:tabular-nums}
#ck .legend{display:flex;flex-wrap:wrap;gap:10px;font-size:11px;color:var(--mut);margin:4px 0}
#ck .legend i{display:inline-block;width:14px;height:3px;vertical-align:middle;margin-right:3px}
#ck .hdr{display:flex;flex-wrap:wrap;gap:8px 22px;align-items:baseline}
#ck .hdr .sym{font-size:26px;font-weight:700}
#ck a.sl{color:inherit;text-decoration:none;border-bottom:1px dotted var(--mut)} #ck a.sl:hover{color:#2563eb}
"""


# ----------------------------- PAGE -----------------------------------------
def render_stock(d):
    """d = dict from swing_cockpit.stock_data()."""
    sym, base = d["symbol"], d["symbol"].replace(".US", "")
    r = d["row"] or {}
    plan = r.get("plan") or {}
    rng = d["range"]
    # ---- header
    tags = "".join(f"<span class='tag t-{t}'>{t}</span>" for t in r.get("tags", []))
    prio = f"<span class='pr pr-{r['priority']}' title='Review priority; not a recommendation'>{r['priority']} review</span>" if r.get("priority") else "<span class='mut'>no review priority</span>"
    wl = d["wl"] or {}
    wls = wl.get("status", "")

    def wbtn(st, lab):
        on = wls == st
        return (f"<button type='button' class='sm{' on' if on else ''}' data-wl='{st if not on else 'CLEAR'}' data-sym='{E(sym)}' "
                f"aria-pressed='{str(on).lower()}'>{lab}</button>")
    ew = d["days_to_earnings"] is not None and d["days_to_earnings"] <= 5
    mq = d["mqs"]
    header = (f"<div class='card' style='margin-top:10px'><div class='hdr'>"
              f"<span class='sym'>{E(base)}</span><span>{E(d['name'] or '')}</span>"
              f"<span class='sub'>{E(d['sector'] or 'Unknown sector')}{(' &middot; ' + E(d['etf'])) if d['etf'] else ''}</span>"
              f"<span class='big'>{num(d['last'])}</span>"
              f"<span class='{cls(d['chg'])}'><b>{pct(d['chg'], 2)}</b> {E(d['last_label'])}</span>"
              f"<span>MQS <b>{num(mq.get('mqs'), '.1f') if mq else 'n/a'}</b>"
              f"{(' &middot; rank ' + str(mq['rank'])) if mq and mq.get('rank') else ''}</span>{prio}<span>{tags}</span>"
              f"<span class='{'warn' if ew else ''}'>Earnings: <b>{E(d['next_earnings'] or 'n/a')}</b>"
              f"{'' if d['days_to_earnings'] is None else ' (' + str(d['days_to_earnings']) + ' sessions from ' + E(d['daily_asof']) + ')'}</span></div>"
              f"<div class='bar' style='margin-top:6px'>{wbtn('WATCH', '&#9733; Watch')}{wbtn('REVIEW', 'Review')}{wbtn('IGNORE', 'Ignore')}"
              f"<button type='button' class='sm' data-wl='NOTE' data-sym='{E(sym)}' data-note='{E(wl.get('note', ''))}'>Note</button>"
              f"<span class='sub'>{E(wl.get('note', ''))}</span></div></div>")
    # ---- chart
    rlinks = " ".join(f"<a href='/stock/{E(base)}?range={k}' style='{'font-weight:700' if k == rng else ''}'>{k.upper()}</a>"
                      for k in RANGES)
    legend = ("<div class='legend'><span><i style='background:#f59e0b'></i>SMA20</span><span><i style='background:#2563eb'></i>SMA50</span>"
              "<span><i style='background:#7c3aed'></i>SMA200</span><span><i style='background:#64748b'></i>52W high</span>"
              "<span>dashed = trade plan &middot; solid = open paper trade</span><span>&#9650; entry &#9660; exit</span>"
              "<span>&bull; logged signal</span><span style='color:#7c3aed'>&#9650;E earnings</span></div>")
    chart = (f"<h2>Chart <span class='sub'>{rlinks}</span></h2>{legend}<div class='chart'><div class='tip' id='ck-tip' aria-live='off'></div>"
             f"{d['svg']}<script type='application/json' id='ck-cdata'>{d['cdata']}</script></div>"
             f"<div class='sub'>Daily bars to {E(d['daily_asof'])} on today's share basis. Hover or tap for values.</div>")
    # ---- trade plan + buy
    if plan.get("valid"):
        stops = "".join(f"<tr><td>{E(o['label'])}</td><td>{o['stop']:.2f}</td><td>{pct(-o['risk_pct'])}</td><td>{o['shares']}</td></tr>"
                        for o in plan["stops"])
        opts = "".join(f"<option value='{o['stop']:.2f}'{' selected' if o['stop'] == plan['stop'] else ''}>{E(o['label'])} {o['stop']:.2f}</option>"
                       for o in plan["stops"])
        buy = ("<div class='sub'><b>Already in an open paper position.</b></div>" if d["open_trade"] else
               "<div class='sub'><b>A planned order already exists.</b> Manage it on Journal.</div>" if d.get("planned_order") else
               "<div class='banner'><b>Not sizeable under current settings.</b> Calculated quantity is zero; order creation is disabled rather than rounded up.</div>" if not plan.get("sizeable", plan.get("shares", 0) >= 1) else
               f"<div class='bar buy' data-buyrow='{E(sym)}' style='margin-top:8px'><b>Planned paper order (not a fill)</b>"
               f"<label class='sub'>Plan date <input type='date' name='planned_date' value='{E(d['today'])}'></label>"
               f"<label class='sub'>Entry <input type='number' name='entry_price' step='0.01' min='0.01' value='{plan['entry']:.2f}' style='width:90px'></label>"
               f"<label class='sub'>Shares <input type='number' name='shares' step='1' min='1' value='{plan['shares']}' style='width:70px'></label>"
               f"<label class='sub'>Stop <select name='stop'>{opts}</select></label>"
               f"<input type='hidden' name='order_type' value='{'BUY_STOP' if plan['entry_type'].startswith('Buy-stop') else 'MARKET_NEXT_OPEN'}'>"
               f"<input name='note' placeholder='Note (why?)' maxlength='300' aria-label='Note'>"
               f"<button type='button' data-buy='{E(sym)}'>Create planned order</button></div>")
        tp = (f"<div class='kv'><span>Entry</span><span><b>{plan['entry']:.2f}</b> ({E(plan['entry_type'])})</span>"
              f"<span>Default stop</span><span>{plan['stop']:.2f} ({E(plan['stop_label'])}, {pct(-plan['risk_pct'])})</span>"
              f"<span>Targets</span><span>1R {plan['targets'][0]:.2f} &middot; 2R {plan['targets'][1]:.2f} &middot; 3R {plan['targets'][2]:.2f}</span>"
              f"<span>Size</span><span>{plan['shares']} sh &middot; ${plan['capital']:,.0f} &middot; {'sizeable' if plan.get('sizeable',plan.get('shares',0)>=1) else 'NOT SIZEABLE under current settings'}</span>"
              f"<span>Actual planned risk</span><span>${plan.get('planned_risk_with_costs',plan['dollar_risk']):,.2f} ({plan.get('planned_risk_pct_account',0)*100:.2f}% of account)</span>"
              f"<span>Maximum risk budget</span><span>${plan.get('max_risk_budget',0):,.2f} ({plan.get('max_risk_pct',0)*100:.2f}% of account)</span>"
              f"<span>Reward/risk to 2xATR objective</span><span>{plan['rr']:.2f} &middot; objective {plan.get('atr_objective',0):.2f}</span></div>"
              f"<table style='margin-top:6px'><tr><th>Stop option</th><th>Price</th><th>Risk</th><th>Shares</th></tr>{stops}</table>{buy}")
    else:
        tp = "<div class='mut'>No valid trade plan (needs 260+ sessions of history and a stop below entry).</div>"
    plan_src = "live snapshot" if d["row_from_snapshot"] else f"prior close {E(d['daily_asof'])}"
    # ---- stats
    st = d["stats"]
    srows = "".join(f"<tr><td>{lab}</td><td class='{cls(a)}'>{pct(a)}</td><td class='{cls(b)}'>{pct(b)}</td><td class='{cls(None if a is None or b is None else a - b)}'>"
                    f"{pct(None if a is None or b is None else a - b)}</td></tr>" for lab, a, b in st["returns"])
    stats = (f"<table><tr><th>Period</th><th>{E(base)}</th><th>SPY</th><th>Excess</th></tr>{srows}</table>"
             f"<div class='kv' style='margin-top:6px'>"
             + "".join(f"<span>{E(k)}</span><span>{v}</span>" for k, v in st["facts"]) + "</div>")
    # ---- MQS
    comps = " &middot; ".join(f"{E(k)} pct {v} / {((mq or {}).get('contributions') or {}).get(k, 0):.2f} pts"
                             for k, v in (mq or {}).get("comps", {}).items()) or "n/a"
    hist = d["mqs_hist"]
    if hist:
        hrows = "".join(f"<tr><td>{E(h['day'])}</td><td>{h['mqs']:.1f}</td><td>{h['rank']}</td>"
                        f"<td>{E(h.get('score_version') or 'legacy/unversioned')}</td></tr>" for h in hist[:15])
        vals = [h["mqs"] for h in reversed(hist)]
        sp = ""
        if len(vals) > 1:
            lo_, hi_ = min(vals), max(vals)
            rg = (hi_ - lo_) or 1
            pts = " ".join(f"{i * 300 / (len(vals) - 1):.1f},{40 - (v - lo_) / rg * 36 - 2:.1f}" for i, v in enumerate(vals))
            sp = f"<svg viewBox='0 0 300 40' width='100%' height='40' aria-hidden='true'><polyline fill='none' stroke='#2563eb' stroke-width='2' points='{pts}'/></svg>"
        mqh = f"{sp}<table><tr><th>Day</th><th>MQS</th><th>Rank</th><th>Version</th></tr>{hrows}</table>"
    else:
        mqh = "<div class='mut'>History starts with v3.3 (one entry per trading day).</div>"
    base = (mq or {}).get("base")
    adj = (mq or {}).get("earnings_adjustment")
    mqs_html = (f"<div class='kv'><span>Normalized core</span><span>{num(base, '.2f')}</span>"
                f"<span>Earnings adjustment</span><span>{num(adj, '+.1f')}</span>"
                f"<span>Final MQS</span><span><b>{num((mq or {}).get('mqs'), '.1f')}</b></span>"
                f"<span>Score version</span><span>{E((mq or {}).get('score_version') or 'legacy/unversioned')}</span></div>"
                f"<div class='sub'>Each component: 100 × nominal weight × percentile ÷ nominal-weight sum. "
                f"The six nominal weights sum to 95%; division by 0.95 is the existing v3.3 normalization.</div>"
                f"<div class='sub'>Percentile / point contribution: {comps}</div>"
                f"<div class='sub'>{E((mq or {}).get('reason', ''))}</div>{mqh}")
    # ---- earnings
    er = "".join(f"<tr><td>{E(e['date'])}</td><td>{E(e['timing'])}</td><td>{num(e['actual'])}</td><td>{num(e['estimate'])}</td>"
                 f"<td class='{cls(e['surprise'])}'>{pct(e['surprise'])}</td><td class='{cls(e['react'])}'>{pct(e['react'])}</td>"
                 f"<td class='{cls(e['react_x'])}'>{pct(e['react_x'])}</td></tr>" for e in d["earnings"]) or \
        "<tr><td colspan=7 class='mut'>No earnings data.</td></tr>"
    earn = (f"<table><tr><th>Report</th><th>Timing</th><th>Actual</th><th>Est.</th><th>Surprise</th><th>Reaction</th><th>vs SPY</th></tr>{er}</table>"
            f"<div class='sub'>Reaction = first session after the report (close to close).</div>")
    # ---- signals
    sg = "".join(f"<tr><td>{E(s['day'])}</td><td>{''.join(f'<span class=\"tag t-{t}\">{t}</span>' for t in s['combo'].split('+'))}</td>"
                 f"<td>{E(s['source'])}</td>" + "".join(f"<td class='{cls(s[k])}'>{pct(s[k])}</td>" for k in ("x5", "x10", "x20")) + "</tr>"
                 for s in d["signals"][:40]) or "<tr><td colspan=6 class='mut'>No logged signals for this stock.</td></tr>"
    sig = f"<table><tr><th>Day</th><th>Tags</th><th>Source</th><th>+5d vs SPY</th><th>+10d</th><th>+20d</th></tr>{sg}</table>"
    # ---- trades
    tr = "".join(f"<tr><td>{t['id']}</td><td>{E(t['status'])}</td><td>{E(t['entry_date'])}</td><td>{t['entry_price']:.2f}</td>"
                 f"<td>{t['stop']:.2f}</td><td>{E(t['exit_date'] or '')}</td><td>{num(t['exit_price'])}</td>"
                 f"<td class='{cls(t['m']['pnl'])}'>{num(t['m']['pnl'], '+,.0f')}</td>"
                 f"<td>{num(t['m']['planned_r'], '+.2f', 'R')}</td><td class='{cls(t['m']['r'])}'>{num(t['m']['r'], '+.2f', 'R')}</td>"
                 f"<td>{'$' + num(t['m']['paid_costs'], ',.2f') + ' paid' if t['m']['paid_costs'] is not None else ''}"
                 f"{(' + $' + num(t['m']['estimated_costs'], ',.2f') + ' estimated') if t['m'].get('estimated_costs') else ''}</td>"
                 f"<td>{E(t['tags'] or '')}</td></tr>" for t in d["trades"]) or \
        "<tr><td colspan=12 class='mut'>No filled paper trades in this stock.</td></tr>"
    trades = (f"<table><tr><th>#</th><th>Status</th><th>Entry date</th><th>Entry</th><th>Stop</th><th>Exit date</th><th>Exit</th>"
              f"<th>Net P&amp;L</th><th>Plan R</th><th>Net R</th><th>Costs</th><th>Tags</th></tr>{tr}</table><div class='sub'>Manage planned orders and filled positions on <a href='/journal'>Journal</a>.</div>")
    # ---- alerts
    al = "".join(f"<tr><td>{E(a['day'])} {E(a['time_et'])}</td><td><span class='pr pr-{E(a['priority'])}'>{E(a['priority'])} review</span></td>"
                 f"<td>{E(a['type'])}</td><td style='white-space:normal'>{E(a['detail'])}</td></tr>" for a in d["alerts"]) or \
        "<tr><td colspan=4 class='mut'>No alerts for this stock.</td></tr>"
    alerts = f"<table><tr><th>When (ET)</th><th>Review priority</th><th>Event</th><th>Detail</th></tr>{al}</table>"
    box = lambda title, body: f"<div><h2>{title}</h2><div class='wrap' style='padding:8px'>{body}</div></div>"
    return (f"<style>{CHART_CSS}</style>"
            f"<div class='sub' style='margin-top:8px'><a href='/live'>&larr; Live</a></div>"
            f"{header}{chart}"
            f"<div class='grid2'>{box(f'Trade plan <span class=sub>({plan_src})</span>', tp)}{box('Performance & facts', stats)}</div>"
            f"<div class='grid2'>{box('Momentum Quality Score', mqs_html)}{box('Earnings', earn)}</div>"
            f"{box('Signals logged (forward return vs SPY)', sig)}"
            f"<div class='grid2'>{box('Paper trades', trades)}{box('Alerts (latest 40)', alerts)}</div>"
            f"<div class='banner' style='margin-top:12px'>Review aid, not a signal. Tag rules showed no edge vs SPY in 2012-2021 backtests.</div>"
            f"<script>{CHART_JS}</script>")


# ----------------------------- DATA HELPERS (pure) --------------------------
def chart_frame(px, n):
    """px: adjusted frame (open/high/low/close/raw_close/volume). Returns last n bars on current basis + SMAs."""
    k = float(px["raw_close"].iloc[-1] / px["close"].iloc[-1])
    c = px["close"]
    d = pd.DataFrame({"open": px["open"] * k, "high": px["high"] * k, "low": px["low"] * k, "close": c * k,
                      "volume": px["volume"],
                      "sma20": c.rolling(20).mean() * k, "sma50": c.rolling(50).mean() * k,
                      "sma200": c.rolling(200).mean() * k})
    hi52 = float(c.iloc[-252:].max() * k) if len(c) else None
    return d.iloc[-n:], hi52, k


def returns_vs_spy(px, spy):
    c = px["close"]
    sc = spy["close"].reindex(c.index).ffill()
    rows = []
    for lab, n in (("1 week", 5), ("1 month", 21), ("3 months", 63), ("6 months", 126), ("1 year", 252)):
        if len(c) > n:
            rows.append((lab, float(c.iloc[-1] / c.iloc[-1 - n] - 1), float(sc.iloc[-1] / sc.iloc[-1 - n] - 1)))
    return rows


def earnings_history(earn, px, spy, asof, limit=8):
    c = px["close"]
    sc = spy["close"].reindex(c.index).ffill()
    out = []
    past = earn[earn["report_date"] <= asof].tail(limit)
    for r in past.iloc[::-1].itertuples(index=False):
        a, e = pd.to_numeric(r.actual, errors="coerce"), pd.to_numeric(r.estimate, errors="coerce")
        sur = float((a - e) / abs(e)) if pd.notna(a) and pd.notna(e) and abs(e) >= 0.01 else None
        bam = str(r.bam)
        react = rx = None
        if bam[:5] in ("after", "befor"):
            pos = c.index.searchsorted(r.report_date, side="right" if bam.startswith("after") else "left")
            if 0 < pos < len(c):
                react = float(c.iloc[pos] / c.iloc[pos - 1] - 1)
                rx = react - float(sc.iloc[pos] / sc.iloc[pos - 1] - 1)
        out.append({"date": str(r.report_date.date()), "timing": "After close" if bam.startswith("after") else
                    "Before open" if bam.startswith("befor") else "?",
                    "actual": None if pd.isna(a) else float(a), "estimate": None if pd.isna(e) else float(e),
                    "surprise": sur, "react": react, "react_x": rx})
    return out


def signal_forward(sigs, px, spy):
    c = px["close"]
    sc = spy["close"]
    out = []
    for s in sigs:
        dt = pd.Timestamp(s["day"])
        rec = dict(s)
        for h in (5, 10, 20):
            rec[f"x{h}"] = None
        if dt in c.index and dt in sc.index:
            i, j = c.index.get_loc(dt), sc.index.get_loc(dt)
            for h in (5, 10, 20):
                if i + h < len(c) and j + h < len(sc) and c.index[i + h] == sc.index[j + h]:
                    rec[f"x{h}"] = float((c.iloc[i + h] / c.iloc[i] - 1) - (sc.iloc[j + h] / sc.iloc[j] - 1))
        out.append(rec)
    return out
