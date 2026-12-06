#!/usr/bin/env python3
"""
Swing Screener + Dashboard v1.0 (Leeway API)

PURPOSE: daily DISCRETIONARY screen. Not a trading system.
Backtests 2012-2021 on this universe found NO edge for: CMR, RSI(2) pullback (V2),
52-week-high breakout (B), earnings-gap continuation (A). Tags below are descriptive
labels only. The dashboard logs every tag and tracks its forward return vs SPY, so
you can see whether your discretionary picks add anything.

Run (in the folder that holds universe.csv and cache/ from cmr_screener.py):
  python swing_dashboard.py              # update data, build dashboard.html, open it
  python swing_dashboard.py --offline    # no API calls, use local data only
  python swing_dashboard.py --no-open    # for Task Scheduler
Options: --account 10000 --risk 1.0 --universe universe.csv --year 2026

Reads/writes the same local store as cmr_screener.py:
  cache/store/px/<SYM>.pkl (+ .to)   cache/store/earn2/<SYM>.json
Outputs: dashboard.html, reports/dashboard_YYYY-MM-DD.html, reports/screen_YYYY-MM-DD.csv,
         signals_log.csv (append-only forward-tracking log)
"""
from __future__ import annotations

import argparse, getpass, html, json, os, sys, threading, time, webbrowser
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import numpy as np
import pandas as pd
import requests
import shared_logic

VERSION = "v1.2-docker / Cockpit V3.3.4.1"
BASE = "https://api.leeway.tech/api/v1/public"
BENCH = "SPY.US"
FULL_START = "2010-06-01"
CACHE = Path(os.getenv("CMR_CACHE", "cache"))
STORE = CACHE / "store"
WORKERS = 8
OFFLINE = False
LOG = Path("signals_log.csv")
REPORTS = Path("reports")
EARN_REFRESH_DAYS = 3
TRACK_DAYS = (5, 10, 20)

TAG_INFO = {
    "BREAKOUT": "Fresh 52-week closing high (none in prior 20 days), above SMA50",
    "NEAR_HIGH": "Within 3% of 52-week closing high, above SMA50 and SMA200",
    "EARN_GAP": "Earnings reaction in last 3 sessions: gap >= +2%, beat SPY by >= 3%",
    "PULLBACK": "Above SMA200, RSI(2) < 10 (short-term oversold in uptrend)",
    "VOL_SURGE": "Volume >= 2x 20-day average and close up on the day",
}

# ----------------------------- HTTP / STORE ---------------------------------
_tls = threading.local()


class OfflineMiss(Exception):
    pass


def _get(path, **params):
    if OFFLINE:
        raise OfflineMiss(path)
    params["apitoken"] = os.environ["LEEWAY_TOKEN"]
    if not hasattr(_tls, "s"):
        _tls.s = requests.Session()
    last = None
    for attempt in range(6):
        try:
            r = _tls.s.get(f"{BASE}{path}", params=params, timeout=90)
        except requests.RequestException as e:
            last = e; time.sleep(min(2 ** attempt, 30)); continue
        if r.status_code == 429 or r.status_code >= 500:
            last = requests.HTTPError(f"HTTP {r.status_code}"); time.sleep(min(2 ** attempt, 30)); continue
        r.raise_for_status()
        return r.json()
    raise last


def _store(sub):
    d = STORE / sub
    d.mkdir(parents=True, exist_ok=True)
    return d


def pmap(fn, items, label):
    items, out = list(items), {}
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = {ex.submit(fn, i): i for i in items}
        for n, f in enumerate(as_completed(futs), 1):
            try:
                out[futs[f]] = f.result()
            except Exception as e:
                out[futs[f]] = e
            if n % 50 == 0 or n == len(items):
                print(f"  {label}: {n}/{len(items)}", file=sys.stderr)
    return out


def expected_last_session():
    """Latest US session whose end-of-day bar should exist (bar assumed published by 18:00 ET)."""
    t = pd.Timestamp.now(tz="America/New_York")
    d = t.normalize().tz_localize(None)
    if d.weekday() < 5 and t.hour >= 18:
        return d
    return d - pd.offsets.BDay(1)   # weekday before 18:00 ET, Sat or Sun -> previous business day


def update_prices(sym, end):
    """Use the stored copy unless it is older than the latest expected session.
    Re-checks at most every 30 min (holidays / late EOD data don't hammer the API)."""
    d = _store("px")
    f, m = d / f"{sym}.pkl", d / f"{sym}.to"
    if f.exists() and OFFLINE:
        return pd.read_pickle(f)
    if f.exists() and m.exists():
        cached = pd.read_pickle(f)
        want = min(pd.Timestamp(end).normalize(), expected_last_session())
        fresh = time.time() - m.stat().st_mtime < 1800
        if cached["date"].max() >= want or fresh:
            return cached
    if OFFLINE:
        raise OfflineMiss(sym)
    df = pd.DataFrame(_get(f"/historicalquotes/{sym}", **{"from": FULL_START, "to": str(end.date())}))
    if df.empty:
        raise ValueError(f"no data {sym}")
    df["date"] = pd.to_datetime(df["date"])
    df = df[["date", "open", "high", "low", "close", "adjusted_close", "volume"]]
    df = df.sort_values("date").drop_duplicates("date").reset_index(drop=True)
    df.to_pickle(f)
    m.write_text(str(end.date()))
    return df


def adjusted(df):
    df = df[(df["close"] > 0) & df["adjusted_close"].notna()].set_index("date")
    k = df["adjusted_close"] / df["close"]
    return pd.DataFrame({"open": df["open"] * k, "high": df["high"] * k, "low": df["low"] * k,
                         "close": df["adjusted_close"], "raw_close": df["close"],
                         "volume": df["volume"].astype(float)})


def update_earnings(syms):
    d = _store("earn2")
    stale = [s for s in syms if not (d / f"{s}.json").exists()
             or time.time() - (d / f"{s}.json").stat().st_mtime > EARN_REFRESH_DAYS * 86400]
    if not stale or OFFLINE:
        return
    a = str((pd.Timestamp.today() - pd.Timedelta(days=400)).date())
    b = str((pd.Timestamp.today() + pd.Timedelta(days=120)).date())

    def job(chunk):
        j = _get("/events/earnings", **{"from": a, "to": b, "symbols": ",".join(chunk)})
        return (j.get("earnings", []) if isinstance(j, dict) else []) or []

    chunks = [tuple(stale[i:i + 10]) for i in range(0, len(stale), 10)]
    for chunk, rows in pmap(job, chunks, "earnings").items():
        if isinstance(rows, Exception):
            continue
        new = {s: {} for s in chunk}
        for r in rows:
            if r.get("code") in new and r.get("report_date"):
                new[r["code"]][r["report_date"]] = {k: r.get(k) for k in
                                                   ("report_date", "before_after_market", "actual", "estimate")}
        for s, v in new.items():
            f = d / f"{s}.json"
            old = {x["report_date"]: x for x in json.loads(f.read_text())} if f.exists() else {}
            old.update(v)  # keep long history from cmr_screener, refresh recent window
            f.write_text(json.dumps(sorted(old.values(), key=lambda x: x["report_date"])))


def load_earnings(sym):
    f = _store("earn2") / f"{sym}.json"
    rows = json.loads(f.read_text()) if f.exists() else []
    df = pd.DataFrame(rows, columns=["report_date", "before_after_market", "actual", "estimate"])
    df["report_date"] = pd.to_datetime(df["report_date"], errors="coerce")
    for c in ("actual", "estimate"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df["bam"] = df["before_after_market"].fillna("").astype(str).str.lower()
    return df.dropna(subset=["report_date"]).sort_values("report_date")


# ----------------------------- INDICATORS -----------------------------------
def regime(spy, qqq, breadth):
    """Daily-page entry point for the same five-check calculation used by /live."""
    return shared_logic.market_regime(spy, qqq, breadth)


def rsi(c, n):
    d = c.diff()
    up = d.clip(lower=0).ewm(alpha=1 / n, adjust=False).mean()
    dn = (-d.clip(upper=0)).ewm(alpha=1 / n, adjust=False).mean()
    return 100 - 100 / (1 + up / dn.replace(0, np.nan))


def analyse(sym, name, px, spy, earn, asof):
    df = px[px.index <= asof]
    if len(df) < 260 or df.index[-1] != asof:
        return None
    c, h, l, v = df["close"], df["high"], df["low"], df["volume"]
    sc = spy["close"].reindex(df.index).ffill()
    last = df.iloc[-1]
    ret = lambda n: c.iloc[-1] / c.iloc[-1 - n] - 1
    sret = lambda n: sc.iloc[-1] / sc.iloc[-1 - n] - 1
    sma20, sma50, sma200 = (c.rolling(n).mean().iloc[-1] for n in (20, 50, 200))
    hi252 = c.iloc[-252:].max()
    prior_hi = c.iloc[-252:-1].max()
    prior_hi = c.shift(1).rolling(251).max()
    newhigh = c > prior_hi
    fresh_bo = bool(newhigh.iloc[-1] and newhigh.iloc[-21:-1].sum() == 0)
    tr = pd.concat([h - l, (h - c.shift()).abs(), (l - c.shift()).abs()], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1 / 14, adjust=False).mean().iloc[-1]
    rvol = v.iloc[-1] / v.iloc[-21:-1].mean() if v.iloc[-21:-1].mean() > 0 else np.nan
    r2 = rsi(c, 2).iloc[-1]
    stop = l.iloc[-11:-1].min()  # prior 10-session low
    # earnings
    past = earn[earn["report_date"] <= asof]
    fut = earn[earn["report_date"] > asof]
    next_e = fut["report_date"].iloc[0] if len(fut) else pd.NaT
    days_to_e = int(np.busday_count(asof.date(), next_e.date())) if pd.notna(next_e) else None
    surprise = {"value": None, "status": "NO_PAST_REPORT", "actual": None, "estimate": None}
    earn_gap = False
    if len(past):
        r = past.iloc[-1]
        surprise = shared_logic.earnings_surprise(r.get("actual"), r.get("estimate"))
        pos = df.index.searchsorted(r["report_date"], side="right" if r["bam"].startswith("after") else "left")
        if r["bam"][:5] in ("after", "befor") and 0 < pos < len(df) and len(df) - 1 - pos <= 2:
            o, cp, cc = df["open"].iloc[pos], c.iloc[pos - 1], c.iloc[pos]
            sp = sc.iloc[pos] / sc.iloc[pos - 1] - 1
            earn_gap = o / cp - 1 >= 0.02 and (cc / cp - 1 - sp) >= 0.03
    tags = []
    if fresh_bo and c.iloc[-1] > sma50:
        tags.append("BREAKOUT")
    elif c.iloc[-1] >= 0.97 * hi252 and c.iloc[-1] > sma50 > 0 and c.iloc[-1] > sma200:
        tags.append("NEAR_HIGH")
    if earn_gap:
        tags.append("EARN_GAP")
    if c.iloc[-1] > sma200 and r2 < 10:
        tags.append("PULLBACK")
    if rvol >= 2 and c.iloc[-1] > c.iloc[-2]:
        tags.append("VOL_SURGE")
    k = last["raw_close"] / last["close"]  # adjusted -> raw price
    return {
        "symbol": sym, "name": name, "close": round(float(last["raw_close"]), 2),
        "chg_1d": ret(1), "ret_5d": ret(5), "ret_21d": ret(21), "ret_63d": ret(63),
        "rs_63d": ret(63) - sret(63),
        "from_52w_high": c.iloc[-1] / hi252 - 1,
        "above_50": bool(c.iloc[-1] > sma50), "above_200": bool(c.iloc[-1] > sma200),
        "rsi2": float(r2), "rsi14": float(rsi(c, 14).iloc[-1]),
        "atr_pct": atr / c.iloc[-1], "rvol": float(rvol),
        "stop_10d_low": round(float(stop * k), 2),
        "low10_raw": float(stop * k), "sma20_raw": float(sma20 * k),
        "atr_raw": float(atr * k), "hi_raw": float(prior_hi * k),
        "risk_pct": (c.iloc[-1] - stop) / c.iloc[-1],
        "next_earnings": None if pd.isna(next_e) else str(next_e.date()),
        "days_to_earnings": days_to_e,
        "last_surprise": surprise["value"], "last_surprise_status": surprise["status"],
        "last_actual": surprise["actual"], "last_estimate": surprise["estimate"],
        "tags": tags,
        "spark": [round(float(x), 2) for x in c.iloc[-60:].tolist()],
    }


# ----------------------------- FORWARD TRACKING -----------------------------
def update_log(rows, asof, px, spy):
    new = pd.DataFrame([{"date": str(asof.date()), "symbol": r["symbol"], "tag": t,
                         "close_adj": float(px[r["symbol"]]["close"].loc[asof]),
                         "spy_adj": float(spy["close"].loc[asof])}
                        for r in rows for t in r["tags"]])
    cols = ["date", "symbol", "tag", "close_adj", "spy_adj"]
    log = pd.read_csv(LOG) if LOG.exists() else pd.DataFrame(columns=cols)
    log = log[log["date"] != str(asof.date())]  # rerun same day: replace, don't duplicate
    parts = [x for x in (log, new) if len(x)]
    log = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=cols)
    log = log[["date", "symbol", "tag", "close_adj", "spy_adj"]]
    log.to_csv(LOG, index=False)
    sidx = spy.index
    out = []
    for r in log.itertuples(index=False):
        d = pd.Timestamp(r.date)
        if r.symbol not in px or d not in sidx:
            continue
        i0 = sidx.get_loc(d)
        sp = px[r.symbol]["close"]
        if d not in sp.index:
            continue
        # entry prices re-read from the CURRENT adjusted series (robust to later split/dividend restatement)
        p0, b0 = sp.loc[d], spy["close"].iloc[i0]
        rec = {"tag": r.tag}
        for n in TRACK_DAYS:
            if i0 + n < len(sidx) and sidx[i0 + n] <= asof and sidx[i0 + n] in sp.index:
                rec[f"ex{n}"] = (sp.loc[sidx[i0 + n]] / p0 - 1) - (spy["close"].iloc[i0 + n] / b0 - 1)
        out.append(rec)
    t = pd.DataFrame(out)
    summary = []
    for tag in TAG_INFO:
        sub = t[t["tag"] == tag] if len(t) else t
        row = {"tag": tag, "logged": int(len(sub))}
        for n in TRACK_DAYS:
            col = sub[f"ex{n}"].dropna() if f"ex{n}" in sub else pd.Series(dtype=float)
            row[f"n{n}"] = int(len(col))
            row[f"ex{n}"] = col.mean() if len(col) else np.nan
            row[f"hit{n}"] = (col > 0).mean() if len(col) else np.nan
        summary.append(row)
    return summary


# ----------------------------- HTML -----------------------------------------
def _pct(x, d=1):
    return "" if x is None or (isinstance(x, float) and not np.isfinite(x)) else f"{x * 100:+.{d}f}%"


def _spark(vals, w=110, h=28):
    if not vals or len(vals) < 2:
        return ""
    lo, hi = min(vals), max(vals)
    rng = (hi - lo) or 1
    pts = " ".join(f"{i * w / (len(vals) - 1):.1f},{h - (v - lo) / rng * h:.1f}" for i, v in enumerate(vals))
    col = "#16a34a" if vals[-1] >= vals[0] else "#dc2626"
    return f'<svg width="{w}" height="{h}" viewBox="0 0 {w} {h}"><polyline fill="none" stroke="{col}" stroke-width="1.5" points="{pts}"/></svg>'


def apply_trade_plans(rows, settings):
    for row in rows:
        row["plan"] = shared_logic.trade_plan(row, settings)
    return rows


def build_html(asof, regime, rows, summary, settings):
    e = html.escape
    account = float(settings["account"])
    risk = float(settings["risk"])
    tagged = [r for r in rows if r["tags"]]
    up_e = sorted([r for r in rows if r["days_to_earnings"] is not None and r["days_to_earnings"] <= 10],
                  key=lambda r: r["days_to_earnings"])

    def tr(r):
        plan = r.get("plan") or shared_logic.trade_plan(r, settings)
        sh = int(plan.get("shares") or 0)
        warn = r["days_to_earnings"] is not None and r["days_to_earnings"] <= 5
        tags = "".join(f'<span class="tag t-{t}">{t}</span>' for t in r["tags"])
        cls = lambda x: "pos" if x and x > 0 else "neg" if x and x < 0 else ""
        return (f'<tr data-tags="{" ".join(r["tags"])}">'
                f'<td><b>{e(r["symbol"].replace(".US", ""))}</b><div class="sub">{e((r["name"] or "")[:28])}</div></td>'
                f'<td>{tags}</td><td>{_spark(r["spark"])}</td>'
                f'<td data-v="{r["close"]}">{r["close"]:.2f}</td>'
                f'<td class="{cls(r["chg_1d"])}" data-v="{r["chg_1d"]}">{_pct(r["chg_1d"])}</td>'
                f'<td class="{cls(r["ret_21d"])}" data-v="{r["ret_21d"]}">{_pct(r["ret_21d"])}</td>'
                f'<td class="{cls(r["rs_63d"])}" data-v="{r["rs_63d"]}">{_pct(r["rs_63d"])}</td>'
                f'<td data-v="{r["from_52w_high"]}">{_pct(r["from_52w_high"])}</td>'
                f'<td data-v="{r["rsi2"]}">{r["rsi2"]:.0f}</td>'
                f'<td data-v="{r["rvol"]}">{r["rvol"]:.1f}x</td>'
                f'<td data-v="{r["atr_pct"]}">{r["atr_pct"] * 100:.1f}%</td>'
                f'<td data-v="{plan.get("stop", "")}">{"-" if not plan.get("valid") else format(plan["stop"], ".2f")}<div class="sub">{"" if not plan.get("valid") else _pct(-plan["risk_pct"])}</div></td>'
                f'<td data-v="{sh}">{sh}</td>'
                f'<td data-v="{r["days_to_earnings"] if r["days_to_earnings"] is not None else 999}" class="{"warn" if warn else ""}">'
                f'{e(r["next_earnings"] or "")}<div class="sub">{"" if r["days_to_earnings"] is None else e(shared_logic.session_count(r["days_to_earnings"]))}</div></td></tr>')

    head = ("<tr><th>Symbol</th><th>Tags</th><th>60d</th><th>Close</th><th>1D</th><th>21D</th>"
            "<th>RS 63D vs SPY</th><th>From 52W high</th><th>RSI2</th><th>RVol</th><th>ATR</th>"
            "<th>Stop (10d low)</th><th>Shares*</th><th>Next earnings</th></tr>")
    reg_label = regime["label"]
    reg_ok = reg_label in ("STRONG RISK-ON", "RISK-ON")
    reg_class = "pos" if reg_ok else "neg" if reg_label in ("DEFENSIVE", "RISK-OFF") else ""
    checks_html = "".join(f"<div>{'&#10003;' if ok else '&#10007;'} {e(name)}</div>"
                          for name, ok in regime["checks"])
    cards = [
        ("Market regime", reg_label, reg_class,
         f"{regime['score']}/5 checks<div style='margin-top:4px'>{checks_html}</div>"),
        ("SPY 1D / 21D", f"{_pct(regime['spy_1d'])} / {_pct(regime['spy_21d'])}", "", ""),
        ("Breadth", f"{regime['pct_above_50']:.0f}% > SMA50", "", f"{regime['pct_above_200']:.0f}% > SMA200"),
        ("Tagged today", str(len(tagged)), "", f"of {len(rows)} stocks"),
    ]
    cards_html = "".join(f'<div class="card"><div class="lbl">{a}</div><div class="big {c}">{b}</div>'
                         f'<div class="sub">{d}</div></div>' for a, b, c, d in cards)
    srows = "".join(
        f"<tr><td><span class='tag t-{s['tag']}'>{s['tag']}</span></td><td>{s['logged']}</td>"
        + "".join(f"<td>{_pct(s[f'ex{n}'], 2)}<div class='sub'>n={s[f'n{n}']}"
                  f"{'' if not np.isfinite(s[f'hit{n}']) else f', beat SPY {s[f'hit{n}'] * 100:.0f}%'}</div></td>"
                  for n in TRACK_DAYS) + "</tr>" for s in summary)
    def surprise_cell(row):
        value = row.get("last_surprise")
        status = row.get("last_surprise_status") or "UNKNOWN"
        if value is None or not np.isfinite(value):
            return f"n/a<div class='sub'>{e(status.lower().replace('_', ' '))}</div>"
        evidence = ""
        if status == "EXPLICIT_ZERO_ACTUAL":
            evidence = (f"<div class='sub'>actual 0; estimate {row.get('last_estimate'):g}; explicit cache values</div>")
        return _pct(value) + evidence

    erows = "".join(f"<tr><td><b>{e(r['symbol'].replace('.US', ''))}</b></td><td>{e(r['next_earnings'])}</td>"
                    f"<td>{e(shared_logic.session_count(r['days_to_earnings']))}</td><td>{surprise_cell(r)}</td></tr>" for r in up_e) \
        or "<tr><td colspan=4>None in the next 10 sessions</td></tr>"
    legend = "".join(f"<li><span class='tag t-{k}'>{k}</span> {e(v)}</li>" for k, v in TAG_INFO.items())
    filt = "".join(f'<button type="button" data-f="{k}">{k}</button>' for k in TAG_INFO)
    return f"""<!doctype html><html><head><meta charset="utf-8"><title>Swing Screener {asof.date()}</title>
<meta name="viewport" content="width=device-width,initial-scale=1">
<style>
:root{{--bg:#f7f8fa;--fg:#111827;--mut:#6b7280;--card:#fff;--bd:#e5e7eb;--hd:#1f3a5f}}
@media (prefers-color-scheme:dark){{:root{{--bg:#0f172a;--fg:#e5e7eb;--mut:#94a3b8;--card:#111c33;--bd:#24324d;--hd:#93c5fd}}}}
body{{font-family:Segoe UI,Arial,sans-serif;background:var(--bg);color:var(--fg);margin:0;padding:18px}}
h1{{color:var(--hd);font-size:22px;margin:0 0 4px}} h2{{color:var(--hd);font-size:16px;margin:22px 0 8px}}
.banner{{background:#fef3c7;color:#78350f;border:1px solid #f59e0b;padding:8px 12px;border-radius:6px;font-size:13px}}
.cards{{display:grid;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));gap:10px;margin-top:12px}}
.card{{background:var(--card);border:1px solid var(--bd);border-radius:8px;padding:10px 12px}}
.lbl{{font-size:12px;color:var(--mut)}} .big{{font-size:20px;font-weight:600}} .sub{{font-size:11px;color:var(--mut)}}
.pos{{color:#16a34a}} .neg{{color:#dc2626}} .warn{{background:#fee2e2;color:#991b1b}}
.wrap{{overflow-x:auto;background:var(--card);border:1px solid var(--bd);border-radius:8px}}
table{{border-collapse:collapse;width:100%;font-size:13px}}
th{{position:sticky;top:0;background:var(--card);text-align:left;padding:7px;border-bottom:2px solid var(--bd);cursor:pointer;white-space:nowrap}}
td{{padding:6px 7px;border-bottom:1px solid var(--bd);white-space:nowrap;vertical-align:middle}}
.tag{{display:inline-block;font-size:10px;font-weight:600;padding:2px 6px;border-radius:10px;margin:1px;color:#fff}}
.t-BREAKOUT{{background:#2563eb}} .t-NEAR_HIGH{{background:#0891b2}} .t-EARN_GAP{{background:#7c3aed}}
.t-PULLBACK{{background:#d97706}} .t-VOL_SURGE{{background:#db2777}}
.bar{{display:flex;flex-wrap:wrap;gap:6px;margin:8px 0}}
.bar button,.bar input{{padding:5px 10px;border:1px solid var(--bd);background:var(--card);color:var(--fg);border-radius:6px;font-size:12px}}
.bar button.on{{background:var(--hd);color:var(--bg)}} button:focus,input:focus{{outline:2px solid #2563eb}}
.grid2{{display:grid;grid-template-columns:repeat(auto-fit,minmax(300px,1fr));gap:12px}}
ul{{padding-left:18px;font-size:12px}}
</style></head><body><div id="sd-root">
<h1>Swing Screener &mdash; {asof.date()} (US close)</h1>
<div class="sub">Universe: {len(rows)} liquid US stocks &middot; generated {pd.Timestamp.now():%Y-%m-%d %H:%M} &middot; {VERSION}</div>
<div class="banner" style="margin-top:8px"><b>Screen, not signals.</b> Backtests 2012&ndash;2021 found no edge vs SPY for breakout, earnings-gap and RSI(2) pullback rules on this universe. Use for idea generation; the forward-tracking table shows how each tag performs from now on.{"" if reg_ok else f" <b>Market regime is {e(reg_label)}.</b>"}</div>
<div class="cards">{cards_html}</div>
<h2>Screen</h2>
<div class="bar"><button type="button" data-f="ALL" class="on">ALL</button><button type="button" data-f="TAGGED">TAGGED</button>{filt}
<input id="sd-q" type="search" placeholder="Search symbol" aria-label="Search symbol"><span class="sub" id="sd-n" aria-live="polite"></span></div>
<div class="wrap"><table id="sd-t"><thead>{head}</thead><tbody>{"".join(tr(r) for r in rows)}</tbody></table></div>
<div class="sub">*Shares use the same Cockpit plan as /live: account ${account:,.0f}, risk {risk}%/trade, default stop {e(str(settings['stop']))}, max position {float(settings['max_pos']):g}%, and modeled round-trip commissions ({float(settings['commission_per_share']):g}/share, minimum ${float(settings['min_commission']):g} each side). Red earnings cell = report within 5 sessions. Click a header to sort.</div>
<div class="grid2">
<div><h2>Forward tracking (tag &rarr; excess return vs SPY)</h2><div class="wrap"><table>
<tr><th>Tag</th><th>Logged</th>{"".join(f"<th>+{n}d</th>" for n in TRACK_DAYS)}</tr>{srows}</table></div>
<div class="sub">Starts empty and fills as days pass. Needs ~100+ per tag before reading anything into it.</div></div>
<div><h2>Earnings next 10 sessions</h2><div class="wrap"><table><tr><th>Symbol</th><th>Date</th><th>In</th><th>Last surprise</th></tr>{erows}</table></div>
<h2>Tag definitions</h2><ul>{legend}</ul></div></div>
</div>
<script>
(function(){{
 var root=document.getElementById('sd-root'), t=root.querySelector('#sd-t'), tb=t.tBodies[0];
 var q=root.querySelector('#sd-q'), n=root.querySelector('#sd-n'), f='ALL';
 function apply(){{var s=q.value.trim().toUpperCase(),c=0;
  Array.prototype.forEach.call(tb.rows,function(r){{var tg=r.getAttribute('data-tags');
   var ok=(f==='ALL'||(f==='TAGGED'?tg.length>0:(' '+tg+' ').indexOf(' '+f+' ')>=0))&&(!s||r.cells[0].textContent.toUpperCase().indexOf(s)>=0);
   r.style.display=ok?'':'none'; if(ok)c++;}}); n.textContent=c+' shown';}}
 root.querySelectorAll('.bar button').forEach(function(b){{b.addEventListener('click',function(){{
  root.querySelectorAll('.bar button').forEach(function(x){{x.classList.remove('on')}}); b.classList.add('on'); f=b.getAttribute('data-f'); apply();}});}});
 q.addEventListener('input',apply);
 Array.prototype.forEach.call(t.tHead.rows[0].cells,function(th,i){{var asc=false;th.addEventListener('click',function(){{
  asc=!asc; var rows=Array.prototype.slice.call(tb.rows);
  rows.sort(function(a,b){{var x=a.cells[i].getAttribute('data-v'),y=b.cells[i].getAttribute('data-v');
   if(x!==null&&y!==null){{x=parseFloat(x);y=parseFloat(y);if(isNaN(x))x=-1e9;if(isNaN(y))y=-1e9;return asc?x-y:y-x;}}
   x=a.cells[i].textContent;y=b.cells[i].textContent;return asc?x.localeCompare(y):y.localeCompare(x);}});
  rows.forEach(function(r){{tb.appendChild(r)}});}});}});
 apply();
}})();
</script></body></html>"""


# ----------------------------- MAIN -----------------------------------------
def main():
    global OFFLINE
    ap = argparse.ArgumentParser()
    ap.add_argument("--universe", default="universe.csv")
    ap.add_argument("--year", type=int, default=pd.Timestamp.today().year)
    ap.add_argument("--account", type=float, default=10_000)
    ap.add_argument("--risk", type=float, default=1.0, help="%% of account risked per trade")
    ap.add_argument("--max-pos", type=float, default=25.0, help="maximum position %% of account")
    ap.add_argument("--stop", choices=("structural", "atr", "sma20"), default="structural")
    ap.add_argument("--commission-per-share", type=float, default=0.005)
    ap.add_argument("--min-commission", type=float, default=1.0)
    ap.add_argument("--offline", action="store_true")
    ap.add_argument("--no-open", action="store_true")
    a = ap.parse_args()
    OFFLINE = a.offline
    if not OFFLINE and not os.getenv("LEEWAY_TOKEN"):
        if not sys.stdin.isatty():
            sys.exit("[STOP] LEEWAY_TOKEN is not set (put it in .env).")
        os.environ["LEEWAY_TOKEN"] = getpass.getpass("LEEWAY_TOKEN (hidden): ").strip()
    t0 = time.time()
    if not Path(a.universe).exists():
        sys.exit(f"[STOP] {a.universe} not found. Build it with cmr_screener.py (option 2).")
    u = pd.read_csv(a.universe)
    yr = a.year if a.year in set(u["year"]) else int(u["year"].max())
    u = u[u["year"] == yr]
    names = dict(zip(u["symbol"], u.get("name", pd.Series([""] * len(u)))))
    syms = list(u["symbol"])
    end = pd.Timestamp.today().normalize()
    print(f"Universe {yr}: {len(syms)} symbols", file=sys.stderr)
    spy = adjusted(update_prices(BENCH, end))
    try:
        qqq = adjusted(update_prices("QQQ.US", end))
    except Exception as ex:
        print(f"[warn] QQQ.US regime input unavailable: {ex}", file=sys.stderr)
        qqq = None
    res = pmap(lambda s: adjusted(update_prices(s, end)), syms, "prices")
    px = {s: r for s, r in res.items() if not isinstance(r, Exception)}
    failed = [s for s in syms if s not in px]
    update_earnings(list(px))
    asof = spy.index[-1]
    rows = []
    for s in px:
        try:
            r = analyse(s, names.get(s), px[s], spy, load_earnings(s), asof)
            if r:
                rows.append(r)
        except Exception as ex:
            print(f"[warn] {s}: {ex}", file=sys.stderr)
    if not rows:
        sys.exit("[STOP] no stocks have data for the latest SPY date. Check the price download.")
    settings = {"account": a.account, "risk": a.risk, "max_pos": a.max_pos, "stop": a.stop,
                "commission_per_share": a.commission_per_share, "min_commission": a.min_commission}
    apply_trade_plans(rows, settings)
    rows.sort(key=lambda r: (-len(r["tags"]), -r["rs_63d"]))
    sc = spy["close"]
    breadth = shared_logic.market_breadth(rows, "above_50", "above_200")
    regime_result = regime(spy, qqq, breadth)
    regime_result.update({"spy_close": float(spy["raw_close"].iloc[-1]),
                          "spy_sma200": float(sc.rolling(200).mean().iloc[-1] * spy["raw_close"].iloc[-1] / sc.iloc[-1]),
                          "spy_1d": sc.iloc[-1] / sc.iloc[-2] - 1,
                          "spy_21d": sc.iloc[-1] / sc.iloc[-22] - 1,
                          "pct_above_50": breadth["above50"], "pct_above_200": breadth["above200"]})
    summary = update_log(rows, asof, px, spy)
    REPORTS.mkdir(exist_ok=True)
    page = build_html(asof, regime_result, rows, summary, settings)
    Path("dashboard.html").write_text(page, encoding="utf-8")
    (REPORTS / f"dashboard_{asof.date()}.html").write_text(page, encoding="utf-8")
    pd.DataFrame([{k: (" ".join(v) if k == "tags" else v) for k, v in r.items() if k != "spark"} for r in rows]) \
        .to_csv(REPORTS / f"screen_{asof.date()}.csv", index=False)
    print(json.dumps({"as_of": str(asof.date()), "stocks": len(rows), "tagged": sum(bool(r["tags"]) for r in rows),
                      "regime": regime_result["label"], "regime_score": regime_result["score"],
                      "no_data_today": len(syms) - len(rows), "download_failed": failed[:10],
                      "seconds": round(time.time() - t0)}, indent=2))
    if not a.no_open:
        webbrowser.open(Path("dashboard.html").resolve().as_uri())


if __name__ == "__main__":
    main()
