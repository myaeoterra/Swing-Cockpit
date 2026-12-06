#!/usr/bin/env python3
"""
Mean-reversion research tool v2.7 (Leeway API)

PRE-REGISTERED 2026-10-29 (v2.7): the 2012-2021 V2 in-sample run on the v2.6 universe
(PF 1.06, t -0.12) failed, but the universe contained foreign listings mislabeled NYSE
(HSBA, SBER, BOUBYAN, NVTK...). ONE rerun is allowed after the calendar-test fix.
Its result is FINAL. No further variants, thresholds or universe changes.

Run with NO arguments for the interactive menu:
    python cmr_screener.py

Or use modes directly:
    probe2 | universe | validate | fetch | backtest | grid | screen | dumpmw | credits

PLAN v2 (pre-registered 2026-10-29 - do not change after seeing results)
  Universe : each year Y, top 100 US-listed common stocks by 20-day avg dollar volume
             (last 20 sessions of Y-1), median raw price >= $10, incl. later-delisted.
  Strategy : V2 only (RSI(2)<10, close>SMA200, SPY>SMA200, buy close, exit close>SMA5,
             10-day time exit, no stop, earnings blackout).
  In-sample 2012-2021 PASS        : trades>=100 AND PF>=1.3 AND R_tstat>=2
  Out-of-sample 2022-today (ONCE) : PF>1.1 AND R_tstat>0

v2.7 changes (data-quality fixes found in the first universe.csv)
  * Dollar volume = adjusted_close x volume. Snapshot volume is split-adjusted but
    close is raw, so close x volume inflated stocks that split later (AAPL 2013 = $323B/day).
  * Excludes warrants/units/rights/test tickers, non-US-exchange listings, OTC, and
    duplicate share classes / duplicate data rows.
  * 'validate' mode, out-of-sample one-time lock, interactive menu.

Env: LEEWAY_TOKEN (menu asks if missing), CMR_CACHE (default ./cache)
"""
from __future__ import annotations

import argparse, getpass, json, os, re, sys, threading, time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, asdict
from pathlib import Path

import numpy as np
import pandas as pd
import requests

VERSION = "2.5"

# ============================== CONFIG ======================================
WATCHLIST = ["AAPL.US", "MSFT.US", "NVDA.US", "AMZN.US", "GOOGL.US",
             "META.US", "AVGO.US", "MRVL.US", "MRNA.US", "AMD.US"]
BENCH = "SPY.US"

@dataclass
class Params:
    rsi_max: float = 10.0
    use_volume_filter: bool = True
    vol_mult: float = 1.5
    earn_blackout_bdays: int = 5
    min_rr: float | None = 1.0
    entry_mode: str = "trigger"         # trigger | close
    stop_mode: str = "bar"              # bar | atr | none
    atr_mult: float = 2.5
    exit_sma: int = 10
    tick: float = 0.01
    max_hold: int = 10
    risk_pct: float = 0.01
    max_pos_pct: float = 0.20
    max_pos: int = 5
    commission_ps: float = 0.005
    slippage_bps: float = 5.0
    start_equity: float = 10_000.0

VARIANTS = {
    "V0": Params(),
    "V1": Params(use_volume_filter=False),
    "V2": Params(use_volume_filter=False, entry_mode="close", stop_mode="none", exit_sma=5, min_rr=None),
    "V3": Params(use_volume_filter=True, entry_mode="close", stop_mode="none", exit_sma=5, min_rr=None),
    "V4": Params(use_volume_filter=False, entry_mode="trigger", stop_mode="atr", exit_sma=5, min_rr=None),
    "V5": Params(use_volume_filter=False, entry_mode="close", stop_mode="atr", exit_sma=10, min_rr=None),
}
PASS = {"trades": 50, "profit_factor": 1.3, "avg_R": 0.15}           # old CMR grid rule
PLAN_IS = {"trades": 100, "profit_factor": 1.3, "R_tstat": 2.0}
PLAN_OOS = {"profit_factor": 1.1, "R_tstat": 0.0}
IS_START, IS_END, OOS_START = "2012-01-01", "2021-12-31", "2022-01-01"

UNIV_N = 100
UNIV_MIN_PX = 10.0
UNIV_LOOKBACK = 20
MIN_SNAPSHOT_SYMBOLS = 500             # fewer = holiday stub / incomplete day
DV_SANITY_MAX = 60e9                   # >$60B/day average is implausible for one stock
US_EXCHANGES = {"NYSE", "NASDAQ", "NYSE ARCA", "NYSE MKT", "NYSE AMERICAN", "AMEX", "BATS", "CBOE"}
JUNK_RE = re.compile(r"(?:-WS|-WT|-W$|-U$|-UN$|-RT|-R$|-CL$|-P[A-Z]?$|^Z[A-Z]ZZT$)")

BASE = "https://api.leeway.tech/api/v1/public"
CACHE = Path(os.getenv("CMR_CACHE", "cache"))
STORE = CACHE / "store"
FULL_START = "2010-06-01"
EARN_END_PAD_DAYS = 120
WORKERS = 8
OFFLINE = False
OOS_LOCK = Path("oos_lock.json")

class OfflineMiss(Exception):
    pass

def _store(sub):
    d = STORE / sub; d.mkdir(parents=True, exist_ok=True); return d

def _today():
    return pd.Timestamp.today().normalize()

def pmap(fn, items, label, workers=None):
    items = list(items); out = {}
    if not items:
        return out
    t0 = time.time(); done = 0
    with ThreadPoolExecutor(max_workers=max(1, workers or WORKERS)) as ex:
        futs = {ex.submit(fn, it): it for it in items}
        for f in as_completed(futs):
            it = futs[f]
            try:
                out[it] = f.result()
            except Exception as e:
                out[it] = e
            done += 1
            if done % 25 == 0 or done == len(items):
                print(f"  {label}: {done}/{len(items)} ({time.time()-t0:.0f}s)", file=sys.stderr)
    return out

# ============================== HTTP ========================================
_tls = threading.local()

def _session():
    if not hasattr(_tls, "s"):
        _tls.s = requests.Session()
    return _tls.s

def _get(path: str, **params):
    if OFFLINE:
        raise OfflineMiss(f"offline: {path}")
    tok = os.getenv("LEEWAY_TOKEN")
    if not tok:
        sys.exit("Set LEEWAY_TOKEN env var.")
    params["apitoken"] = tok
    last = None
    for attempt in range(6):
        try:
            r = _session().get(f"{BASE}{path}", params=params, timeout=90)
        except requests.RequestException as e:
            last = e; time.sleep(min(2 ** attempt, 30)); continue
        if r.status_code == 429 or r.status_code >= 500:
            last = requests.HTTPError(f"HTTP {r.status_code}", response=r)
            time.sleep(min(2 ** attempt, 30)); continue
        r.raise_for_status()
        return r.json()
    raise last

def _status(e):
    return getattr(getattr(e, "response", None), "status_code", None)

# ============================== PRICES / EARNINGS ===========================
def fetch_prices(sym, end=None, refresh=False):
    d = _store("px"); f = d / f"{sym}.pkl"; m = d / f"{sym}.to"
    end = pd.Timestamp(end or _today()).normalize()
    if f.exists() and m.exists() and not refresh:
        if pd.Timestamp(m.read_text()) >= end or OFFLINE:
            return pd.read_pickle(f)
    if OFFLINE:
        raise OfflineMiss(f"{sym} not in store - run fetch first")
    df = pd.DataFrame(_get(f"/historicalquotes/{sym}", **{"from": FULL_START, "to": str(end.date())}))
    if df.empty:
        raise ValueError(f"No price data for {sym}")
    df["date"] = pd.to_datetime(df["date"])
    df = df[["date", "open", "high", "low", "close", "adjusted_close", "volume"]]
    df = df.sort_values("date").drop_duplicates("date")
    df.to_pickle(f); m.write_text(str(end.date()))
    return df

def load_prices(sym, start, end, refresh=False) -> pd.DataFrame:
    df = fetch_prices(sym, end, refresh)
    df = df[(df["date"] >= pd.Timestamp(start)) & (df["date"] <= pd.Timestamp(end))]
    if df.empty:
        raise ValueError(f"No price data for {sym} in {start}..{end}")
    df = df.set_index("date")
    df = df[(df["close"] > 0) & df["volume"].notna()]
    k = df["adjusted_close"] / df["close"]
    return pd.DataFrame({
        "open": df["open"] * k, "high": df["high"] * k, "low": df["low"] * k,
        "close": df["adjusted_close"], "volume": df["volume"].astype(float),
        "raw_close": df["close"],
    })

def _earn_effective(rows):
    v = []
    for r in rows:
        if not r.get("report_date"):
            continue
        d = pd.Timestamp(r["report_date"]); bam = (r.get("before_after_market") or "").lower()
        if bam.startswith("before"):   v.append(d)
        elif bam.startswith("after"):  v.append(d + pd.offsets.BDay(1))
        else:                          v += [d, d + pd.offsets.BDay(1)]
    return v

def fetch_earnings(syms, refresh=False):
    d = _store("earn")
    need = [s for s in syms if refresh or not (d / f"{s}.json").exists()]
    if not need:
        return
    if OFFLINE:
        print(f"[warn] offline: {len(need)} symbols have no earnings data (blackout off for them)", file=sys.stderr)
        return
    end = str((_today() + pd.Timedelta(days=EARN_END_PAD_DAYS)).date())
    chunks = [tuple(need[i:i + 20]) for i in range(0, len(need), 20)]
    def job(chunk):
        j = _get("/events/earnings", **{"from": FULL_START, "to": end, "symbols": ",".join(chunk)})
        rows = (j.get("earnings", []) if isinstance(j, dict) else []) or []
        by = {s: [] for s in chunk}
        for r in rows:
            if r.get("code") in by:
                by[r["code"]].append({k: r.get(k) for k in ("report_date", "before_after_market")})
        for s, v in by.items():
            (d / f"{s}.json").write_text(json.dumps(v))
        return len(rows)
    for c, r in pmap(job, chunks, "earnings").items():
        if isinstance(r, Exception):
            print(f"[warn] earnings chunk {c[0]}..: {r} (retried next run)", file=sys.stderr)

def load_earnings(syms, refresh=False) -> dict[str, pd.DatetimeIndex]:
    fetch_earnings(syms, refresh)
    d = _store("earn"); out = {}
    for s in syms:
        f = d / f"{s}.json"
        out[s] = pd.DatetimeIndex(sorted(set(_earn_effective(json.loads(f.read_text()) if f.exists() else []))))
    return out

def load_news(sym, start, end):
    try:
        items = _get("/news/", s=sym, **{"from": start, "to": end})
        return [{"date": n.get("date"), "title": n.get("title"), "link": n.get("link"),
                 "n_symbols": len(n.get("symbols") or [])} for n in (items or [])]
    except Exception as e:
        return {"error": str(e)}

# ============================== INDICATORS / SIGNALS ========================
def rsi_wilder(close, n=2):
    d = close.diff()
    up = d.clip(lower=0).ewm(alpha=1 / n, adjust=False, min_periods=n).mean()
    dn = (-d.clip(upper=0)).ewm(alpha=1 / n, adjust=False, min_periods=n).mean()
    return (100 - 100 / (1 + up / dn.replace(0, np.nan))).fillna(100.0).where(close.notna())

def add_indicators(df, p: Params):
    df = df.copy()
    df["sma_exit"] = df["close"].rolling(p.exit_sma).mean()
    df["sma200"] = df["close"].rolling(200).mean()
    df["rsi2"] = rsi_wilder(df["close"], 2)
    df["vol_avg20_prev"] = df["volume"].shift(1).rolling(20).mean()
    tr = pd.concat([df["high"] - df["low"], (df["high"] - df["close"].shift()).abs(),
                    (df["low"] - df["close"].shift()).abs()], axis=1).max(axis=1)
    df["atr14"] = tr.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    return df

def earnings_flags(eff, idx, bdays):
    n = len(idx); blocked = np.zeros(n, bool); pre = np.zeros(n, bool)
    for e in np.searchsorted(idx.values, eff.values):
        if e >= n or e == 0: continue
        blocked[max(0, e - bdays):e] = True
        pre[e - 1] = True
    return pd.Series(blocked, index=idx), pd.Series(pre, index=idx)

def signals(df, spy, earn, p: Params, years=None):
    df = add_indicators(df, p)
    spy_up = spy["close"] > spy["close"].rolling(200).mean()
    spy_ok = spy_up.reindex(df.index).astype("boolean").fillna(False).astype(bool)
    entry_ref = df["high"] + p.tick if p.entry_mode == "trigger" else df["close"]
    if p.stop_mode == "bar":   stop_ref = df["low"] - p.tick
    elif p.stop_mode == "atr": stop_ref = entry_ref - p.atr_mult * df["atr14"]
    else:                      stop_ref = entry_ref - 2.0 * df["atr14"]   # nominal, sizing only
    rr = (df["sma_exit"] - entry_ref) / (entry_ref - stop_ref)
    blocked, pre = earnings_flags(earn, df.index, p.earn_blackout_bdays)
    df["pre_earn"] = pre
    t = pd.Series(True, index=df.index)
    r = pd.DataFrame(index=df.index)
    r["R0_member"] = pd.Series(df.index.year.isin(list(years)), index=df.index) if years is not None else t
    r["R1_regime"] = spy_ok
    r["R2_trend"] = df["close"] > df["sma200"]
    r["R3_rsi"] = df["rsi2"] < p.rsi_max
    r["R4_vol"] = (df["volume"] >= p.vol_mult * df["vol_avg20_prev"]) if p.use_volume_filter else t
    r["R5_no_earn"] = ~blocked
    r["R6_rr"] = (rr >= p.min_rr) if p.min_rr is not None else t
    r["signal"] = r.all(axis=1)
    return pd.concat([df, r, entry_ref.rename("entry_ref"), stop_ref.rename("stop"), rr.rename("rr")], axis=1)

# ============================== BACKTEST (numpy) ============================
@dataclass
class Trade:
    sym: str; signal_date: str; entry_date: str; entry: float; stop: float
    shares: int; exit_date: str = ""; exit: float = 0.0; reason: str = ""
    pnl: float = 0.0; r_mult: float = 0.0; gap_fill: bool = False

def _panel(data, col, dates, fill=np.nan, dtype=float):
    a = np.full((len(dates), len(data)), fill, dtype=dtype)
    for j, df in enumerate(data.values()):
        a[dates.get_indexer(df.index), j] = df[col].to_numpy(dtype=dtype)
    return a

def backtest(data, p: Params):
    syms = list(data)
    dates = data[syms[0]].index
    for df in data.values():
        dates = dates.union(df.index)
    T = len(dates)
    O = _panel(data, "open", dates); H = _panel(data, "high", dates)
    L = _panel(data, "low", dates); C = _panel(data, "close", dates)
    SMA = _panel(data, "sma_exit", dates); RSI = _panel(data, "rsi2", dates)
    STOP = _panel(data, "stop", dates); EREF = _panel(data, "entry_ref", dates)
    SIG = _panel(data, "signal", dates, False, bool); PRE = _panel(data, "pre_earn", dates, False, bool)
    has = ~np.isnan(C)
    LP = pd.DataFrame(C).ffill().to_numpy()
    last_i = np.array([dates.get_loc(df.index[-1]) for df in data.values()])
    slip = p.slippage_bps / 1e4
    use_stop = p.stop_mode != "none"
    cash = p.start_equity; open_pos = {}; closed = []; skipped = 0; pending = []
    curve = np.empty(T)

    def mtm(t):
        return cash + sum(o["tr"].shares * LP[t, j] for j, o in open_pos.items())

    def close_tr(tr, t, px, reason):
        nonlocal cash
        tr.exit_date, tr.exit, tr.reason = str(dates[t].date()), px, reason
        tr.pnl = tr.shares * (px - tr.entry) - 2 * tr.shares * p.commission_ps
        tr.r_mult = (px - tr.entry) / (tr.entry - tr.stop)
        cash += tr.shares * px - tr.shares * p.commission_ps
        closed.append(tr)

    def open_tr(j, ts, t, fill, gap):
        nonlocal cash, skipped
        stop = STOP[ts, j]; risk = fill - stop
        if not risk > 0: return None
        eq = mtm(t)
        sh = int(min(eq * p.risk_pct / risk, eq * p.max_pos_pct / fill, cash / fill))
        if sh < 1: skipped += 1; return None
        cash -= sh * fill + sh * p.commission_ps
        return Trade(syms[j], str(dates[ts].date()), str(dates[t].date()), fill, stop, sh, gap_fill=gap)

    for t in range(T):
        for j in list(open_pos):
            if not has[t, j]: continue
            o = open_pos[j]; o["held"] += 1; tr = o["tr"]
            px = reason = None
            if use_stop and L[t, j] <= tr.stop:   px, reason = min(O[t, j], tr.stop), "stop"
            elif C[t, j] >= SMA[t, j]:            px, reason = C[t, j], "target"
            elif PRE[t, j]:                       px, reason = C[t, j], "pre_earnings"
            elif o["held"] >= p.max_hold:         px, reason = C[t, j], "time"
            elif t == last_i[j] and t < T - 1:    px, reason = C[t, j], "data_end"
            if px is not None:
                close_tr(tr, t, px * (1 - slip), reason); del open_pos[j]
        for j, ts in pending:
            if not has[t, j] or j in open_pos: continue
            if len(open_pos) >= p.max_pos: skipped += 1; continue
            if H[t, j] < EREF[ts, j]: continue
            gap = O[t, j] > EREF[ts, j]
            fill = (O[t, j] if gap else EREF[ts, j]) * (1 + slip)
            tr = open_tr(j, ts, t, fill, bool(gap))
            if tr is None: continue
            if use_stop and L[t, j] <= STOP[ts, j]:
                close_tr(tr, t, min(O[t, j], STOP[ts, j], fill) * (1 - slip), "stop_same_bar")
            else:
                open_pos[j] = {"tr": tr, "held": 0}
        pending = []
        cand = [j for j in np.nonzero(SIG[t] & has[t] & (t < last_i))[0] if j not in open_pos]
        cand.sort(key=lambda j: RSI[t, j])
        if p.entry_mode == "trigger":
            pending = [(j, t) for j in cand]
        else:
            for j in cand:
                if len(open_pos) >= p.max_pos: skipped += 1; continue
                tr = open_tr(j, t, t, C[t, j] * (1 + slip), False)
                if tr: open_pos[j] = {"tr": tr, "held": 0}
        curve[t] = mtm(t)
    return closed, pd.Series(curve, index=dates, dtype=float), skipped

def report(trades, eq, spy, skipped, p: Params):
    tdf = pd.DataFrame([asdict(t) for t in trades])
    yrs = max((eq.index[-1] - eq.index[0]).days / 365.25, 1e-9)
    spy_c = spy["close"].reindex(eq.index).ffill()
    out = {
        "period": f"{eq.index[0].date()} -> {eq.index[-1].date()}",
        "trades": len(tdf), "skipped_capacity_or_size": skipped,
        "end_equity": round(float(eq.iloc[-1]), 2),
        "CAGR_%": round(((eq.iloc[-1] / p.start_equity) ** (1 / yrs) - 1) * 100, 2),
        "max_drawdown_%": round(float((eq / eq.cummax() - 1).min()) * 100, 2),
        "SPY_buy_hold_CAGR_%": round(((spy_c.iloc[-1] / spy_c.iloc[0]) ** (1 / yrs) - 1) * 100, 2),
    }
    if len(tdf):
        w, l = tdf[tdf.pnl > 0], tdf[tdf.pnl <= 0]
        out.update({
            "win_rate_%": round(len(w) / len(tdf) * 100, 1),
            "avg_R": round(tdf.r_mult.mean(), 3),
            "R_tstat": round(tdf.r_mult.mean() / (tdf.r_mult.std(ddof=1) / np.sqrt(len(tdf))), 2) if len(tdf) > 1 else None,
            "expectancy_$": round(tdf.pnl.mean(), 2),
            "profit_factor": round(w.pnl.sum() / abs(l.pnl.sum()), 2) if len(l) and l.pnl.sum() else None,
            "exit_mix": tdf.reason.value_counts().to_dict(),
            "trades_per_year": round(len(tdf) / yrs, 1),
        })
    return out, tdf

def check(summ, rule):
    return all(summ.get(k) is not None and summ.get(k) >= v for k, v in rule.items())

# ============================== UNIVERSE ====================================
SYM_KEYS = ["Code", "code", "symbol", "Symbol", "ticker"]

def _rows(j):
    if isinstance(j, list):
        return j
    if isinstance(j, dict):
        for v in j.values():
            if isinstance(v, list) and v and isinstance(v[0], dict):
                return v
    return []

def _mw_compact(j):
    """sym, close (raw), adj (adjusted_close), volume (split-adjusted)."""
    rows = _rows(j)
    empty = pd.DataFrame(columns=["sym", "close", "adj", "volume"])
    if not rows:
        return empty
    df = pd.DataFrame(rows)
    sk = next((k for k in SYM_KEYS if k in df.columns), None)
    if not sk or not {"close", "adjusted_close", "volume"} <= set(df.columns):
        return empty
    sym = df[sk].astype(str).str.strip()
    sym = sym.where(sym.str.contains(".", regex=False), sym + ".US")
    out = pd.DataFrame({"sym": sym,
                        "close": pd.to_numeric(df["close"], errors="coerce"),
                        "adj": pd.to_numeric(df["adjusted_close"], errors="coerce"),
                        "volume": pd.to_numeric(df["volume"], errors="coerce")})
    return out[sym.str.len() > 3].dropna().reset_index(drop=True)

def marketwide_df(date: str):
    """Compact snapshot or None (holiday / incomplete). Stored in store/mw2 (v2.7 format)."""
    d = _store("mw2"); f = d / f"{date}.pkl"; h = d / f"{date}.none"
    if f.exists(): return pd.read_pickle(f)
    if h.exists(): return None
    old = CACHE / f"mwraw_US_{date}.json"            # reuse v2.2 raw files if still present
    if old.exists():
        j = json.loads(old.read_text())
    else:
        if OFFLINE:
            raise OfflineMiss(f"snapshot {date} missing")
        try:
            j = _get("/historicalquotes/marketwide-lastday-quote/US", date=date)
        except requests.HTTPError as e:
            if _status(e) == 404:
                h.write_text(""); return None
            raise
    df = _mw_compact(j)
    if df["sym"].nunique() < MIN_SNAPSHOT_SYMBOLS:
        if len(df):
            print(f"[skip] {date}: {df['sym'].nunique()} symbols - holiday/incomplete", file=sys.stderr)
        h.write_text(""); return None
    df.to_pickle(f); return df

def meta(sym: str):
    """{Type, Exchange, Name, Country} from fundamentals. Cached. None if transient error."""
    d = _store("meta"); f = d / f"{sym}.json"
    if f.exists():
        return json.loads(f.read_text())
    if OFFLINE:
        return None
    try:
        j = _get(f"/fundamentals/{sym}") or {}
        g = (j.get("General") if isinstance(j, dict) else None) or {}
        m = {"Type": g.get("Type"), "Exchange": g.get("Exchange"), "Name": g.get("Name"),
             "Country": g.get("CountryISO") or g.get("CountryName")}
    except requests.HTTPError as e:
        if _status(e) != 404:
            return None
        m = {"Type": None, "Exchange": None, "Name": None, "Country": None}
    except Exception:
        return None
    f.write_text(json.dumps(m)); return m

def reject_reason(sym, m):
    base = sym.split(".")[0]
    if JUNK_RE.search(base):
        return "warrant/unit/right/pref/test ticker"
    if m is None:
        return "metadata lookup failed"
    if (m.get("Type") or "").lower() != "common stock":
        return f"type={m.get('Type')}"
    ex = (m.get("Exchange") or "").upper()
    if ex not in US_EXCHANGES:
        return f"exchange={m.get('Exchange')}"
    return None

# ---- v2.7: trading-calendar test (metadata mislabels foreign listings as NYSE) ----
CAL_MAX_OFF = 2          # >2 bars on non-US-trading days in the check year -> foreign listing
CAL_MIN_BARS = 20
_spy_days = None

def _us_days():
    global _spy_days
    if _spy_days is None:
        _spy_days = pd.DatetimeIndex(fetch_prices(BENCH)["date"])
    return _spy_days

def calendar_check(sym, year):
    """Counts bars in calendar year `year` that fall on days the US market was CLOSED
    (weekends, Thanksgiving, July 4 ...). Foreign exchanges trade on those days.
    Returns (off_days, bars) or None if no price data."""
    try:
        df = fetch_prices(sym)
    except Exception:
        return None
    d = pd.DatetimeIndex(df["date"])
    d = d[(d >= f"{year}-01-01") & (d <= f"{year}-12-31")]
    us = _us_days()
    off = int((~d.isin(us)).sum())
    return off, len(d)

def calendar_reason(sym, year):
    r = calendar_check(sym, year)
    if r is None:
        return None
    off, n = r
    if off > CAL_MAX_OFF:
        return f"non-US trading calendar ({off} bars on US-closed days in {year})"
    return None

def build_universe(y0: int, y1: int, out="universe.csv"):
    need = {y: [str(d.date()) for d in pd.bdate_range(end=f"{y-1}-12-31", periods=UNIV_LOOKBACK + 8)]
            for y in range(y0, y1 + 1)}
    res = pmap(marketwide_df, sorted({d for v in need.values() for d in v}), "snapshots")
    errs = [d for d, r in res.items() if isinstance(r, Exception)]
    if errs:
        print(f"[warn] {len(errs)} snapshot days failed (rerun to retry): {errs[:5]}", file=sys.stderr)
    rows, rejects = [], []
    for y in range(y0, y1 + 1):
        frames = [r for d in need[y] if isinstance(r := res.get(d), pd.DataFrame)][-UNIV_LOOKBACK:]
        if len(frames) < UNIV_LOOKBACK * 0.75:
            print(f"[warn] {y}: only {len(frames)} snapshot days - skipped", file=sys.stderr); continue
        a = pd.concat(frames)
        a = a[(a.close > 0) & (a.adj > 0) & (a.volume > 0)]
        # min(raw, adjusted) x volume: correct for forward splits (adj<raw, volume adjusted);
        # conservative for reverse splits, where Leeway volume can stay unadjusted and
        # adj x volume explodes (BURG, WFT, ETP_old2 ... $100B-$1T/day).
        a = a.assign(dv=np.minimum(a.close, a.adj) * a.volume)
        g = a.groupby("sym").agg(dv=("dv", "mean"), px=("close", "median"), n=("dv", "size"))
        g = g[(g.n >= len(frames) * 0.75) & (g.px >= UNIV_MIN_PX)].sort_values("dv", ascending=False)
        top = [s for s in g.index[:int(UNIV_N * 3)] if not JUNK_RE.search(s.split(".")[0])]
        metas = pmap(meta, top, f"{y} metadata")
        if not OFFLINE:
            pmap(fetch_prices, top, f"{y} price history (calendar test)")
        picked, seen_names, seen_dv = [], set(), set()
        for sym, r in g.iterrows():
            m = metas.get(sym) if sym in metas else meta(sym)
            if isinstance(m, Exception): m = None
            why = reject_reason(sym, m)
            if not why and r.dv > DV_SANITY_MAX: why = "implausible dollar volume (data error)"
            if not why: why = calendar_reason(sym, y - 1)
            name = ((m or {}).get("Name") or "").strip().lower()
            dvkey = float(f"{r.dv:.6g}")
            if not why and name and name in seen_names: why = "duplicate share class / same company"
            if not why and dvkey in seen_dv:           why = "duplicate data (identical dollar volume)"
            if why:
                rejects.append((y, sym, round(r.dv), why)); continue
            seen_dv.add(dvkey)
            if name: seen_names.add(name)
            picked.append((y, sym, len(picked) + 1, round(r.dv), m.get("Exchange"), m.get("Name")))
            if len(picked) >= UNIV_N: break
        rows += picked
        print(f"{y}: {len(picked)} members", file=sys.stderr)
    u = pd.DataFrame(rows, columns=["year", "symbol", "rank", "avg_dollar_vol", "exchange", "name"])
    u.to_csv(out, index=False)
    rj = pd.DataFrame(rejects, columns=["year", "symbol", "avg_dollar_vol", "reason"])
    rj.to_csv("universe_rejects.csv", index=False)
    print(json.dumps({"file": out, "years": int(u.year.nunique()) if len(u) else 0,
                      "unique_symbols": int(u.symbol.nunique()) if len(u) else 0,
                      "rejected_above_cutoff": len(rj),
                      "reject_reasons": rj.reason.str.split(r"[=(]", regex=True).str[0].str.strip().value_counts().to_dict(),
                      "rejects_file": "universe_rejects.csv"}, indent=2))

def validate_universe(path="universe.csv"):
    if not Path(path).exists():
        print(f"[STOP] {path} not found - build the universe first."); return False
    u = pd.read_csv(path); ok = True
    counts = u.groupby("year").size()
    print("Members per year:", counts.to_dict())
    if (counts != UNIV_N).any():
        ok = False; print(f"  [FAIL] years without exactly {UNIV_N}: {counts[counts != UNIV_N].to_dict()}")
    junk = u[u.symbol.str.split(".").str[0].str.contains(JUNK_RE)]
    if len(junk): ok = False; print(f"  [FAIL] junk tickers: {junk.symbol.unique()[:10]}")
    big = u[u.avg_dollar_vol > DV_SANITY_MAX]
    if len(big): ok = False; print(f"  [FAIL] implausible >$60B/day: {big[['year','symbol','avg_dollar_vol']].values[:10]}")
    dup = u[u.duplicated(["year", "avg_dollar_vol"], keep=False)]
    if len(dup): ok = False; print(f"  [FAIL] duplicate dollar volume rows: {dup.symbol.unique()[:10]}")
    if "exchange" in u.columns:
        bad = u[~u.exchange.fillna("").str.upper().isin(US_EXCHANGES)]
        if len(bad): ok = False; print(f"  [FAIL] non-US exchange: {bad.symbol.unique()[:10]}")
    cal_bad = []
    for y, sym in u[["year", "symbol"]].itertuples(index=False):
        why = calendar_reason(sym, y - 1) or calendar_reason(sym, y) if y <= _today().year else None
        if why: cal_bad.append(f"{sym}({y})")
    if cal_bad:
        ok = False; print(f"  [FAIL] {len(cal_bad)} members trade on US-closed days: {cal_bad[:12]}")
    else:
        print("  calendar test: all members trade on the US calendar")
    for s in ["TWTR.US", "SIVB.US", "YHOO.US"]:
        yrs = sorted(u[u.symbol == s].year.tolist())
        print(f"  delisted check {s}: {yrs if yrs else 'not in top-100 (ok if it ranked lower)'}")
    print("\nTop 5 for 2013 and 2024 (sanity: AAPL ~$10-15B/day in 2013):")
    for y in (2013, 2024):
        t = u[u.year == y].head(5)
        print(f"  {y}: " + ", ".join(f"{r.symbol} ${r.avg_dollar_vol/1e9:.1f}B" for r in t.itertuples()))
    print("\nRESULT:", "PASS - ok to fetch + backtest" if ok else "FAIL - do not backtest")
    return ok

def load_universe(path):
    u = pd.read_csv(path)
    if u.symbol.nunique() < 20:
        sys.exit(f"[STOP] {path} has only {u.symbol.nunique()} symbols. Rebuild the universe.")
    return {s: set(g.year) for s, g in u.groupby("symbol")}

# ============================== DIAGNOSTICS =================================
def dumpmw(date):
    raw = _get("/historicalquotes/marketwide-lastday-quote/US", date=date)
    rows = _rows(raw)
    print(f"date: {date} | rows: {len(rows)}")
    if rows:
        print("keys:", list(rows[0])); print(json.dumps(rows[:3], indent=1, default=str)[:1500])

def probe2():
    print("requests left:", _get("/general/dailyrequestsleft"))
    print("\nMetadata check (needed for v2.7 filters):")
    for s in ["AAPL.US", "SIVB.US", "SBER.US", "HSBA.US", "LHC-WS.US", "GOOG.US", "GOOGL.US", "SPY.US"]:
        m = meta(s)
        print(f"  {s:12s} -> {m}  => {'KEEP' if reject_reason(s, m) is None else 'REJECT: ' + str(reject_reason(s, m))}")
    print("\nPASS needs: AAPL/SIVB/GOOGL KEEP with Exchange NASDAQ/NYSE; SBER/HSBA/LHC-WS/SPY REJECT;"
          "\nGOOG and GOOGL share the same Name (so one is dropped as a duplicate share class).")

def credits():
    print("requests left:", _get("/general/dailyrequestsleft"))

# ============================== RUNNERS =====================================
def load_raw(syms, start, end, refresh=False):
    warm = (pd.Timestamp(start) - pd.Timedelta(days=300)).strftime("%Y-%m-%d")
    spy = load_prices(BENCH, warm, end, refresh)
    earn = load_earnings(syms, refresh)
    res = pmap(lambda s: load_prices(s, warm, end, refresh), syms, "prices")
    px, miss = {}, []
    for s in syms:
        r = res.get(s)
        if isinstance(r, Exception):
            miss.append(s)
            if not isinstance(r, (ValueError, OfflineMiss)):
                print(f"[warn] {s}: {r}", file=sys.stderr)
        else:
            px[s] = r
    if miss:
        print(f"[info] {len(miss)} symbols without data in range (e.g. {miss[:5]})", file=sys.stderr)
    return spy, earn, px

def apply(spy, earn, px, start, p, members=None):
    out = {}
    for s, df in px.items():
        d = signals(df, spy, earn.get(s, pd.DatetimeIndex([])), p,
                    members.get(s) if members else None).loc[start:]
        if len(d): out[s] = d
    return out, spy.loc[start:]

def run_fetch(universe, end, refresh=False):
    t0 = time.time()
    syms = sorted(load_universe(universe)) if universe else WATCHLIST
    fetch_prices(BENCH, end, refresh)
    fetch_earnings(syms, refresh)
    res = pmap(lambda s: fetch_prices(s, end, refresh), syms, "prices")
    bad = [s for s, r in res.items() if isinstance(r, Exception)]
    print(json.dumps({"symbols": len(syms), "ok": len(syms) - len(bad), "failed": bad[:20],
                      "seconds": round(time.time() - t0)}, indent=2))

def run_backtest(universe, variant, start, end, force=False):
    t0 = time.time()
    is_oos = bool(universe) and pd.Timestamp(start) >= pd.Timestamp(OOS_START)
    if is_oos and OOS_LOCK.exists() and not force:
        print(f"[LOCKED] Out-of-sample already run: {OOS_LOCK.read_text()}\n"
              f"Re-running it would make it in-sample. Use --force only if you accept that.")
        return
    members = load_universe(universe) if universe else None
    syms = sorted(members) if members else WATCHLIST
    p = VARIANTS[variant]
    spy, earn, px = load_raw(syms, start, end)
    data, spy_s = apply(spy, earn, px, start, p, members)
    if len(data) < (20 if members else 1):
        print(f"[STOP] only {len(data)} symbols with data - run fetch first."); return
    if members:
        y0, y1 = pd.Timestamp(start).year, pd.Timestamp(end).year
        expected = [s for s, ys in members.items() if any(y0 <= y <= y1 for y in ys)]
        missing = [s for s in expected if s not in data]
        if len(missing) > 0.05 * len(expected):
            print(f"[STOP] {len(missing)}/{len(expected)} universe members have no price data "
                  f"(e.g. {missing[:5]}). Results would be survivorship-biased. Run option 5 first.")
            return
    trades, eq, skipped = backtest(data, p)
    if not trades:
        print("[STOP] zero trades."); return
    summ, tdf = report(trades, eq, spy_s, skipped, p)
    summ.update({"variant": variant, "universe": universe or "WATCHLIST", "symbols": len(data)})
    if members:
        rule = PLAN_OOS if is_oos else PLAN_IS
        summ["test"] = "OUT-OF-SAMPLE" if is_oos else "IN-SAMPLE"
        summ["PLAN_PASS"] = check(summ, rule)
        summ["rule"] = rule
    summ["seconds"] = round(time.time() - t0)
    print(json.dumps(summ, indent=2, default=str))
    tag = f"{variant}_{start[:4]}-{end[:4]}"
    tdf.to_csv(f"cmr_trades_{tag}.csv", index=False); eq.to_csv(f"cmr_equity_{tag}.csv")
    if is_oos:
        OOS_LOCK.write_text(json.dumps({"run_at": str(pd.Timestamp.now()), "variant": variant,
                                        "period": summ["period"], "PLAN_PASS": summ.get("PLAN_PASS")}))

def run_grid(universe, start, end):
    members = load_universe(universe) if universe else None
    syms = sorted(members) if members else WATCHLIST
    spy, earn, px = load_raw(syms, start, end)
    rows = []
    for name, vp in VARIANTS.items():
        data, spy_s = apply(spy, earn, px, start, vp, members)
        tr, eq, sk = backtest(data, vp)
        if not tr: continue
        s, _ = report(tr, eq, spy_s, sk, vp)
        rows.append({"variant": name, **{k: s.get(k) for k in
                     ["trades", "win_rate_%", "avg_R", "R_tstat", "profit_factor", "max_drawdown_%", "CAGR_%"]}})
    g = pd.DataFrame(rows); print(g.to_string(index=False)); g.to_csv("cmr_grid.csv", index=False)

def run_screen(universe, variant, end, webhook=None):
    p = VARIANTS[variant]
    start = (pd.Timestamp(end) - pd.Timedelta(days=30)).strftime("%Y-%m-%d")
    members = None; syms = WATCHLIST
    if universe:
        members = load_universe(universe)
        yr = pd.Timestamp(end).year
        syms = [s for s, ys in members.items() if yr in ys]
        members = {s: members[s] for s in syms}
    spy, earn, px = load_raw(syms, start, end)
    data, _ = apply(spy, earn, px, start, p, members)
    hits = []
    for s, df in data.items():
        last = df.iloc[-1]; k = float(last["raw_close"] / last["close"])
        row = {"ticker": s, "date": str(last.name.date()), "signal": bool(last["signal"]),
               "rsi2": round(float(last["rsi2"]), 2),
               "entry_raw": round(float(last["entry_ref"]) * k, 2),
               "target_sma_raw": round(float(last["sma_exit"]) * k, 2),
               "rules": {c: bool(last[c]) for c in df.columns if c.startswith("R")}}
        if row["signal"]:
            d0 = (last.name - pd.Timedelta(days=2)).strftime("%Y-%m-%d")
            row["news_raw"] = load_news(s, d0, str(last.name.date()))
        hits.append(row)
    sig = [h for h in hits if h["signal"]]
    payload = {"strategy": f"MR v{VERSION} {variant}", "params": asdict(p), "signals": sig, "all": hits}
    out = Path("signals"); out.mkdir(exist_ok=True)
    f = out / f"signals_{end}_{variant}.json"
    f.write_text(json.dumps(payload, indent=2, default=str))
    print(f"{len(sig)} signal(s) out of {len(hits)} symbols. Saved: {f}")
    for h in sig:
        print(f"  {h['ticker']}: RSI2={h['rsi2']}  buy near close ~{h['entry_raw']}  exit when close > {h['target_sma_raw']}")
    if webhook:
        requests.post(webhook, json=payload, timeout=30).raise_for_status()

# ============================== MENU ========================================
def _ask(prompt, default):
    v = input(f"{prompt} [{default}]: ").strip()
    return v or str(default)

def _yes(prompt):
    return input(f"{prompt} (y/N): ").strip().lower() == "y"

def menu():
    global OFFLINE
    if not os.getenv("LEEWAY_TOKEN"):
        os.environ["LEEWAY_TOKEN"] = getpass.getpass("LEEWAY_TOKEN not set. Paste token (hidden, this session only): ").strip()
    today = str(_today().date())
    items = [
        ("1", "Check API credits"),
        ("2", "Probe metadata (run once before rebuilding universe)"),
        ("3", "Build / update universe"),
        ("4", "Validate universe.csv"),
        ("5", "Download prices + earnings for universe"),
        ("6", f"Backtest IN-SAMPLE {IS_START[:4]}-{IS_END[:4]} (offline)"),
        ("7", f"Backtest OUT-OF-SAMPLE {OOS_START[:4]}-today (ONE TIME, locked)"),
        ("8", "Today's screen"),
        ("9", "Inspect a snapshot day"),
        ("0", "Exit"),
    ]
    while True:
        print(f"\n=== Mean-Reversion Research v{VERSION} ===")
        for k, label in items:
            print(f"  {k}) {label}")
        c = input("Select: ").strip()
        OFFLINE = False
        try:
            if c == "0":
                return
            elif c == "1":
                credits()
            elif c == "2":
                probe2()
            elif c == "3":
                build_universe(int(_ask("From year", 2012)), int(_ask("To year", _today().year)))
                print("\nNext: option 4 (validate).")
            elif c == "4":
                validate_universe(_ask("Universe file", "universe.csv"))
            elif c == "5":
                run_fetch(_ask("Universe file", "universe.csv"), _ask("Data up to", today))
            elif c == "6":
                OFFLINE = True
                run_backtest(_ask("Universe file", "universe.csv"), "V2", IS_START, IS_END)
                print("\nIf PLAN_PASS is false: STOP, idea rejected. If true: option 7, once.")
            elif c == "7":
                if OOS_LOCK.exists():
                    print(f"[LOCKED] already run: {OOS_LOCK.read_text()}"); continue
                print("This test runs ONCE. Only proceed if the in-sample test PASSED and nothing was changed since.")
                if _yes("Proceed"):
                    OFFLINE = _yes("Use offline data only (choose N if data is older than today)")
                    run_backtest(_ask("Universe file", "universe.csv"), "V2", OOS_START, today)
            elif c == "8":
                u = _ask("Universe file (blank = watchlist)", "universe.csv")
                run_screen(u if u.lower() not in ("", "none", "watchlist") else None, "V2", today)
            elif c == "9":
                dumpmw(_ask("Date YYYY-MM-DD", "2019-11-27"))
            else:
                print("Unknown option."); continue
        except KeyboardInterrupt:
            print("\n[cancelled]")
        except SystemExit as e:
            print(e)
        except Exception as e:
            print(f"[ERROR] {type(e).__name__}: {e}")
        input("\nPress Enter to return to menu...")

# ============================== CLI =========================================
def main():
    global WORKERS, OFFLINE
    if len(sys.argv) == 1:
        menu(); return
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["credits", "probe2", "dumpmw", "universe", "validate", "fetch",
                                     "backtest", "grid", "screen"])
    ap.add_argument("--from", dest="start", default=IS_START)
    ap.add_argument("--to", dest="end", default=str(_today().date()))
    ap.add_argument("--variant", default="V2", choices=list(VARIANTS))
    ap.add_argument("--universe")
    ap.add_argument("--refresh", action="store_true")
    ap.add_argument("--webhook")
    ap.add_argument("--workers", type=int, default=WORKERS)
    ap.add_argument("--offline", action="store_true")
    ap.add_argument("--force", action="store_true", help="override out-of-sample lock")
    a = ap.parse_args()
    WORKERS, OFFLINE = a.workers, a.offline
    if a.mode == "credits":   credits()
    elif a.mode == "probe2":  probe2()
    elif a.mode == "dumpmw":  dumpmw(a.end)
    elif a.mode == "universe": build_universe(pd.Timestamp(a.start).year, pd.Timestamp(a.end).year)
    elif a.mode == "validate": validate_universe(a.universe or "universe.csv")
    elif a.mode == "fetch":   run_fetch(a.universe, a.end, a.refresh)
    elif a.mode == "backtest": run_backtest(a.universe, a.variant, a.start, a.end, a.force)
    elif a.mode == "grid":    run_grid(a.universe, a.start, a.end)
    elif a.mode == "screen":  run_screen(a.universe, a.variant, a.end, a.webhook)

if __name__ == "__main__":
    main()
