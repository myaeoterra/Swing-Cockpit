#!/usr/bin/env python3
"""
Swing Cockpit v2.0 - Phase 1 (Leeway API). Replaces swing_server.py + live_swing.py.

PHASE 1 FEATURES
  1. Momentum Quality Score (MQS, 0-100) ranks this year's universe at the prior close.
     Watchlist = top 20 by MQS (was: top 20 by raw 63-day return).
  2. Priority-ranked alerts: EXIT > HIGH > WARNING > MEDIUM > LOW > INFO, stored in SQLite.
  3. Trade plan per stock: entry, 3 stop options, 1R/2R/3R, R:R, shares, capital.
  4. Persistent watchlist: Watch / Review / Ignore / Note buttons (SQLite, survives restarts).
     WATCH and REVIEW stocks are polled live even when they drop out of the top 20.
  5. Market + sector context: SPY/QQQ/IWM, breadth, 5-level regime, sector ETF heatmap.

IMPORTANT
  * MQS, priorities and regime labels are DESCRIPTIVE ranking rules. They were NOT
    backtested. 2012-2021 tests of breakout / earnings-gap / RSI(2) rules on this universe
    showed no edge vs SPY. Use for review, not as buy/sell signals.
  * Leeway quotes are ~15 min delayed. Intraday tags are provisional until the close.

RUN (folder with universe.csv and cache/ from cmr_screener.py; swing_dashboard.py for /daily)
  $env:LEEWAY_TOKEN="..."; $env:DASH_PASS="12+ char password"
  python swing_cockpit.py                    # http://127.0.0.1:8050  (user: admin)
  python swing_cockpit.py --account 25000 --risk 0.5 --stop structural|atr|sma20
cloudflared: point the hostname to http://localhost:8050 (same as before).

API COST (approx.): first start ~1,000 units once (sector lookup, 10/stock, cached);
live poll ~40 units (20 stocks + watch + 3 indexes + 12 sector ETFs) x 26 polls/day.
"""
from __future__ import annotations

import argparse, base64, getpass, hmac, html, json, os, re, sqlite3, sys, threading, time, traceback
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import requests

import journal
import apimeter
import stockpage
import reliability
import release
import shared_logic

VERSION = release.RELEASE_LABEL
ET, WIB = ZoneInfo("America/New_York"), ZoneInfo("Asia/Jakarta")

# ----------------------------- SETTINGS -------------------------------------
TOP_N = 20
MQS_WEIGHTS = {            # percentile components (0..1) x weight; scaled to 0-100
    "rs63": 0.30,          # 63-day return minus SPY 63-day return
    "r21": 0.15,           # 21-day return
    "dist_hi": 0.15,       # closeness to 52-week closing high
    "trend": 0.15,         # 0.5 x (close>SMA50) + 0.5 x (close>SMA200)  (not a percentile)
    "rvol": 0.10,          # last volume / prior 20-day average
    "trend_atr": 0.10,     # (close - SMA50) / ATR14
}
MQS_EARN_PENALTY = 5       # points, earnings within EARN_WARN_DAYS sessions
EARN_WARN_DAYS = 5
MQS_CORE_VERSION = "mqs-v3.3-core-percentile-1"
MQS_EARNINGS_VERSION = "earnings-proximity-minus5-v1"
MQS_SCORE_VERSION = f"{MQS_CORE_VERSION}+{MQS_EARNINGS_VERSION}"
TIME_EXIT_DAYS = 20
MIN_RR_OK = 1.5            # R:R colour threshold only (information, no priority effect)
INDEXES = {"SPY.US": "S&P 500", "QQQ.US": "Nasdaq 100", "IWM.US": "Russell 2000"}
SECTOR_ETFS = {"XLK": "Technology", "SMH": "Semiconductors", "XLC": "Communication",
               "XLY": "Cons. Discretionary", "XLP": "Cons. Staples", "XLF": "Financials",
               "XLV": "Health Care", "XLI": "Industrials", "XLE": "Energy", "XLB": "Materials",
               "XLU": "Utilities", "XLRE": "Real Estate"}
SECTOR_KEYS = [("communication", "XLC"), ("technology", "XLK"), ("consumer cyclical", "XLY"),
               ("consumer discretionary", "XLY"), ("consumer defensive", "XLP"),
               ("consumer staples", "XLP"), ("financial", "XLF"), ("health", "XLV"),
               ("industrial", "XLI"), ("energy", "XLE"), ("materials", "XLB"),
               ("utilities", "XLU"), ("real estate", "XLRE")]
PRIO = {"EXIT": 0, "HIGH": 1, "WARNING": 2, "MEDIUM": 3, "LOW": 4, "INFO": 5}
TAG_INFO = {
    "BREAKOUT": "Fresh 52-week closing high (none in prior 20 sessions), above SMA50",
    "NEAR_HIGH": "Within 3% of 52-week closing high, above SMA50 and SMA200",
    "EARN_GAP": "Earnings reaction in last 3 sessions: gap >= +2% and beat SPY by >= 3%",
    "PULLBACK": "Above SMA200 and RSI(2) < 10",
    "VOL_SURGE": "Projected full-day volume >= 2x 20-day average on an up day",
}

BASE = "https://api.leeway.tech/api/v1/public"
FULL_START = "2010-06-01"
CACHE = Path(os.getenv("CMR_CACHE", "cache"))
STORE = CACHE / "store"
DB_PATH = Path("cockpit.db")
STATE = Path("cockpit_state.json")
SNAP = Path("cockpit_snapshot.json")
RUNTIME = Path("cockpit_runtime.json")
POSITIONS = Path("positions.csv")
REPORTS = Path("reports")
SYM_RE = re.compile(r"^[A-Z0-9][A-Z0-9.\-]{0,14}$")
WORKERS = 8
OFFLINE = False


def now_et():
    return datetime.now(ET)


# ----------------------------- DATA LAYER -----------------------------------
_tls = threading.local()


class OfflineMiss(Exception):
    pass


def _get(path, **params):
    if OFFLINE:
        raise OfflineMiss(path)
    token = os.environ["LEEWAY_TOKEN"]
    operation_id = apimeter.start_operation(f"{BASE}{path}", params)
    params["apitoken"] = token
    if not hasattr(_tls, "s"):
        _tls.s = requests.Session()
    last = None
    try:
        for attempt in range(5):
            try:
                r = _tls.s.get(f"{BASE}{path}", params=params, timeout=60)
            except requests.RequestException as e:
                last = e; time.sleep(min(2 ** attempt, 20)); continue
            if r.status_code == 429 or r.status_code >= 500:
                last = requests.HTTPError(f"HTTP {r.status_code}", response=r)
                time.sleep(min(2 ** attempt, 20)); continue
            r.raise_for_status()
            result = r.json()
            apimeter.finish_operation(operation_id, True)
            return result
        raise last or RuntimeError("Leeway request failed without a response")
    except BaseException as exc:
        apimeter.finish_operation(operation_id, False, exc)
        raise


def _store(sub):
    d = STORE / sub
    d.mkdir(parents=True, exist_ok=True)
    return d


def pmap(fn, items, label):
    items, out = list(items), {}
    if not items:
        return out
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
    t = now_et()
    d = pd.Timestamp(t.date())
    if d.weekday() < 5 and t.hour >= 18:
        return d
    return d - pd.offsets.BDay(1)


def update_prices(sym):
    """Daily history in the shared store; refreshed when the last expected session is missing
    (re-checked at most every 30 min so holidays / late data don't hammer the API)."""
    d = _store("px")
    f, m = d / f"{sym}.pkl", d / f"{sym}.to"
    if f.exists():
        if OFFLINE:
            cached = pd.read_pickle(f)
            cached.attrs.update(data_source="local_pickle_offline", source_updated_at=datetime.fromtimestamp(f.stat().st_mtime, tz=ET).isoformat(timespec="seconds"))
            return cached
        cached = pd.read_pickle(f)
        cached.attrs.update(data_source="local_pickle_cache", source_updated_at=datetime.fromtimestamp(f.stat().st_mtime, tz=ET).isoformat(timespec="seconds"))
        fresh = m.exists() and time.time() - m.stat().st_mtime < 1800
        if cached["date"].max() >= expected_last_session() or fresh:
            return cached
    if OFFLINE:
        raise OfflineMiss(sym)
    df = pd.DataFrame(_get(f"/historicalquotes/{sym}", **{"from": FULL_START, "to": str(now_et().date())}))
    if df.empty:
        raise ValueError(f"no data {sym}")
    df["date"] = pd.to_datetime(df["date"])
    df = df[["date", "open", "high", "low", "close", "adjusted_close", "volume"]]
    df = df.sort_values("date").drop_duplicates("date").reset_index(drop=True)
    df.to_pickle(f)
    m.write_text(str(now_et().date()))
    df.attrs.update(data_source="leeway_historical_api", source_updated_at=now_et().isoformat(timespec="seconds"))
    return df


def adjusted(df):
    attrs = dict(getattr(df, "attrs", {}))
    df = df[(df["close"] > 0) & df["adjusted_close"].notna()].set_index("date")
    k = df["adjusted_close"] / df["close"]
    out = pd.DataFrame({"open": df["open"] * k, "high": df["high"] * k, "low": df["low"] * k,
                        "close": df["adjusted_close"], "raw_close": df["close"],
                        "volume": df["volume"].astype(float)})
    out.attrs.update(attrs)
    return out


def update_earnings(syms):
    d = _store("earn2")
    stale = [s for s in syms if not (d / f"{s}.json").exists()
             or time.time() - (d / f"{s}.json").stat().st_mtime > 3 * 86400]
    if not stale or OFFLINE:
        return
    a = str((pd.Timestamp(now_et().date()) - pd.Timedelta(days=400)).date())
    b = str((pd.Timestamp(now_et().date()) + pd.Timedelta(days=120)).date())

    def job(chunk):
        j = _get("/events/earnings", **{"from": a, "to": b, "symbols": ",".join(chunk)})
        return (j.get("earnings", []) if isinstance(j, dict) else []) or []

    for chunk, rows in pmap(job, [tuple(stale[i:i + 10]) for i in range(0, len(stale), 10)], "earnings").items():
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
            old.update(v)
            f.write_text(json.dumps(sorted(old.values(), key=lambda x: x["report_date"])))


def load_earnings(sym):
    f = _store("earn2") / f"{sym}.json"
    rows = json.loads(f.read_text()) if f.exists() else []
    df = pd.DataFrame(rows, columns=["report_date", "before_after_market", "actual", "estimate"])
    df["report_date"] = pd.to_datetime(df["report_date"], errors="coerce")
    df["bam"] = df["before_after_market"].fillna("").astype(str).str.lower()
    return df.dropna(subset=["report_date"]).sort_values("report_date")


def sector_of(sym):
    """{'sector','industry','etf'} from fundamentals (10 units once, cached)."""
    f = _store("sector") / f"{sym}.json"
    if f.exists():
        return json.loads(f.read_text())
    m = {"sector": None, "industry": None}
    if not OFFLINE:
        try:
            j = _get(f"/fundamentals/{sym}") or {}
            g = (j.get("General") if isinstance(j, dict) else None) or {}
            m = {"sector": g.get("Sector") or g.get("GicSector"),
                 "industry": g.get("Industry") or g.get("GicIndustry") or g.get("GicSubIndustry")}
        except requests.HTTPError as e:
            if getattr(e.response, "status_code", None) != 404:
                return {**m, "etf": None}
        except Exception:
            return {**m, "etf": None}
    m["etf"] = sector_etf(m["sector"], m["industry"])
    if not OFFLINE:
        f.write_text(json.dumps(m))
    return m


def sector_etf(sector, industry):
    if "semiconductor" in (industry or "").lower():
        return "SMH"
    s = (sector or "").lower()
    for key, etf in SECTOR_KEYS:
        if key in s:
            return etf
    return None


def fetch_live(syms):
    out = {}
    for i in range(0, len(syms), 20):
        chunk = syms[i:i + 20]
        j = _get(f"/live/{chunk[0]}", multi=",".join(chunk[1:])) if len(chunk) > 1 else _get(f"/live/{chunk[0]}")
        for q in (j if isinstance(j, list) else [j]):
            code = str(q.get("code") or "")
            out[code if "." in code else f"{code}.US"] = q
    return out


def _f(x):
    try:
        v = float(x)
        return v if np.isfinite(v) and v > 0 else None
    except (TypeError, ValueError):
        return None


def quote_time(q):
    try:
        return datetime.fromtimestamp(float(q.get("timestamp")), tz=ET)
    except (TypeError, ValueError, OSError, AttributeError):
        return None


def provisional(daily, q, day):
    qdt = quote_time(q)
    day = pd.Timestamp(day).normalize()
    if qdt is None or qdt.date() != day.date():
        return None
    o, h, l, c, v = (_f(q.get(k)) for k in ("open", "high", "low", "close", "volume"))
    if c is None:
        return None
    o, h, l = o or c, max(h or c, c), min(l or c, c)
    base = daily[daily.index < day]
    if base.empty:
        return None
    k = base["close"].iloc[-1] / base["raw_close"].iloc[-1]
    row = pd.DataFrame({"open": [o * k], "high": [h * k], "low": [l * k], "close": [c * k],
                        "raw_close": [c], "volume": [v or 0.0]}, index=pd.DatetimeIndex([day], name="date"))
    return pd.concat([base, row])


def valuation_provenance(completed, quote, quote_meta, live):
    """Return price-source evidence without treating a global/index timestamp as symbol evidence."""
    completed_close = (float(completed["raw_close"].iloc[-1])
                       if completed is not None and len(completed) else None)
    completed_asof = (str(completed.index[-1].date())
                      if completed is not None and len(completed) else None)
    quote_meta, quote = quote_meta or {}, quote or {}
    return {
        "price_basis": "DELAYED_LIVE_QUOTE_PROVISIONAL" if live else "COMPLETED_DAILY_CLOSE",
        "price_timestamp": quote_meta.get("timestamp") if live else None,
        "price_session_date": quote_meta.get("session_date") if live else completed_asof,
        "price_exclusion_reason": None,
        "completed_close": completed_close,
        "completed_close_session": completed_asof,
        "delayed_quote_price": _f(quote.get("close")),
        "delayed_quote_timestamp": quote_meta.get("timestamp"),
        "delayed_quote_valid": bool(quote_meta.get("valid")),
        "delayed_quote_exclusion_reason": quote_meta.get("exclusion_reason"),
    }


def session_fraction(qdt):
    m = qdt.hour * 60 + qdt.minute - 570
    return float(np.clip(m / 390.0, 0.05, 1.0))


# ----------------------------- INDICATORS -----------------------------------
def rsi(c, n):
    d = c.diff()
    up = d.clip(lower=0).ewm(alpha=1 / n, adjust=False).mean()
    dn = (-d.clip(upper=0)).ewm(alpha=1 / n, adjust=False).mean()
    return 100 - 100 / (1 + up / dn.replace(0, np.nan))


def atr14(df):
    c, h, l = df["close"], df["high"], df["low"]
    tr = pd.concat([h - l, (h - c.shift()).abs(), (l - c.shift()).abs()], axis=1).max(axis=1)
    return tr.ewm(alpha=1 / 14, adjust=False).mean()


def next_earnings(earn, asof):
    fut = earn[earn["report_date"] > asof]
    if not len(fut):
        return None, None
    nd = fut["report_date"].iloc[0]
    return str(nd.date()), int(np.busday_count(asof.date(), nd.date()))


# ----------------------------- 1. MOMENTUM QUALITY SCORE --------------------
def mqs_features(df, spy, earn, asof):
    if len(df) < 260 or df.index[-1] != asof:
        return None
    c, v = df["close"], df["volume"]
    sc = spy["close"].reindex(df.index).ffill()
    sma50, sma200 = c.rolling(50).mean().iloc[-1], c.rolling(200).mean().iloc[-1]
    a = atr14(df).iloc[-1]
    avgv = v.iloc[-21:-1].mean()
    _, dte = next_earnings(earn, asof)
    return {"rs63": (c.iloc[-1] / c.iloc[-64] - 1) - (sc.iloc[-1] / sc.iloc[-64] - 1),
            "r21": c.iloc[-1] / c.iloc[-22] - 1,
            "dist_hi": c.iloc[-1] / c.iloc[-252:].max() - 1,
            "above50": bool(c.iloc[-1] > sma50), "above200": bool(c.iloc[-1] > sma200),
            "rvol": v.iloc[-1] / avgv if avgv > 0 else np.nan,
            "trend_atr": (c.iloc[-1] - sma50) / a if a > 0 else np.nan,
            "earn_soon": dte is not None and dte <= EARN_WARN_DAYS}


MQS_REQUIRED_NUMERIC_FEATURES = ("rs63", "r21", "dist_hi", "rvol", "trend_atr")


def feature_exclusion_reason(feature):
    if feature is None:
        return "feature_requirements_not_met"
    missing = [k for k in MQS_REQUIRED_NUMERIC_FEATURES if not np.isfinite(feature.get(k, np.nan))]
    return "feature_missing_or_nonfinite:" + ",".join(missing) if missing else None


REASON_TXT = {"rs63": "strong RS vs SPY", "r21": "strong 1-month move", "dist_hi": "high relative proximity rank",
              "trend": "above SMA50 & SMA200", "rvol": "high volume", "trend_atr": "strong trend vs ATR"}


def score_mqs(df):
    """Keep the v3.3 formula exactly, while exposing its auditable pieces.

    The nominal weights sum to 0.95.  Existing v3.3 divided by that sum, so each
    component's point contribution is 100 * weight * percentile / 0.95.  The
    earnings adjustment is applied *after* the normalized core score.
    """
    for k in ("rs63", "r21", "dist_hi", "rvol", "trend_atr"):
        df[f"p_{k}"] = df[k].rank(pct=True).fillna(0.5)
    df["p_trend"] = 0.5 * df["above50"].astype(float) + 0.5 * df["above200"].astype(float)
    weight_sum = sum(MQS_WEIGHTS.values())
    for k, w in MQS_WEIGHTS.items():
        df[f"c_{k}"] = 100.0 * w * df[f"p_{k}"] / weight_sum
    df["mqs_base"] = sum(df[f"c_{k}"] for k in MQS_WEIGHTS)
    df["earnings_adjustment"] = np.where(df["earn_soon"], -MQS_EARN_PENALTY, 0.0)
    # Do not clip or alter weights: this is algebraically identical to v3.3.
    df["mqs"] = (df["mqs_base"] + df["earnings_adjustment"]).round(1)
    df["mqs_base"] = df["mqs_base"].round(4)
    df["score_version"] = MQS_SCORE_VERSION

    def reason(r):
        contrib = sorted(((r[f"c_{k}"], k) for k in MQS_WEIGHTS), reverse=True)
        txt = [REASON_TXT[k] for c, k in contrib[:2] if r[f"p_{k}"] >= 0.6]
        if r["earn_soon"]:
            txt.append(f"earnings within {EARN_WARN_DAYS} sessions (-{MQS_EARN_PENALTY})")
        return ", ".join(txt) or "average profile"

    df["reason"] = df.apply(reason, axis=1)
    df = df.sort_values("mqs", ascending=False).reset_index(drop=True)
    df["mqs_rank"] = np.arange(1, len(df) + 1)
    return df


# ----------------------------- CONTEXT (prior close) ------------------------
_ctx = {"key": None, "data": None}
_ctx_lock = threading.Lock()


def get_context(universe):
    key = (str(expected_last_session().date()), universe)
    with _ctx_lock:
        if _ctx["key"] != key or _ctx["data"] is None:
            _ctx["data"] = build_context(universe)
            _ctx["key"] = key
        return _ctx["data"]


def build_context(universe):
    u = pd.read_csv(universe)
    yr = now_et().year
    yr = yr if yr in set(u["year"]) else int(u["year"].max())
    u = u[u["year"] == yr]
    names = dict(zip(u["symbol"], u["name"] if "name" in u.columns else [""] * len(u)))
    members = list(u["symbol"])
    etfs = [f"{e}.US" for e in SECTOR_ETFS]
    requested_daily = members + list(INDEXES) + etfs
    res = pmap(lambda s: adjusted(update_prices(s)), requested_daily, "daily prices")
    px = {s: r for s, r in res.items() if not isinstance(r, Exception)}
    if "SPY.US" not in px:
        raise RuntimeError("SPY daily data unavailable")
    spy = px["SPY.US"]
    asof = spy.index[-1]
    update_earnings(members)
    earn = {s: load_earnings(s) for s in members}
    sect = {s: (r if isinstance(r, dict) else {"sector": None, "industry": None, "etf": None})
            for s, r in pmap(sector_of, members, "sectors").items()}
    feats, symbol_freshness = [], []
    for s in members:
        result = res.get(s)
        local_file = STORE / "px" / f"{s}.pkl"
        if isinstance(result, Exception) or s not in px:
            symbol_freshness.append({"symbol": s, "source": None, "file_loaded": local_file.exists(),
                                     "session_date": None, "timestamp": None, "valid": False,
                                     "current_daily_bar": False, "score_eligible": False,
                                     "exclusion_reason": f"load_error:{type(result).__name__}:{str(result)[:160]}"})
            continue
        frame = px[s]
        session_date = str(frame.index[-1].date()) if len(frame) else None
        valid = bool(len(frame) and {"open", "high", "low", "close", "raw_close", "volume"} <= set(frame.columns))
        current = bool(valid and frame.index[-1] == asof)
        exclusion = None
        feature = None
        if not valid:
            exclusion = "invalid_or_empty_daily_frame"
        elif len(frame) < 260:
            exclusion = f"insufficient_history:{len(frame)}_sessions"
        elif not current:
            exclusion = f"daily_bar_older_than_reference:{session_date}<{asof.date()}"
        else:
            try:
                feature = mqs_features(frame, spy, earn[s], asof)
            except Exception as exc:
                exclusion = f"feature_error:{type(exc).__name__}:{str(exc)[:160]}"
            feature_issue = feature_exclusion_reason(feature)
            if feature_issue:
                exclusion = exclusion or feature_issue
                feature = None
        if feature is not None:
            feats.append({"symbol": s, **feature})
        symbol_freshness.append({"symbol": s, "source": frame.attrs.get("data_source") or "local_pickle_or_api",
                                 "file_loaded": local_file.exists(), "session_date": session_date,
                                 "timestamp": frame.attrs.get("source_updated_at") or (datetime.fromtimestamp(local_file.stat().st_mtime, tz=ET).isoformat(timespec="seconds") if local_file.exists() else None),
                                 "valid": valid, "current_daily_bar": current,
                                 "score_eligible": feature is not None, "exclusion_reason": exclusion})
    mq = score_mqs(pd.DataFrame(feats)) if feats else pd.DataFrame(columns=["symbol", "mqs", "mqs_rank"])
    try:
        journal.log_mqs(str(asof.date()), mq)
    except Exception as e:
        print(f"[warn] mqs history: {e}", file=sys.stderr)
    breadth = shared_logic.market_breadth(feats, "above50", "above200")
    scored = set(mq["symbol"])
    missing = [s for s in members if s not in scored]
    bar_dates = [d.index[-1] for s, d in px.items() if s in members and len(d)]
    files_loaded = sum(bool(x["file_loaded"]) for x in symbol_freshness)
    current_bars = sum(bool(x["current_daily_bar"]) for x in symbol_freshness)
    score_eligible = sum(bool(x["score_eligible"]) for x in symbol_freshness)
    exclusion_counts = {}
    for x in symbol_freshness:
        if x["exclusion_reason"]:
            key = x["exclusion_reason"].split(":", 1)[0]
            exclusion_counts[key] = exclusion_counts.get(key, 0) + 1
    coverage = {"universe_expected": len(members), "files_loaded": files_loaded,
                "daily_price_loaded": sum(s in px for s in members), "current_daily_bar": current_bars,
                "score_eligible": score_eligible, "mqs_eligible": len(mq),
                "file_coverage_pct": round(100 * files_loaded / len(members), 1) if members else 100.0,
                "current_daily_bar_pct": round(100 * current_bars / len(members), 1) if members else 100.0,
                "score_eligible_pct": round(100 * score_eligible / len(members), 1) if members else 100.0,
                "daily_price_pct": round(100 * sum(s in px for s in members) / len(members), 1) if members else 100.0,
                "mqs_coverage_pct": round(100 * len(mq) / len(members), 1) if members else 100.0,
                "daily_bar_oldest": str(min(bar_dates).date()) if bar_dates else None,
                "daily_bar_newest": str(max(bar_dates).date()) if bar_dates else None,
                "reference_session": str(asof.date()), "exclusion_counts": exclusion_counts,
                "holiday_calendar_checked": False}
    return {"asof": asof, "year": yr, "names": names, "px": px, "earn": earn, "sector": sect,
            "mqs": mq, "breadth": breadth, "missing": missing, "coverage": coverage,
            "symbol_freshness": symbol_freshness}


# ----------------------------- TAGS / PLAN / PRIORITY -----------------------
def analyse(sym, df, spy, earn, asof, frac):
    if df is None or len(df) < 260 or df.index[-1] != asof:
        return None
    c, h, l, v = df["close"], df["high"], df["low"], df["volume"]
    sc = spy["close"].reindex(df.index).ffill()
    k = df["raw_close"].iloc[-1] / c.iloc[-1]                        # adjusted -> raw
    sma20, sma50, sma200 = (c.rolling(n).mean().iloc[-1] for n in (20, 50, 200))
    prior_hi = c.iloc[-252:-1].max()
    newhigh = c > c.shift(1).rolling(251).max()
    fresh = bool(newhigh.iloc[-1] and newhigh.iloc[-21:-1].sum() == 0)
    a = atr14(df).iloc[-1]
    avgv = v.iloc[-21:-1].mean()
    rv = float(v.iloc[-1] / frac / avgv) if avgv > 0 else np.nan
    r2 = float(rsi(c, 2).iloc[-1])
    chg = c.iloc[-1] / c.iloc[-2] - 1
    nd, dte = next_earnings(earn, asof)
    earn_gap = False
    past = earn[earn["report_date"] <= asof]
    if len(past):
        r = past.iloc[-1]
        pos = df.index.searchsorted(r["report_date"], side="right" if r["bam"].startswith("after") else "left")
        if r["bam"][:5] in ("after", "befor") and 0 < pos < len(df) and len(df) - 1 - pos <= 2:
            sp = sc.iloc[pos] / sc.iloc[pos - 1] - 1
            earn_gap = (df["open"].iloc[pos] / c.iloc[pos - 1] - 1 >= 0.02
                        and c.iloc[pos] / c.iloc[pos - 1] - 1 - sp >= 0.03)
    tags = []
    if fresh and c.iloc[-1] > sma50:
        tags.append("BREAKOUT")
    elif c.iloc[-1] >= 0.97 * max(prior_hi, c.iloc[-1]) and c.iloc[-1] > sma50 and c.iloc[-1] > sma200:
        tags.append("NEAR_HIGH")
    if earn_gap:
        tags.append("EARN_GAP")
    if c.iloc[-1] > sma200 and r2 < 10:
        tags.append("PULLBACK")
    if rv >= 2 and chg > 0:
        tags.append("VOL_SURGE")
    return {"symbol": sym, "close": float(df["raw_close"].iloc[-1]),
            "low_raw": float(l.iloc[-1] * k), "high_raw": float(h.iloc[-1] * k),
            "chg_1d": float(chg),
            "ret_21d": float(c.iloc[-1] / c.iloc[-22] - 1),
            "rs63": float((c.iloc[-1] / c.iloc[-64] - 1) - (sc.iloc[-1] / sc.iloc[-64] - 1)),
            "dist_hi": float(c.iloc[-1] / max(prior_hi, c.iloc[-1]) - 1),
            "hi_raw": float(prior_hi * k), "low10_raw": float(l.iloc[-11:-1].min() * k),
            "sma20_raw": float(sma20 * k), "atr_raw": float(a * k), "rvol": rv, "rsi2": r2,
            "next_earnings": nd, "days_to_earnings": dte, "tags": tags,
            "spark": [round(float(x), 2) for x in c.iloc[-60:]]}


def trade_plan(r, cfg):
    return shared_logic.trade_plan(r, cfg)


def priority(r, regime_label):
    t = set(r["tags"])
    if not t:
        return None, []
    why = []
    if {"BREAKOUT", "VOL_SURGE"} <= t or {"EARN_GAP", "VOL_SURGE"} <= t:
        p = "HIGH"; why.append("breakout/earnings gap + volume")
    elif "BREAKOUT" in t or "EARN_GAP" in t or {"NEAR_HIGH", "VOL_SURGE"} <= t:
        p = "MEDIUM"; why.append("single strong setup")
    else:
        p = "LOW"; why.append("context tag only")
    order = ["HIGH", "MEDIUM", "LOW"]
    downs = []
    if regime_label in ("DEFENSIVE", "RISK-OFF"):
        downs.append(f"regime {regime_label}")
    if r["days_to_earnings"] is not None and r["days_to_earnings"] <= EARN_WARN_DAYS:
        downs.append(f"earnings in {shared_logic.session_count(r['days_to_earnings'])}")
    # v2.1: R:R is information-only. 2xATR target vs 10-day-low stop made almost every
    # setup < 1.5, so it no longer downgrades priority.
    i = min(order.index(p) + len(downs), 2)
    return order[i], why + [f"downgraded: {d}" for d in downs]


def position_review_status(session_low, stop, held_sessions, live, valuation_available=True):
    if not valuation_available:
        return "DATA REVIEW"
    if session_low is not None and float(session_low) <= float(stop):
        return "PROVISIONAL STOP INDICATION" if live else "HISTORICAL STOP INDICATION"
    return "TIME REVIEW" if int(held_sessions) >= TIME_EXIT_DAYS else "HOLD"


def regime(spy, qqq, breadth):
    return shared_logic.market_regime(spy, qqq, breadth)


# ----------------------------- 4. DATABASE ----------------------------------
_db_lock = threading.Lock()


def db():
    con = sqlite3.connect(DB_PATH, check_same_thread=False)
    con.execute("""CREATE TABLE IF NOT EXISTS watchlist(symbol TEXT PRIMARY KEY,
        status TEXT CHECK(status IN ('WATCH','REVIEW','IGNORE')), note TEXT DEFAULT '', updated_at TEXT)""")
    con.execute("""CREATE TABLE IF NOT EXISTS alerts(id INTEGER PRIMARY KEY AUTOINCREMENT, day TEXT,
        time_et TEXT, priority TEXT, type TEXT, symbol TEXT, detail TEXT, price REAL, stop REAL, regime TEXT)""")
    return con


def wl_get():
    with _db_lock:
        con = db()
        rows = con.execute("SELECT symbol,status,note,updated_at FROM watchlist").fetchall()
        con.close()
    return {s: {"status": st, "note": n or "", "updated": u} for s, st, n, u in rows}


def wl_set(symbol, status, note=None):
    with _db_lock:
        con = db()
        if status == "CLEAR":
            con.execute("DELETE FROM watchlist WHERE symbol=?", (symbol,))
        else:
            cur = con.execute("SELECT note FROM watchlist WHERE symbol=?", (symbol,)).fetchone()
            n = note if note is not None else (cur[0] if cur else "")
            con.execute("INSERT INTO watchlist(symbol,status,note,updated_at) VALUES(?,?,?,?) "
                        "ON CONFLICT(symbol) DO UPDATE SET status=excluded.status,note=excluded.note,"
                        "updated_at=excluded.updated_at", (symbol, status, n, f"{now_et():%Y-%m-%d %H:%M}"))
        con.commit(); con.close()


def alerts_add(rows):
    if not rows:
        return
    with _db_lock:
        con = db()
        con.executemany("INSERT INTO alerts(day,time_et,priority,type,symbol,detail,price,stop,regime) "
                        "VALUES(:day,:time_et,:priority,:type,:symbol,:detail,:price,:stop,:regime)", rows)
        con.commit(); con.close()


def alerts_get(day=None, limit=300):
    with _db_lock:
        con = db()
        q = "SELECT day,time_et,priority,type,symbol,detail,price,stop,regime FROM alerts"
        rows = con.execute(q + (" WHERE day=?" if day else "") + " ORDER BY id DESC LIMIT ?",
                           ((day, limit) if day else (limit,))).fetchall()
        con.close()
    cols = ["day", "time_et", "priority", "type", "symbol", "detail", "price", "stop", "regime"]
    return [dict(zip(cols, r)) for r in rows]


def load_positions():
    """v3: open paper trades from SQLite (positions.csv is imported once at startup)."""
    return journal.open_trades()


def load_positions_csv_legacy():
    if not POSITIONS.exists():
        return []
    p = pd.read_csv(POSITIONS)
    if not {"symbol", "entry_date", "entry_price", "shares"} <= set(p.columns):
        print("[warn] positions.csv needs symbol,entry_date,entry_price,shares[,stop]", file=sys.stderr)
        return []
    p["symbol"] = p["symbol"].astype(str).str.upper().map(lambda s: s if "." in s else s + ".US")
    return p.to_dict("records")


def process_paper_ledger(cfg, ctx):
    """Apply fills only from explicit evidence.

    Delayed live quotes never auto-fill an order or stop. Planned entries and protective
    stops are modeled from completed raw daily bars. Buy-stop entries use the worse of
    trigger/open on a gap; long stops use the worse of stop/open on a gap down.
    """
    events, asof = [], pd.Timestamp(ctx["asof"]).normalize()

    def raw_bars(symbol):
        d = pd.read_pickle(STORE / "px" / f"{symbol}.pkl").copy()
        d["date"] = pd.to_datetime(d["date"])
        return d.sort_values("date").drop_duplicates("date")

    try:
        spy_raw = raw_bars("SPY.US").set_index("date")
    except Exception:
        spy_raw = pd.DataFrame()

    def spy_at(day):
        try:
            return float(spy_raw.loc[pd.Timestamp(day), "close"])
        except Exception:
            return None

    for order in journal.planned_orders():
        try:
            if (order.get("intent_mode") or reliability.LIVE_INTENT) != reliability.LIVE_INTENT:
                events.append(f"order {order['id']} excluded: historical simulation is not processed by the live paper ledger")
                continue
            bars = raw_bars(order["symbol"])
            first_eligible = pd.Timestamp(order.get("first_eligible_session") or
                                          reliability.next_weekday(pd.Timestamp(order["planned_date"]).date()))
            bars = bars[(bars["date"] >= first_eligible) & (bars["date"] <= asof)]
            for bar in bars.itertuples(index=False):
                model = reliability.model_entry_fill(
                    order["order_type"], order["planned_entry"], order["planned_shares"],
                    bar.open, bar.high, bar.low, slippage_bps=order["slippage_bps"],
                    commission_per_share=order["commission_per_share"], min_commission=order["min_commission"])
                if model is None:
                    continue
                day = str(pd.Timestamp(bar.date).date())
                tid = journal.fill_order(order["id"], model["base_price"], day,
                                         "MODEL_COMPLETED_DAILY_BAR", None, spy_at(bar.date),
                                         now_et().date(), now_et().isoformat(timespec="seconds"), apply_slippage=True,
                                         account=cfg.account, risk_pct=cfg.risk)
                events.append(f"order {order['id']} filled as trade {tid} on completed bar {day}")
                break
        except Exception as e:
            events.append(f"order {order['id']} evaluation error: {type(e).__name__}: {e}")

    for trade in journal.open_trades():
        try:
            # Preserve pre-patch/manual positions: only positions created from a v3.3.1
            # planned order opt into completed-bar automatic stop modeling.
            if trade.get("order_id") is None:
                continue
            bars = raw_bars(trade["symbol"])
            eligible = pd.Timestamp(trade.get("stop_eligible_date") or trade["entry_date"])
            last_eval = trade.get("last_evaluated_date")
            bars = bars[(bars["date"] >= eligible) & (bars["date"] <= asof)]
            if last_eval:
                bars = bars[bars["date"] > pd.Timestamp(last_eval)]
            last_checked = None
            for bar in bars.itertuples(index=False):
                last_checked = str(pd.Timestamp(bar.date).date())
                model = reliability.model_stop_fill(
                    trade["stop"], trade["shares"], bar.open, bar.low,
                    slippage_bps=float(trade.get("slippage_bps") if trade.get("slippage_bps") is not None else cfg.slippage_bps),
                    commission_per_share=float(trade.get("commission_per_share") if trade.get("commission_per_share") is not None else cfg.commission_per_share),
                    min_commission=float(trade.get("min_commission") if trade.get("min_commission") is not None else cfg.min_commission))
                if model is not None:
                    journal.close_trade_modeled_stop(trade["id"], model, last_checked, spy_at(bar.date),
                                                     now_et().date(), now_et().isoformat(timespec="seconds"))
                    events.append(f"trade {trade['id']} stop filled on completed bar {last_checked}"
                                  + (" after gap-through" if model["gap_through"] else ""))
                    break
            else:
                if last_checked:
                    journal.mark_trade_evaluated(trade["id"], last_checked)
        except Exception as e:
            events.append(f"trade {trade['id']} stop evaluation error: {type(e).__name__}: {e}")
    return events


# ----------------------------- POLL -----------------------------------------
_poll_lock = threading.Lock()


def contextualize_quote_exclusions(quote_freshness, staleness_context):
    """Distinguish expected closed-session quote age from actionable stale data."""
    if staleness_context == "EXPECTED_CLOSED_SESSION_AGE":
        for item in (quote_freshness or {}).get("symbols") or []:
            if item.get("exclusion_reason") == "stale_quote":
                item["raw_exclusion_reason"] = "stale_quote"
                item["exclusion_reason"] = "expected_closed_session_age"
    return quote_freshness


def poll(cfg):
    with _poll_lock:
        t0 = time.perf_counter()
        try:
            return _poll(cfg)
        finally:
            STATUS["last_poll_secs"] = round(time.perf_counter() - t0, 1)
            if not OFFLINE:
                apimeter.refresh_balance(_get)


def _poll(cfg):
    t = now_et()
    today = pd.Timestamp(t.date())
    ctx = get_context(cfg.universe)
    ledger_events = process_paper_ledger(cfg, ctx)
    mq = ctx["mqs"]
    top = list(mq["symbol"].head(TOP_N))
    wl = wl_get()
    watch = [s for s, v in wl.items() if v["status"] in ("WATCH", "REVIEW")]
    positions = load_positions()
    cand = list(dict.fromkeys(top + watch + [p["symbol"] for p in positions]))
    extra = [s for s in cand if s not in ctx["px"]]
    for s, r in pmap(lambda s: adjusted(update_prices(s)), extra, "extra prices").items():
        if not isinstance(r, Exception):
            ctx["px"][s] = r
    if extra:
        update_earnings(extra)
        for s in extra:
            ctx["earn"][s] = load_earnings(s)
            ctx["sector"].setdefault(s, sector_of(s))
    etfs = [f"{e}.US" for e in SECTOR_ETFS]
    requested_quotes = list(dict.fromkeys(list(INDEXES) + etfs + cand))
    quotes, err = {}, None
    if OFFLINE:
        err = "offline mode: no quote refresh attempted"
    else:
        try:
            quotes = fetch_live(requested_quotes)
        except Exception as e:
            # Never replace the last successful snapshot with an empty/closed-looking one.
            raise RuntimeError(f"live quote refresh failed; retained last successful snapshot: {type(e).__name__}: {e}") from e
    qfresh = reliability.quote_freshness(
        quotes, requested_quotes, t, quote_time,
        expected_delay_minutes=cfg.quote_delay_min,
        stale_after_minutes=cfg.quote_stale_min)
    qdt = quote_time(quotes.get("SPY.US", {}))
    if not OFFLINE and qdt is None:
        raise RuntimeError("SPY quote timestamp missing; retained last successful snapshot")
    live = qdt is not None and qdt.date() == t.date()
    final = live and (qdt.hour * 60 + qdt.minute >= 960 or t.hour * 60 + t.minute >= 980)
    frac = session_fraction(qdt) if live else 1.0
    asof = today if live else ctx["asof"]

    quote_meta = {x["symbol"]: x for x in qfresh.get("symbols", [])}
    if live:
        for symbol, meta in quote_meta.items():
            if meta.get("session_date") != str(today.date()):
                meta["valid"] = False
                meta["exclusion_reason"] = (f"quote_session_mismatch:{meta.get('session_date')}!={today.date()}"
                                            if meta.get("session_date") else meta.get("exclusion_reason") or "missing_quote_session")
    qfresh["valid_for_session"] = sum(bool(x.get("valid")) for x in quote_meta.values())
    qfresh["valid_for_session_pct"] = (round(100 * qfresh["valid_for_session"] / len(quote_meta), 1)
                                         if quote_meta else 100.0)

    def frame(s):
        d = ctx["px"].get(s)
        if d is None:
            return None
        if not live:
            return d
        if not quote_meta.get(s, {}).get("valid"):
            return None
        return provisional(d, quotes[s], today) if s in quotes else None

    fr = {s: frame(s) for s in list(INDEXES) + etfs + cand}
    spy = fr["SPY.US"]
    if spy is None:
        raise RuntimeError("SPY frame unavailable")
    reg = regime(spy, fr.get("QQQ.US"), ctx["breadth"])
    idx = []
    for s, nm in INDEXES.items():
        d = fr.get(s)
        if d is not None:
            c = d["close"]
            idx.append({"symbol": s.replace(".US", ""), "name": nm, "last": float(d["raw_close"].iloc[-1]),
                        "chg": float(c.iloc[-1] / c.iloc[-2] - 1),
                        "a50": bool(c.iloc[-1] > c.rolling(50).mean().iloc[-1]),
                        "a200": bool(c.iloc[-1] > c.rolling(200).mean().iloc[-1])})
    sc = spy["close"]
    top_set = set(top)
    sectors = []
    for e, nm in SECTOR_ETFS.items():
        d = fr.get(f"{e}.US")
        if d is None or len(d) < 70:
            continue
        c = d["close"].reindex(sc.index).ffill() if len(d) else d["close"]
        sectors.append({"etf": e, "name": nm, "chg": float(c.iloc[-1] / c.iloc[-2] - 1),
                        "r21": float(c.iloc[-1] / c.iloc[-22] - 1),
                        "rs63": float((c.iloc[-1] / c.iloc[-64] - 1) - (sc.iloc[-1] / sc.iloc[-64] - 1)),
                        "n_top": sum(1 for s in top if (ctx["sector"].get(s) or {}).get("etf") == e)})
    sec_chg = {x["etf"]: x["chg"] for x in sectors}
    mq_idx = mq.set_index("symbol")
    rows = []
    for s in cand:
        r = analyse(s, fr.get(s), spy, ctx["earn"].get(s, load_earnings(s)), asof, frac)
        if not r:
            continue
        completed = ctx["px"].get(s)
        qmeta = quote_meta.get(s) or {}
        qrow = quotes.get(s) or {}
        r.update(valuation_provenance(completed, qrow, qmeta, live))
        sec = ctx["sector"].get(s) or {}
        r.update(name=ctx["names"].get(s, ""), sector=sec.get("sector") or "Unknown", etf=sec.get("etf"),
                 sector_chg=sec_chg.get(sec.get("etf")), in_top=s in top_set)
        if s in mq_idx.index:
            m = mq_idx.loc[s]
            r.update(mqs=float(m["mqs"]), mqs_rank=int(m["mqs_rank"]), reason=m["reason"],
                     mqs_base=float(m["mqs_base"]), earnings_adjustment=float(m["earnings_adjustment"]),
                     score_version=m["score_version"],
                     comps={k: round(float(m[f"p_{k}"]) * 100) for k in MQS_WEIGHTS},
                     contributions={k: round(float(m[f"c_{k}"]), 2) for k in MQS_WEIGHTS})
        else:
            r.update(mqs=None, mqs_rank=None, mqs_base=None, earnings_adjustment=None, score_version=None,
                     reason="not in this year's universe", comps={}, contributions={})
        r["plan"] = trade_plan(r, cfg)
        r["priority"], r["prio_why"] = priority(r, reg["label"])
        rows.append(r)
    rows.sort(key=lambda r: (not r["in_top"], r["mqs_rank"] or 999))
    analysed = {r["symbol"] for r in rows}

    def analysis_exclusion(symbol):
        if live and not (quote_meta.get(symbol) or {}).get("valid"):
            return (quote_meta.get(symbol) or {}).get("exclusion_reason") or "invalid_quote"
        frame_ = ctx["px"].get(symbol)
        if frame_ is None or not len(frame_):
            return "daily_price_unavailable"
        if len(frame_) < 260:
            return f"insufficient_history:{len(frame_)}_sessions"
        if not live and frame_.index[-1] != asof:
            return f"daily_bar_older_than_reference:{frame_.index[-1].date()}<{asof.date()}"
        return "analysis_requirements_not_met"

    analysis_exclusions = [{"symbol": s, "exclusion_reason": analysis_exclusion(s)}
                           for s in cand if s not in analysed]
    # positions / exits
    pos_rows = []
    for p in positions:
        s = p["symbol"]
        r = next((x for x in rows if x["symbol"] == s), None)
        stop = float(p["stop"])
        held = int(np.busday_count(pd.Timestamp(p["entry_date"]).date(), asof.date()))
        ep, init = float(p["entry_price"]), float(p["initial_stop"])
        if r is None:
            reason = analysis_exclusion(s)
            met = journal.trade_metrics(p, None)
            pos_rows.append({"id": p["id"], "symbol": s, "entry": ep, "shares": float(p["shares"]), "last": None,
                          "valuation_basis": "UNAVAILABLE", "valuation_timestamp": None,
                          "valuation_session_date": None, "valuation_exclusion_reason": reason,
                          "session_low": None,
                          "stop": stop, "held": held, "status": "DATA REVIEW", "tags": p.get("tags") or "",
                          "pnl": met["pnl"], "r_now": met["r"], "planned_r": met["planned_r"],
                          "modeled_costs": met["modeled_costs"], "paid_costs": met.get("paid_costs"),
                          "estimated_costs": met.get("estimated_costs"), "net_r_denominator": met.get("net_r_denominator")})
            continue
        status = position_review_status(r["low_raw"], stop, held, live)
        met = journal.trade_metrics(p, r["close"])
        pos_rows.append({"id": p["id"], "symbol": s, "entry": ep, "shares": float(p["shares"]), "last": r["close"],
                         "valuation_basis": r["price_basis"], "valuation_timestamp": r["price_timestamp"],
                         "valuation_session_date": r["price_session_date"], "valuation_exclusion_reason": None,
                         "session_low": r["low_raw"],
                         "stop": stop, "held": held, "status": status, "tags": p.get("tags") or "",
                         "pnl": met["pnl"], "r_now": met["r"], "planned_r": met["planned_r"],
                          "modeled_costs": met["modeled_costs"], "paid_costs": met.get("paid_costs"),
                          "estimated_costs": met.get("estimated_costs"), "net_r_denominator": met.get("net_r_denominator")})
    alerts = make_alerts(rows, pos_rows, reg, qdt, live, final, cfg, basis="DELAYED_LIVE_QUOTE") if live else []
    daily_reconciled = (not live and str(ctx["asof"].date()) == str(expected_last_session().date()))
    if daily_reconciled:
        alerts += make_daily_reconciliation_alerts(rows, reg, ctx["asof"], cfg)
    if daily_reconciled:
        try:
            journal.log_signals(str(ctx["asof"].date()), rows, reg["label"], "daily_reconciled")
        except Exception as e:
            print(f"[warn] signal log: {e}", file=sys.stderr)
    portfolio = journal.portfolio_summary(cfg.account, {r["symbol"]: r["close"] for r in rows})
    portfolio["valued_positions"] = sum(p["last"] is not None for p in pos_rows)
    portfolio["unvalued_positions"] = sum(p["last"] is None for p in pos_rows)
    minutes = t.hour * 60 + t.minute
    regular_session_expected = t.weekday() < 5 and 570 <= minutes < 960
    stale_context = ("UNEXPECTED_STALE_DURING_TRADING" if qfresh["is_stale"] and regular_session_expected else
                     "EXPECTED_CLOSED_SESSION_AGE" if qfresh["is_stale"] else "WITHIN_CONFIGURED_THRESHOLD")
    contextualize_quote_exclusions(qfresh, stale_context)
    freshness = {"snapshot_built_at": t.isoformat(timespec="seconds"), "daily_bar_asof": str(ctx["asof"].date()),
                 "quotes": qfresh, "coverage": {**ctx["coverage"], "analysis_candidates": len(cand),
                 "analysis_rows": len(rows), "analysis_coverage_pct": round(100 * len(rows) / len(cand), 1) if cand else 100.0},
                  "symbols": ctx.get("symbol_freshness", []), "analysis_exclusions": analysis_exclusions,
                 "refresh_error": None, "ledger_events": ledger_events,
                  "is_stale": bool(qfresh["is_stale"]), "staleness_context": stale_context,
                  "regular_session_expected": regular_session_expected,
                  "us_holiday_calendar_checked": False}
    valuation_basis = ("delayed_live_quote_provisional" if live else "completed_daily_close")
    snap = {"version": VERSION, "score_version": MQS_SCORE_VERSION,
            "built": f"{t:%Y-%m-%d %H:%M}", "built_at": t.isoformat(timespec="seconds"),
            "mode": "SESSION_END_PROVISIONAL" if final else "LIVE" if live else "CLOSED",
            "quote_time": f"{qdt:%Y-%m-%d %H:%M}" if live else None,
            "latest_delayed_quote_time": qfresh.get("newest_quote_at"), "valuation_basis": valuation_basis,
            "daily_reconciled": daily_reconciled, "asof": str(asof.date()),
            "daily_asof": str(ctx["asof"].date()), "regime": reg, "indexes": idx, "breadth": ctx["breadth"],
            "sectors": sectors, "rows": rows, "positions": pos_rows, "error": err,
            "freshness": freshness, "portfolio": portfolio,
            "settings": {"account": cfg.account, "risk": cfg.risk, "stop": cfg.stop, "max_pos": cfg.max_pos,
                         "slippage_bps": cfg.slippage_bps, "commission_per_share": cfg.commission_per_share,
                         "min_commission": cfg.min_commission},
            "missing": ctx["missing"][:10]}
    reliability.atomic_write_json(SNAP, snap)
    m = apimeter.snapshot()
    print(f"[{t:%H:%M} ET] API {m['requests']} req today, balance {m['balance'] if m['balance'] is not None else '?'}, "
          f"latency {m['lat_avg_ms'] or '-'} ms")
    print(f"[{t:%H:%M} ET] {snap['mode']} | quotes {snap['quote_time'] or '-'} | regime {reg['label']} | "
          f"{sum(1 for r in rows if r['tags'])} tagged | {len(alerts)} alerts")
    return snap


# ----------------------------- 2. ALERTS ------------------------------------
def make_alerts(rows, pos_rows, reg, qdt, live, final, cfg, basis="DELAYED_LIVE_QUOTE"):
    day = str(qdt.date())
    st = json.loads(STATE.read_text()) if STATE.exists() else {}
    if st.get("day") != day:
        st = {"day": day, "tags": {}, "exits": {}, "session_end_provisional": False,
              "daily_confirmed_date": st.get("daily_confirmed_date")}
    stamp = f"{qdt:%H:%M}"
    out = []

    def add(prio, typ, r, detail, price=None, stop=None):
        out.append({"day": day, "time_et": stamp, "priority": prio, "type": typ,
                    "symbol": r if isinstance(r, str) else r["symbol"].replace(".US", ""),
                    "detail": detail, "price": price, "stop": stop, "regime": reg["label"]})

    for r in rows:
        s = r["symbol"]
        prev, now = set(st["tags"].get(s, [])), set(r["tags"])
        pl = r["plan"]
        stop = pl.get("stop")
        for tag in sorted(now - prev):
            add(r["priority"] or "LOW", f"NEW {tag}", r,
                f"{' + '.join(r['tags'])} | last {r['close']:.2f} ({r['chg_1d'] * 100:+.1f}%) | "
                f"entry {pl['entry']:.2f} stop {stop or 0:.2f}"
                + (f" reward/risk to 2xATR objective {pl['rr']:.1f} (objective {pl.get('atr_objective', 0):.2f})" if pl.get("valid") else "") + ("" if final else " | provisional"),
                r["close"], stop)
        for tag in sorted(prev - now):
            if tag == "BREAKOUT":
                add("WARNING", "BREAKOUT FAILED", r, f"back below 52W high {r['hi_raw']:.2f} | last {r['close']:.2f}",
                    r["close"], stop)
            else:
                add("INFO", f"DROPPED {tag}", r, f"last {r['close']:.2f}", r["close"], stop)
        st["tags"][s] = sorted(now)
    for p in pos_rows:
        key = f"trade{p['id']}:{p['status']}"
        if p["status"] != "HOLD" and not st["exits"].get(key):
            indicated = "STOP INDICATION" in p["status"]
            add("WARNING" if indicated or p["status"] == "DATA REVIEW" else "EXIT", p["status"],
                p["symbol"].replace(".US", ""),
                (("delayed quote session low at/below stop; not a fill | " if indicated else "")
                 + (f"last {p['last']:.2f} " if p.get("last") is not None else "valuation unavailable ")
                 + f"stop {p['stop']:.2f} held {p['held']}d"
                 + (f" P&L {p['pnl']:+,.0f}" if p.get("pnl") is not None else "")
                 + (f" | {p['valuation_exclusion_reason']}" if p.get("valuation_exclusion_reason") else "")),
                p["last"], p["stop"])
            st["exits"][key] = True
    if final and not st.get("session_end_provisional"):
        for r in rows:
            if r["tags"]:
                add(r["priority"] or "LOW", "SESSION-END PROVISIONAL", r,
                    f"{' + '.join(r['tags'])} from delayed live quote {r['close']:.2f}; awaiting completed daily-bar reconciliation",
                    r["close"], r["plan"].get("stop"))
        st["session_end_provisional"] = True
    reliability.atomic_write_json(STATE, st)
    alerts_add(out)
    for a in sorted(out, key=lambda a: PRIO[a["priority"]]):
        print(f"  [{a['priority']:<7}] {a['time_et']} {a['type']:<16} {a['symbol']:<6} {a['detail']}")
    if cfg.webhook:
        send = [a for a in out if PRIO[a["priority"]] <= PRIO[cfg.webhook_min]]
        if send:
            try:
                requests.post(cfg.webhook, json={"source": "swing_cockpit", "alerts": send}, timeout=15)
            except requests.RequestException as e:
                print(f"[warn] webhook: {e}", file=sys.stderr)
    return out


def make_daily_reconciliation_alerts(rows, reg, daily_asof, cfg):
    """Confirm tags only from completed daily frames; never from delayed live bars."""
    day = str(pd.Timestamp(daily_asof).date())
    st = reliability.load_json(STATE, {}) or {}
    if st.get("daily_confirmed_date") == day:
        return []
    out = []
    for r in rows:
        if not r.get("tags"):
            continue
        out.append({"day": day, "time_et": "DAILY", "priority": r.get("priority") or "LOW",
                    "type": "CONFIRMED DAILY", "symbol": r["symbol"].replace(".US", ""),
                    "detail": f"{' + '.join(r['tags'])} reconciled to completed daily bar {day} at close {r['close']:.2f}",
                    "price": r["close"], "stop": (r.get("plan") or {}).get("stop"), "regime": reg["label"]})
    st["daily_confirmed_date"] = day
    reliability.atomic_write_json(STATE, st)
    alerts_add(out)
    if cfg.webhook:
        send = [a for a in out if PRIO[a["priority"]] <= PRIO[cfg.webhook_min]]
        if send:
            try:
                requests.post(cfg.webhook, json={"source": "swing_cockpit", "basis": "completed_daily_bar", "alerts": send}, timeout=15)
            except requests.RequestException as e:
                print(f"[warn] webhook: {e}", file=sys.stderr)
    return out


# ----------------------------- RENDER ---------------------------------------
NAV_SEARCH = "<form method='get' action='/stock' class='navq' style='margin:0'><input name='symbol' placeholder='Ticker &#8629;' aria-label='Open stock page' size='8' maxlength='15' style='padding:2px 6px'></form>"
SL = stockpage.slink
META_BAR = ("<div class='meta' id='ck-meta'>"
            "<span id='ck-clock' title='Market hours = regular session Mon-Fri 09:30-16:00 New York; US holidays are not checked'>"
            "New York --:--:-- &middot; Jakarta --:--:--</span>"
            "<span id='ck-api' title='Balance from Leeway (refreshed every 5 min). Requests = HTTP calls made by this cockpit today (UTC day), retries included.'>API: loading&hellip;</span>"
            "<span id='ck-lat' title='Server to Leeway: average of the last 50 requests (last request)'></span>"
            "<span id='ck-ping' title='Your browser to this dashboard and back (includes Cloudflare)'></span>"
            "<span id='ck-poll'></span></div>")
E = html.escape


def pct(x, d=1):
    return "" if x is None or (isinstance(x, float) and not np.isfinite(x)) else f"{x * 100:+.{d}f}%"


def spark(vals, w=90, h=24):
    if not vals or len(vals) < 2:
        return ""
    lo, hi = min(vals), max(vals)
    rg = (hi - lo) or 1
    pts = " ".join(f"{i * w / (len(vals) - 1):.1f},{h - (v - lo) / rg * h:.1f}" for i, v in enumerate(vals))
    col = "#16a34a" if vals[-1] >= vals[0] else "#dc2626"
    return (f'<svg width="{w}" height="{h}" viewBox="0 0 {w} {h}" aria-hidden="true">'
            f'<polyline fill="none" stroke="{col}" stroke-width="1.5" points="{pts}"/></svg>')


def cls(x):
    return "pos" if x is not None and x > 0 else "neg" if x is not None and x < 0 else ""


def badge(p):
    return f'<span class="pr pr-{p}" title="{p} review priority; not a recommendation">{p} review</span>' if p else '<span class="mut">-</span>'


def tags_html(t):
    return "".join(f'<span class="tag t-{x}" title="{E(TAG_INFO[x])}">{x}</span>' for x in t)


def alert_for_display(alert, reference_date=None):
    """Relabel legacy execution-like alert text without changing stored history."""
    a = dict(alert)
    typ = str(a.get("type") or "")
    historical = bool(reference_date and str(a.get("day") or "") < str(reference_date)[:10])
    legacy_execution_like = typ == "STOP INDICATION" or typ == "EXIT STOP" or typ.startswith("EXIT ")
    if typ == "CONFIRMED":
        a["type"] = "LEGACY PROVISIONAL CLOSE LABEL"
        a["detail"] = ("Legacy CONFIRMED label was not daily-bar reconciled and may have come from a delayed live frame; "
                       f"treat as provisional historical context. {a.get('detail') or ''}")
    if legacy_execution_like:
        base = str(a.get("symbol") or "").replace(".US", "")
        try:
            fills = [t for t in journal.trades_for(journal.norm_symbol(base))
                     if t.get("status") == "CLOSED" and t.get("exit_date") == a.get("day")]
        except Exception:
            fills = []
        ref = (f"Recorded fill reference: trade #{fills[0]['id']} {fills[0].get('exit_reason') or ''} "
               f"at {fills[0].get('exit_price'):.2f}." if fills else
               "Recorded fill reference: none linked; verify the paper journal.")
        prefix = "HISTORICAL" if historical else "LEGACY"
        a["type"] = f"{prefix} STOP INDICATION" if "STOP" in typ else f"{prefix} EXIT INDICATION"
        a["detail"] = f"Stored indication only, not an execution instruction. Original label: {typ}. {a.get('detail') or ''} {ref}"
    return a


CSS = """
#ck{--bg:#f6f7f9;--fg:#111827;--mut:#6b7280;--card:#fff;--bd:#e5e7eb;--hd:#1f3a5f;--soft:#eef2f7}
@media (prefers-color-scheme:dark){#ck{--bg:#0f172a;--fg:#e5e7eb;--mut:#94a3b8;--card:#111c33;--bd:#24324d;--hd:#93c5fd;--soft:#16233f}}
#ck{font-family:Segoe UI,Arial,sans-serif;background:var(--bg);color:var(--fg);padding:14px;min-height:100vh}
#ck h2{color:var(--hd);font-size:15px;margin:18px 0 8px}
#ck .mut,#ck .sub{color:var(--mut);font-size:11px}
#ck .pos{color:#16a34a}#ck .neg{color:#dc2626}
#ck .cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:10px}
#ck .card{background:var(--card);border:1px solid var(--bd);border-radius:8px;padding:10px 12px}
#ck .big{font-size:19px;font-weight:600}
#ck .lbl{font-size:11px;color:var(--mut);text-transform:uppercase;letter-spacing:.03em}
#ck .banner{background:#fef3c7;color:#78350f;border:1px solid #f59e0b;padding:7px 11px;border-radius:6px;font-size:12px;margin:8px 0}
#ck .err{background:#fee2e2;color:#991b1b;border-color:#ef4444}
#ck .wrap{overflow-x:auto;background:var(--card);border:1px solid var(--bd);border-radius:8px}
#ck table{border-collapse:collapse;width:100%;font-size:12.5px}
#ck th{text-align:left;padding:6px;border-bottom:2px solid var(--bd);white-space:nowrap;cursor:pointer;background:var(--card)}
#ck td{padding:5px 6px;border-bottom:1px solid var(--bd);white-space:nowrap;vertical-align:middle}
#ck tr.plan td{background:var(--soft);white-space:normal}
#ck .tag{display:inline-block;font-size:10px;font-weight:600;padding:2px 6px;border-radius:10px;margin:1px;color:#fff}
#ck .t-BREAKOUT{background:#2563eb}#ck .t-NEAR_HIGH{background:#0891b2}#ck .t-EARN_GAP{background:#7c3aed}
#ck .t-PULLBACK{background:#d97706}#ck .t-VOL_SURGE{background:#db2777}
#ck .pr{display:inline-block;font-size:10px;font-weight:700;padding:2px 7px;border-radius:4px;color:#fff}
#ck .pr-EXIT{background:#111827}#ck .pr-HIGH{background:#dc2626}#ck .pr-WARNING{background:#ea580c}
#ck .pr-MEDIUM{background:#ca8a04}#ck .pr-LOW{background:#64748b}#ck .pr-INFO{background:#94a3b8}
#ck .rr-g{color:#16a34a;font-weight:600}#ck .rr-a{color:#ca8a04;font-weight:600}#ck .rr-r{color:#dc2626;font-weight:600}
#ck .warn{background:#fee2e2;color:#991b1b}
#ck .wl{display:inline-block;font-size:10px;font-weight:600;padding:1px 6px;border-radius:4px;border:1px solid var(--bd)}
#ck .wl-WATCH{background:#dbeafe;color:#1e3a8a}#ck .wl-REVIEW{background:#ede9fe;color:#5b21b6}#ck .wl-IGNORE{background:#f3f4f6;color:#6b7280}
#ck button,#ck select,#ck input{font:inherit;font-size:12px;padding:4px 8px;border:1px solid var(--bd);background:var(--card);color:var(--fg);border-radius:6px;cursor:pointer}
#ck button.sm{padding:2px 6px;font-size:11px}
#ck button:focus-visible,#ck select:focus-visible,#ck input:focus-visible{outline:2px solid #2563eb;outline-offset:1px}
#ck button.on{background:var(--hd);color:var(--bg)}
#ck .bar{display:flex;flex-wrap:wrap;gap:6px;align-items:center;margin:6px 0}
#ck .opp{display:grid;grid-template-columns:repeat(auto-fit,minmax(250px,1fr));gap:10px}
#ck .heat{display:grid;grid-template-columns:repeat(auto-fit,minmax(135px,1fr));gap:8px}
#ck .tile{border-radius:8px;padding:8px;border:1px solid var(--bd);cursor:pointer;text-align:left;width:100%}
#ck .grid2{display:grid;grid-template-columns:repeat(auto-fit,minmax(360px,1fr));gap:12px}
#ck .kv{display:grid;grid-template-columns:auto 1fr;gap:2px 10px;font-size:12px}
#ck .nav{display:flex;flex-wrap:wrap;gap:12px;align-items:center;background:#1f3a5f;color:#fff;padding:8px 12px;border-radius:8px}
#ck .nav a{color:#fff}
#ck a.sl{color:inherit;text-decoration:none;border-bottom:1px dotted var(--mut)} #ck a.sl:hover{color:#2563eb}
#ck .meta{display:flex;flex-wrap:wrap;gap:6px 16px;font-size:12px;padding:6px 12px;margin-top:6px;border:1px solid var(--bd);
 border-radius:8px;background:var(--card);font-variant-numeric:tabular-nums}
#ck .meta b{font-weight:600}#ck .ok{color:#16a34a}#ck .mid{color:#ca8a04}#ck .bad{color:#dc2626}
"""

JS = r"""
(function(){
 var R=document.getElementById('ck'); if(!R) return;
 var H={'Content-Type':'application/json','X-Cockpit':'1'};
 var msg=R.querySelector('#ck-msg'), tb=R.querySelector('#ck-tbl tbody');
 var st={prio:'ALL',sector:'ALL',q:'',ign:false}, busy=false, ver=R.getAttribute('data-ver');
 function done(j){ if(j.ok){location.reload();} else { say('Error: '+(j.error||'failed')); window.alert('Error: '+(j.error||'failed')); } }
 function vals(box){var o={}; box.querySelectorAll('input,select').forEach(function(i){ if(i.name) o[i.name]=i.value; }); return o;}
 function say(t){if(msg)msg.textContent=t;}
 function post(url,body){return fetch(url,{method:'POST',headers:H,body:JSON.stringify(body||{}),credentials:'same-origin'})
   .then(function(r){return r.json().catch(function(){return {ok:false,error:'HTTP '+r.status};});});}
 function apply(){ if(!tb) return; var n=0;
  Array.prototype.forEach.call(tb.querySelectorAll('tr.main'),function(r){
   var p=r.getAttribute('data-prio'),s=r.getAttribute('data-sector'),w=r.getAttribute('data-wl'),sym=r.getAttribute('data-sym');
   var ok=(st.prio==='ALL'||(st.prio==='TAGGED'?p!=='':p===st.prio))&&(st.sector==='ALL'||s===st.sector)
     &&(st.ign||w!=='IGNORE')&&(!st.q||sym.indexOf(st.q)>=0);
   r.hidden=!ok; var pl=document.getElementById('plan-'+sym); if(pl&&!ok) pl.hidden=true; if(ok)n++;});
  var c=R.querySelector('#ck-count'); if(c) c.textContent=n+' shown';}
 R.addEventListener('click',function(e){
  var b=e.target.closest('button'); if(!b||!R.contains(b)) return;
  if(b.dataset.wl){ var body={symbol:b.dataset.sym,status:b.dataset.wl};
    if(b.dataset.wl==='NOTE'){var t=window.prompt('Note for '+b.dataset.sym+' (max 200 chars):',b.dataset.note||'');
      if(t===null) return; body={symbol:b.dataset.sym,status:'NOTE',note:t.slice(0,200)};}
    say('Saving...'); post('/api/watchlist',body).then(function(j){ if(j.ok){location.reload();} else say('Error: '+(j.error||'failed'));}); return;}
  if(b.dataset.plan){var pl=document.getElementById('plan-'+b.dataset.plan); if(pl){pl.hidden=!pl.hidden; b.setAttribute('aria-expanded',String(!pl.hidden)); busy=!pl.hidden||busy;} return;}
  if(b.dataset.prio){st.prio=b.dataset.prio; R.querySelectorAll('button[data-prio]').forEach(function(x){x.classList.toggle('on',x===b);}); apply(); return;}
  if(b.dataset.sector){st.sector=(st.sector===b.dataset.sector)?'ALL':b.dataset.sector;
    var lab=R.querySelector('#ck-secf'); if(lab) lab.textContent=st.sector==='ALL'?'':'Sector filter: '+st.sector+' (click tile again to clear)'; apply();
    var t=R.querySelector('#ck-tbl'); if(t) t.scrollIntoView({behavior:'smooth'}); return;}
   if(b.dataset.buy){ var box=R.querySelector('[data-buyrow="'+b.dataset.buy+'"]'); if(!box) return;
    var v=vals(box); v.symbol=b.dataset.buy;
     if(!window.confirm('Create PLANNED order '+v.symbol+': '+v.shares+' @ '+v.entry_price+', stop '+v.stop+'? This is not a fill.')) return;
     say('Saving plan...'); post('/api/orders/plan',v).then(done); return;}
   if(b.dataset.fillid){var px=window.prompt('Observed price for explicit paper fill of '+b.dataset.sym+':',b.dataset.entry||'');
     if(px===null)return; var qt=window.prompt('Required observation timestamp (ISO-8601 with timezone). It must not predate order creation:',new Date().toISOString());
     if(qt===null||!qt.trim()){window.alert('Observation timestamp is required to prevent retrospective fills.');return;}
     post('/api/orders/'+b.dataset.fillid+'/fill',{observed_price:px,fill_source:'DELAYED_QUOTE_MANUAL',fill_quote_time:qt.trim()}).then(done); return;}
   if(b.dataset.cancelid){if(!window.confirm('Cancel planned order #'+b.dataset.cancelid+'?'))return;
     post('/api/orders/'+b.dataset.cancelid+'/cancel',{}).then(done); return;}
  if(b.dataset.closeid){ var sel=R.querySelector('#rs-'+b.dataset.closeid);
    var px=window.prompt('Exit price for '+b.dataset.sym+' (reason '+(sel?sel.value:'MANUAL')+'):',b.dataset.last||'');
    if(px===null) return; say('Closing...');
    post('/api/trades/'+b.dataset.closeid+'/close',{exit_price:px,exit_reason:sel?sel.value:'MANUAL'}).then(done); return;}
  if(b.dataset.stopid){ var ns=window.prompt('New stop:',b.dataset.cur||''); if(ns===null) return;
    post('/api/trades/'+b.dataset.stopid+'/stop',{stop:ns}).then(done); return;}
  if(b.dataset.delid){ if(!window.confirm('Delete closed trade #'+b.dataset.delid+'? This cannot be undone.')) return;
    post('/api/trades/'+b.dataset.delid+'/delete',{}).then(done); return;}
  if(b.dataset.refresh){ say('Running '+b.dataset.refresh+'... page reloads when done.'); busy=false;
    post('/api/refresh/'+b.dataset.refresh).then(function(j){ if(!j.ok) say('Error: '+(j.error||'failed'));}); return;}
 });
 var q=R.querySelector('#ck-q'); if(q) q.addEventListener('input',function(){st.q=q.value.trim().toUpperCase(); apply();});
 var ig=R.querySelector('#ck-ign'); if(ig) ig.addEventListener('change',function(){st.ign=ig.checked; apply();});
 var th=R.querySelectorAll('#ck-tbl thead th[data-k]');
 Array.prototype.forEach.call(th,function(h){var asc=false; h.addEventListener('click',function(){asc=!asc; var i=h.cellIndex;
  var rows=Array.prototype.slice.call(tb.querySelectorAll('tr.main'));
  rows.sort(function(a,b){var x=parseFloat(a.cells[i].getAttribute('data-v')),y=parseFloat(b.cells[i].getAttribute('data-v'));
   if(isNaN(x))x=-1e12; if(isNaN(y))y=-1e12; return asc?x-y:y-x;});
  rows.forEach(function(r){tb.appendChild(r); var pl=document.getElementById('plan-'+r.getAttribute('data-sym')); if(pl) tb.appendChild(pl);});});});
 var af=R.querySelector('#ck-add'); if(af) af.addEventListener('submit',function(e){ e.preventDefault();
   var v=vals(af); say('Saving...'); post('/api/trades/open',v).then(done);});
 apply();
 if(ver) setInterval(function(){ var a=document.activeElement; if(busy||a===q||(a&&a.closest&&a.closest('.buy'))) return;
  fetch('/api/version',{credentials:'same-origin'}).then(function(r){return r.json();}).then(function(j){
   if(j.version&&j.version!==ver) location.reload();}).catch(function(){});},30000);
})();
(function(){
 var M=document.getElementById('ck-meta'); if(!M) return;
 var C=M.querySelector('#ck-clock'),A=M.querySelector('#ck-api'),L=M.querySelector('#ck-lat'),P=M.querySelector('#ck-ping'),Q=M.querySelector('#ck-poll');
 var AT=A.title;
 var DAYS={Mon:1,Tue:2,Wed:3,Thu:4,Fri:5,Sat:6,Sun:0};
 function parts(d,tz){var o={};new Intl.DateTimeFormat('en-US',{timeZone:tz,weekday:'short',hour:'2-digit',minute:'2-digit',
   second:'2-digit',hour12:false,timeZoneName:'short'}).formatToParts(d).forEach(function(p){o[p.type]=p.value;});
   if(o.hour==='24')o.hour='00'; return o;}
 function hm(m){var d=Math.floor(m/1440),h=Math.floor(m%1440/60),r=m%60; return d?d+'d '+h+'h':(h?h+'h ':'')+r+'m';}
 function market(n){var wd=DAYS[n.weekday],m=(+n.hour)*60+(+n.minute);
   if(wd>=1&&wd<=5&&m>=570&&m<960) return ['ok','OPEN','closes in '+hm(960-m)];
   var until; if(wd>=1&&wd<=5&&m<570){until=570-m;} else { var add=1,w=(wd+1)%7; while(w===0||w===6){add++;w=(w+1)%7;}
     until=add*1440-m+570; }
   var lab=(wd>=1&&wd<=5&&m>=960&&m<1200)?'AFTER-HOURS':(wd>=1&&wd<=5&&m>=240&&m<570)?'PRE-MARKET':'CLOSED';
   return ['mid',lab,'opens in '+hm(until)];}
 function tick(){var d=new Date(),n=parts(d,'America/New_York'),j=parts(d,'Asia/Jakarta'),mk=market(n);
   C.innerHTML='New York <b>'+n.hour+':'+n.minute+':'+n.second+'</b> '+(n.timeZoneName||'')+
     ' &middot; Jakarta <b>'+j.hour+':'+j.minute+':'+j.second+'</b> WIB &middot; Market <b class="'+mk[0]+'">'+mk[1]+'</b> ('+mk[2]+')';}
 function fmt(x){return x===null||x===undefined?'?':Number(x).toLocaleString('en-US');}
 function cl(ms,g,y){return ms===null||ms===undefined?'':(ms<=g?'ok':ms<=y?'mid':'bad');}
 function meta(){ if(document.hidden) return; var t0=performance.now();
  fetch('/api/meta',{credentials:'same-origin',cache:'no-store'}).then(function(r){return r.json();}).then(function(j){
   var rtt=Math.round(performance.now()-t0), a=j.api||{};
   var age=a.balance_age_s===null||a.balance_age_s===undefined?'':' ('+Math.round(a.balance_age_s/60)+' min ago)';
    var fails=a.failed_requests||[], rec=a.error_reconciliation||{};
    var logged=Number(rec.logged_error_operations_today||0), unattributed=Number(rec.legacy_unattributed_attempt_errors_today||0);
    var errText=(logged?' <a class="bad" href="/errors">('+logged+' logged error operation'+(logged===1?'':'s')+' today)</a>':'')+
      (unattributed?' <span class="mid">('+unattributed+' legacy/unattributed failed attempt'+(unattributed===1?'':'s')+' today; no reconstructable detail)</span>':'');
    A.innerHTML='API balance <b>'+fmt(a.balance)+'</b>'+age+(a.used_today!==null&&a.used_today!==undefined?' &middot; used today <b>'+fmt(a.used_today)+'</b>':'')+
      ' &middot; requests today <b>'+fmt(a.requests)+'</b>'+errText;
    A.title='By endpoint: '+(Object.keys(a.by||{}).map(function(k){return k+' '+a.by[k];}).join(', ')||'none')+'. Logged attempt detail: '+
      (fails.map(function(f){return f.at_utc+' '+f.endpoint+' '+(f.status||'')+' '+f.error;}).join(' | ')||'none')+
      '. Reconciliation: '+fmt(rec.logged_failed_attempts_today||0)+' logged failed attempts; '+fmt(unattributed)+' legacy/unattributed. '+AT;
   L.innerHTML=a.lat_avg_ms===null?'Leeway latency -':'Leeway latency <b class="'+cl(a.lat_avg_ms,500,1500)+'">'+a.lat_avg_ms+' ms</b>'+
     (a.lat_last_ms!==null?' (last '+a.lat_last_ms+' ms)':'');
   P.innerHTML='Ping <b class="'+cl(rtt,150,500)+'">'+rtt+' ms</b>';
    var rt=j.runtime||{};
    Q.innerHTML=j.busy?'<b class="mid">Running: '+j.busy+'</b>':(rt.last_refresh_error?'<b class="bad">Refresh failed; stale snapshot retained</b>':
      (j.last_poll?'Last successful poll '+j.last_poll+(j.last_poll_secs!==null?' ('+j.last_poll_secs+' s)':''):''));
    Q.title=rt.last_refresh_error||'';
  }).catch(function(){ P.innerHTML='Ping <b class="bad">offline</b>'; });}
 tick(); setInterval(tick,1000); meta(); setInterval(meta,15000);
 document.addEventListener('visibilitychange',function(){ if(!document.hidden) meta(); });
})();
"""


def normalize_snapshot_valuation(snap):
    """Normalize old saved snapshots before rendering without changing persisted data.

    V3.3.4 can open a V3.3.3 snapshot that has a numeric completed-close value but no
    per-row provenance keys.  Infer only what the snapshot itself proves (CLOSED mode
    plus daily_asof); never infer a price for an actually missing valuation.
    """
    s = dict(snap)
    mode = s.get("mode")
    daily_asof = s.get("daily_asof")
    quote_time = s.get("quote_time")
    rows = []
    for original in s.get("rows") or []:
        row = dict(original)
        if row.get("price_basis") is None and row.get("close") is not None:
            if mode == "CLOSED" and daily_asof:
                row.update(price_basis="COMPLETED_DAILY_CLOSE", price_timestamp=None,
                           price_session_date=daily_asof, price_exclusion_reason=None)
            elif mode in ("LIVE", "SESSION_END_PROVISIONAL", "FINAL") and quote_time:
                row.update(price_basis="DELAYED_LIVE_QUOTE_PROVISIONAL", price_timestamp=quote_time,
                           price_session_date=str(quote_time)[:10], price_exclusion_reason=None)
        rows.append(row)
    s["rows"] = rows
    positions = []
    for original in s.get("positions") or []:
        row = dict(original)
        recognized = row.get("valuation_basis") in ("COMPLETED_DAILY_CLOSE", "DELAYED_LIVE_QUOTE_PROVISIONAL")
        if row.get("last") is not None:
            if not recognized and mode == "CLOSED" and daily_asof:
                row.update(valuation_basis="COMPLETED_DAILY_CLOSE", valuation_timestamp=None,
                           valuation_session_date=daily_asof, valuation_exclusion_reason=None)
            elif not recognized and mode in ("LIVE", "SESSION_END_PROVISIONAL", "FINAL") and quote_time:
                row.update(valuation_basis="DELAYED_LIVE_QUOTE_PROVISIONAL", valuation_timestamp=quote_time,
                           valuation_session_date=str(quote_time)[:10], valuation_exclusion_reason=None)
            elif not recognized:
                row["valuation_basis"] = "UNAVAILABLE"
                row["valuation_exclusion_reason"] = (row.get("valuation_exclusion_reason") or
                                                       "numeric price has no attributable source metadata")
                row["status"] = "DATA REVIEW"
        else:
            row["valuation_basis"] = "UNAVAILABLE"
            row["valuation_exclusion_reason"] = (row.get("valuation_exclusion_reason") or
                                                   "no completed close or valid delayed quote for symbol")
            row["status"] = "DATA REVIEW"
        positions.append(row)
    s["positions"] = positions
    portfolio = dict(s.get("portfolio") or {})
    valued = sum(row.get("last") is not None and row.get("valuation_basis") in
                 ("COMPLETED_DAILY_CLOSE", "DELAYED_LIVE_QUOTE_PROVISIONAL") for row in positions)
    portfolio["valued_positions"] = valued
    portfolio["unvalued_positions"] = len(positions) - valued
    s["portfolio"] = portfolio
    return s


def render(snap, wl, alerts_today, status):
    s = normalize_snapshot_valuation(snap)
    st = s["settings"]
    reg = s["regime"]
    mode = s["mode"]
    fresh = s.get("freshness") or {}
    qfresh = fresh.get("quotes") or {}
    coverage = fresh.get("coverage") or {}
    runtime = status.get("runtime") or {}
    mode_txt = {"LIVE": f"LIVE - PROVISIONAL &middot; delayed quote {s['quote_time']} ET",
                "SESSION_END_PROVISIONAL": f"SESSION END - PROVISIONAL &middot; delayed quote {s['quote_time']} ET; daily reconciliation pending",
                "FINAL": f"SESSION END - PROVISIONAL &middot; delayed quote {s.get('quote_time') or '-'} ET; daily reconciliation pending",
                "CLOSED": (f"MARKET CLOSED &middot; valuation uses completed daily close {s['daily_asof']} &middot; "
                           f"latest delayed quote timestamp {E(str(s.get('latest_delayed_quote_time') or 'n/a'))}")}[mode]
    reg_col = {"STRONG RISK-ON": "pos", "RISK-ON": "pos", "MIXED": "", "DEFENSIVE": "neg", "RISK-OFF": "neg"}[reg["label"]]
    checks = "".join(f"<div>{'&#10003;' if ok else '&#10007;'} {E(n)}</div>" for n, ok in reg["checks"])
    idx_cards = "".join(
        f"<div class='card'><div class='lbl'>{E(i['symbol'])} &middot; {E(i['name'])}</div>"
        f"<div class='big'>{i['last']:.2f} <span class='{cls(i['chg'])}' style='font-size:14px'>{pct(i['chg'])}</span></div>"
        f"<div class='sub'>{'above' if i['a50'] else 'below'} SMA50 &middot; {'above' if i['a200'] else 'below'} SMA200</div></div>"
        for i in s["indexes"])
    b = s["breadth"]
    head = (f"<div class='cards'><div class='card'><div class='lbl'>Market regime</div>"
            f"<div class='big {reg_col}'>{reg['label']}</div><div class='sub'>{reg['score']}/5 checks</div>"
            f"<div class='sub' style='margin-top:4px'>{checks}</div></div>{idx_cards}"
            f"<div class='card'><div class='lbl'>Breadth (prior close)</div><div class='big'>{b['above50']:.0f}% &gt; SMA50</div>"
            f"<div class='sub'>{b['above200']:.0f}% &gt; SMA200 &middot; {b['n']} stocks</div></div></div>")
    pf = s.get("portfolio") or journal.portfolio_summary(st["account"])
    freshness_cards = (f"<div class='cards' style='margin-top:10px'>"
        f"<div class='card'><div class='lbl'>Quote timestamp / delay</div><div class='big'>{E(qfresh.get('newest_quote_at') or s.get('quote_time') or 'n/a')}</div>"
        f"<div class='sub'>newest age {qfresh.get('newest_quote_age_min','-')} min; expected delay {qfresh.get('expected_delay_min','-')} min; stale after {qfresh.get('stale_after_min','-')} min; {E(str(fresh.get('staleness_context') or ''))}</div></div>"
        f"<div class='card'><div class='lbl'>Quote coverage</div><div class='big'>{qfresh.get('received','-')} / {qfresh.get('requested','-')}</div>"
        f"<div class='sub'>{qfresh.get('coverage_pct','-')}% received; {qfresh.get('valid_for_session','-')} valid for the selected session</div></div>"
        f"<div class='card'><div class='lbl'>Daily files loaded</div><div class='big'>{coverage.get('files_loaded',coverage.get('daily_price_loaded','-'))} / {coverage.get('universe_expected','-')}</div>"
        f"<div class='sub'>File presence/load only; not a freshness claim</div></div>"
        f"<div class='card'><div class='lbl'>Current daily bar</div><div class='big'>{coverage.get('current_daily_bar','-')} / {coverage.get('universe_expected','-')}</div>"
        f"<div class='sub'>Reference session {E(str(coverage.get('reference_session') or fresh.get('daily_bar_asof') or s.get('daily_asof')))}; oldest {E(str(coverage.get('daily_bar_oldest') or '-'))}</div></div>"
        f"<div class='card'><div class='lbl'>Score-eligible</div><div class='big'>{coverage.get('score_eligible',coverage.get('mqs_eligible','-'))} / {coverage.get('universe_expected','-')}</div>"
        f"<div class='sub'>{coverage.get('score_eligible_pct',coverage.get('mqs_coverage_pct','-'))}% eligible; exclusions {E(json.dumps(coverage.get('exclusion_counts') or {}, sort_keys=True))}</div></div>"
        f"<div class='card'><div class='lbl'>Cash / committed / risk</div><div class='big'>${pf.get('available_cash',0):,.0f} cash</div>"
        f"<div class='sub'>${pf.get('committed_capital',0):,.0f} committed; ${pf.get('portfolio_risk_with_costs',pf.get('portfolio_risk',0)):,.0f} stop risk incl. commissions; "
        f"${pf.get('portfolio_risk',0):,.0f} price-only; plans {pf.get('planned_orders',0)}; unvalued positions {pf.get('unvalued_positions',0)}</div></div></div>")
    quality_items = []
    for item in fresh.get("symbols") or []:
        if item.get("exclusion_reason"):
            quality_items.append(("Daily / MQS", item.get("symbol"), item.get("session_date") or item.get("timestamp"), item.get("exclusion_reason")))
    for item in qfresh.get("symbols") or []:
        if not item.get("valid"):
            quality_items.append(("Delayed quote", item.get("symbol"), item.get("timestamp"), item.get("exclusion_reason") or "invalid_quote"))
    for item in fresh.get("analysis_exclusions") or []:
        quality_items.append(("Analysis", item.get("symbol"), "-", item.get("exclusion_reason") or "excluded"))
    quality_rows = "".join(
        f"<tr><td>{E(str(area))}</td><td>{E(str(symbol or '-'))}</td><td>{E(str(stamp or '-'))}</td><td>{E(str(reason))}</td></tr>"
        for area, symbol, stamp, reason in quality_items)
    data_quality = (f"<details style='margin-top:10px'><summary><b>Per-symbol data exclusions ({len(quality_items)})</b></summary>"
                    f"<div class='wrap'><table><tr><th>Area</th><th>Symbol</th><th>Source date/time</th><th>Exclusion reason</th></tr>"
                    f"{quality_rows or '<tr><td colspan=4 class=mut>No per-symbol exclusions in this snapshot.</td></tr>'}</table></div></details>")
    rows = s["rows"]
    for r in rows:
        r["reason"] = str(r.get("reason") or "").replace("near 52W high", "high relative proximity rank")
        r["wl"] = wl.get(r["symbol"], {}).get("status", "")
        r["note"] = wl.get(r["symbol"], {}).get("note", "")
    # opportunities
    opp = sorted([r for r in rows if r["priority"] in ("HIGH", "MEDIUM") and r["wl"] != "IGNORE"],
                 key=lambda r: (PRIO[r["priority"]], -(r["mqs"] or 0)))[:5]

    def opp_card(r):
        p = r["plan"]
        plan = (f"Entry <b>{p['entry']:.2f}</b> &middot; Stop {p['stop']:.2f} ({pct(-p['risk_pct'])})<br>"
                f"2R {p['targets'][1]:.2f} &middot; 2xATR objective {p.get('atr_objective',p['entry']+2*r['atr_raw']):.2f} &middot; reward/risk {p['rr']:.1f} &middot; "
                + (f"{p['shares']} sh (${p['capital']:,.0f})" if p.get('sizeable') else "<b class='neg'>Not sizeable under current settings</b>")
                if p.get("valid") else "No valid stop below entry")
        return (f"<div class='card'><div>{badge(r['priority'])} <b style='font-size:16px'>{SL(r['symbol'])}</b> "
                f"<span class='sub'>MQS {r['mqs'] if r['mqs'] is not None else 'n/a'} &middot; {E(r['sector'])}</span></div>"
                f"<div style='margin:4px 0'>{tags_html(r['tags'])}</div><div class='sub'>{E(r['reason'])}</div>"
                f"<div style='font-size:12px;margin-top:4px'>{plan}</div>"
                f"<div class='sub'>{E('; '.join(r['prio_why']))}</div></div>")
    opp_html = "".join(opp_card(r) for r in opp) or "<div class='card mut'>No HIGH or MEDIUM setups right now.</div>"
    # alerts
    alerts_today = [alert_for_display(a, s.get("asof")) for a in alerts_today]
    al = sorted(alerts_today, key=lambda a: (PRIO.get(a["priority"], 9), [-int(x) for x in a["time_et"].split(":") if x.isdigit()]))
    al_rows = "".join(f"<tr><td>{badge(a['priority'])}</td><td>{E(a['time_et'])}</td><td><b>{SL(a['symbol'])}</b></td>"
                      f"<td>{E(a['type'])}</td><td style='white-space:normal'>{E(a['detail'])}</td></tr>"
                      for a in al[:60]) or "<tr><td colspan=5 class='mut'>No alerts today.</td></tr>"
    # watchlist panel
    wl_items = sorted([(sym, v) for sym, v in wl.items() if v["status"] in ("WATCH", "REVIEW")],
                      key=lambda x: (x[1]["status"], x[0]))
    rmap = {r["symbol"]: r for r in rows}

    def valuation_label(row, basis_key="price_basis", timestamp_key="price_timestamp", session_key="price_session_date"):
        basis = row.get(basis_key)
        if basis == "DELAYED_LIVE_QUOTE_PROVISIONAL":
            return f"delayed quote {row.get(timestamp_key) or 'timestamp missing'}"
        if basis == "COMPLETED_DAILY_CLOSE":
            return f"completed close {row.get(session_key) or 'session missing'}"
        reason = (row.get('valuation_exclusion_reason') or row.get('price_exclusion_reason') or
                  'no completed close or valid delayed quote for symbol')
        return f"unavailable: {reason}"

    def wl_row(sym, v):
        r = rmap.get(sym)
        data = (f"<td>{r['close']:.2f}<div class='sub'>{E(valuation_label(r))}</div></td><td class='{cls(r['chg_1d'])}'>{pct(r['chg_1d'])}</td><td>{tags_html(r['tags'])}</td>"
                f"<td>{badge(r['priority'])}</td>") if r else "<td colspan=4 class='mut'>no data this poll</td>"
        return (f"<tr><td><span class='wl wl-{v['status']}'>{v['status']}</span></td><td><b>{SL(sym)}</b></td>"
                f"{data}<td style='white-space:normal'>{E(v['note'])}</td><td class='sub'>{E(v['updated'] or '')}</td>"
                f"<td><button type='button' class='sm' data-wl='CLEAR' data-sym='{E(sym)}'>Remove</button></td></tr>")
    wl_html = "".join(wl_row(sym, v) for sym, v in wl_items) or \
        "<tr><td colspan=9 class='mut'>Empty. Use Watch / Review on any row below.</td></tr>"
    # sectors
    def heat(x):
        if x is None:
            return "var(--card)"
        a = min(abs(x) / 0.025, 1) * 0.55 + 0.08
        return f"rgba(22,163,74,{a:.2f})" if x > 0 else f"rgba(220,38,38,{a:.2f})"
    sec_html = "".join(
        f"<button type='button' class='tile' data-sector='{E(x['etf'])}' style='background:{heat(x['chg'])}'>"
        f"<b>{E(x['etf'])}</b> <span class='sub'>{E(x['name'])}</span><br>"
        f"<span style='font-size:15px;font-weight:600'>{pct(x['chg'])}</span><br>"
        f"<span class='sub'>21D {pct(x['r21'])} &middot; RS63 {pct(x['rs63'])} &middot; top20: {x['n_top']}</span></button>"
        for x in sorted(s["sectors"], key=lambda x: -x["chg"])) or "<div class='mut'>No sector ETF data.</div>"

    open_syms = {p["symbol"] for p in s["positions"]}
    planned_syms = {o["symbol"] for o in journal.planned_orders()}

    def buy_form(r):
        p = r["plan"]
        if not p.get("valid"):
            return "<div class='sub'>Paper buy needs a valid stop below entry.</div>"
        if not p.get("sizeable", p.get("shares", 0) >= 1):
            return "<div class='banner'><b>Not sizeable under current settings.</b> The calculated quantity is zero, so order creation is disabled. Increase the account/risk budget or choose a tighter valid stop; do not round up to one share.</div>"
        sym = r["symbol"]
        if sym in open_syms:
            return "<div class='sub'><b>Already in an open paper position</b> (see Open positions / Journal).</div>"
        if sym in planned_syms:
            return "<div class='sub'><b>A planned order already exists</b> (manage it on Journal).</div>"
        opts = "".join(f"<option value='{o['stop']:.2f}'{' selected' if o['stop'] == p['stop'] else ''}>"
                       f"{E(o['label'])} {o['stop']:.2f}</option>" for o in p["stops"])
        return (f"<div class='bar buy' data-buyrow='{E(sym)}' style='margin-top:8px'><b>Paper buy</b>"
                f"<label class='sub'>Plan date <input type='date' name='planned_date' value='{E(s['asof'])}'></label>"
                f"<label class='sub'>Entry <input type='number' name='entry_price' step='0.01' min='0.01' value='{p['entry']:.2f}' style='width:90px'></label>"
                f"<label class='sub'>Shares <input type='number' name='shares' step='1' min='1' value='{p['shares']}' style='width:70px'></label>"
                f"<label class='sub'>Stop <select name='stop'>{opts}</select></label>"
                f"<input type='hidden' name='order_type' value='{'BUY_STOP' if p['entry_type'].startswith('Buy-stop') else 'MARKET_NEXT_OPEN'}'>"
                f"<input name='note' placeholder='Note (why?)' maxlength='300' aria-label='Note'>"
                f"<button type='button' data-buy='{E(sym)}'>Create planned order</button></div>")

    # main table
    def plan_row(r):
        p = r["plan"]
        stops = "".join(f"<tr><td>{E(o['label'])}{' (default)' if p.get('valid') and o['stop'] == p['stop'] else ''}</td>"
                        f"<td>{o['stop']:.2f}</td><td>{pct(-o['risk_pct'])}</td><td>{o['shares']}</td></tr>" for o in p["stops"])
        comps = " &middot; ".join(f"{k} pct {v} / {r.get('contributions', {}).get(k, 0):.2f} pts"
                                 for k, v in r["comps"].items()) or "n/a"
        tg = ("<br>".join(f"{n}R: <b>{t:.2f}</b>" for n, t in zip((1, 2, 3), p["targets"]))
              if p.get("valid") else "n/a")
        return (f"<tr class='plan' id='plan-{E(r['symbol'])}' hidden><td colspan=18><div class='grid2'>"
                f"<div><b>Trade plan - {E(r['symbol'].replace('.US', ''))}</b><div class='kv'>"
                f"<span>Entry</span><span><b>{p['entry']:.2f}</b> ({E(p['entry_type'])})</span>"
                + (f"<span>Default stop</span><span>{p['stop']:.2f} ({E(p['stop_label'])})</span>"
                   f"<span>Risk/share</span><span>{p['risk_ps']:.2f} ({pct(-p['risk_pct'])})</span>"
                   f"<span>Shares</span><span>{p['shares']} &middot; ${p['capital']:,.0f} ({p['cap_pct'] * 100:.0f}% of account)</span>"
                   f"<span>Actual planned risk</span><span>${p.get('planned_risk_with_costs',p['dollar_risk']):,.2f} ({p.get('planned_risk_pct_account',0)*100:.2f}% of account; includes modeled round-trip commissions)</span>"
                   f"<span>Maximum risk budget</span><span>${p.get('max_risk_budget',st['account']*st['risk']/100):,.2f} ({p.get('max_risk_pct',st['risk']/100)*100:.2f}% of account)</span>"
                   f"<span>Reward/risk to 2xATR objective</span><span>{p['rr']:.2f} &middot; objective {p.get('atr_objective',0):.2f}</span>"
                   f"<span>Sizeability</span><span>{'Sizeable' if p.get('sizeable',p.get('shares',0)>=1) else 'NOT SIZEABLE under current settings'}</span>" if p.get("valid") else "")
                + f"<span>Targets</span><span>{tg}</span></div></div>"
                f"<div><b>Stop options</b><table><tr><th>Type</th><th>Stop</th><th>Risk</th><th>Shares</th></tr>{stops}</table></div>"
                f"<div><b>Why</b><div class='sub'>MQS core {r.get('mqs_base') if r.get('mqs_base') is not None else 'n/a'} "
                f"+ earnings {r.get('earnings_adjustment') if r.get('earnings_adjustment') is not None else 'n/a'} "
                f"= final {r.get('mqs') if r.get('mqs') is not None else 'n/a'}</div>"
                f"<div class='sub'>Percentile / normalized point contribution: {E(comps)}</div>"
                f"<div class='sub'>Score version: {E(r.get('score_version') or 'legacy/unversioned')}</div>"
                f"<div class='sub'>{E(r['reason'])}</div><div class='sub'>Review priority: {E('; '.join(r['prio_why']) or '-')} (not a recommendation)</div>"
                f"<div class='sub'>ATR {r['atr_raw']:.2f} &middot; RSI2 {r['rsi2']:.0f} &middot; 52W high {r['hi_raw']:.2f}</div>"
                + (f"<div class='sub'>Note: {E(r['note'])}</div>" if r["note"] else "") + "</div></div>"
                + buy_form(r) + "</td></tr>")

    def main_row(r):
        p = r["plan"]
        sym = r["symbol"]
        rr = p.get("rr") if p.get("valid") else None
        rrc = "" if rr is None else "rr-g" if rr >= 2 else "rr-a" if rr >= MIN_RR_OK else "rr-r"
        ew = r["days_to_earnings"] is not None and r["days_to_earnings"] <= EARN_WARN_DAYS
        rv_txt = f"{r['rvol']:.1f}x" if np.isfinite(r["rvol"]) else ""
        stop_txt = f"{p['stop']:.2f}" if p.get("valid") else "-"
        cap_txt = f"${p['capital']:,.0f}" if p.get("valid") else ""
        wl_txt = f"<span class='wl wl-{r['wl']}'>{r['wl']}</span>" if r["wl"] else ""
        top_txt = "" if r["in_top"] else "<div class='sub'>watch</div>"
        btn = lambda st_, lab: (f"<button type='button' class='sm{' on' if r['wl'] == st_ else ''}' data-wl='{st_ if r['wl'] != st_ else 'CLEAR'}' "
                                f"data-sym='{E(sym)}' aria-pressed='{str(r['wl'] == st_).lower()}'>{lab}</button>")
        return (f"<tr class='main' data-sym='{E(sym)}' data-prio='{r['priority'] or ''}' data-sector='{E(r['etf'] or '')}' data-wl='{r['wl']}'>"
                f"<td data-v='{r['mqs_rank'] or 999}'>{r['mqs_rank'] or '-'}{top_txt}</td>"
                f"<td><button type='button' class='sm' data-plan='{E(sym)}' aria-expanded='false' title='Show trade plan'>&#9656;</button> "
                f"<b>{SL(sym)}</b> {wl_txt}"
                f"<div class='sub'>{E((r['name'] or '')[:22])} &middot; {E(r['etf'] or r['sector'])}</div></td>"
                f"<td data-v='{r['mqs'] if r['mqs'] is not None else -1}'><b>{r['mqs'] if r['mqs'] is not None else 'n/a'}</b></td>"
                f"<td data-v='{-PRIO.get(r['priority'], 9) if r['priority'] else -99}'>{badge(r['priority'])}</td>"
                f"<td>{tags_html(r['tags'])}</td><td>{spark(r['spark'])}</td>"
                f"<td data-v='{r['close']}'>{r['close']:.2f}<div class='sub'>{E(valuation_label(r))}</div></td>"
                f"<td data-v='{r['chg_1d']}' class='{cls(r['chg_1d'])}'>{pct(r['chg_1d'])}</td>"
                f"<td data-v='{r['sector_chg'] if r['sector_chg'] is not None else ''}' class='{cls(r['sector_chg'])}'>{pct(r['sector_chg'])}</td>"
                f"<td data-v='{r['rs63']}' class='{cls(r['rs63'])}'>{pct(r['rs63'])}</td>"
                f"<td data-v='{r['dist_hi']}'>{pct(r['dist_hi'])}</td>"
                f"<td data-v='{r['rvol'] if np.isfinite(r['rvol']) else ''}'>{rv_txt}</td>"
                f"<td data-v='{p['entry']}'>{p['entry']:.2f}</td>"
                f"<td data-v='{p.get('stop', '')}'>{stop_txt}"
                f"<div class='sub'>{pct(-p['risk_pct']) if p.get('valid') else ''}</div></td>"
                f"<td data-v='{rr if rr is not None else ''}' class='{rrc}'>{'' if rr is None else f'{rr:.1f}'}</td>"
                f"<td data-v='{p.get('shares', 0)}'>{p.get('shares', 0)}<div class='sub'>{cap_txt}</div></td>"
                f"<td data-v='{r['days_to_earnings'] if r['days_to_earnings'] is not None else 999}' class='{'warn' if ew else ''}'>"
                f"{E(r['next_earnings'] or '')}<div class='sub'>{'' if r['days_to_earnings'] is None else E(shared_logic.session_count(r['days_to_earnings'])) + ' from ' + E(str(s['asof']))}</div></td>"
                f"<td>{btn('WATCH', '&#9733; Watch')}{btn('REVIEW', 'Review')}{btn('IGNORE', 'Ignore')}"
                f"<button type='button' class='sm' data-wl='NOTE' data-sym='{E(sym)}' data-note='{E(r['note'])}'>Note</button></td></tr>")
    tbl = "".join(main_row(r) + plan_row(r) for r in rows)
    prio_btns = "".join(f"<button type='button' data-prio='{p}'{' class=on' if p == 'ALL' else ''}>{p}</button>"
                        for p in ("ALL", "TAGGED", "HIGH", "MEDIUM", "LOW"))
    reason_opts = "".join(f"<option>{x}</option>" for x in journal.EXIT_REASONS)

    def pos_row(p):
        sel = reason_opts.replace(f"<option>{p['status']}</option>", f"<option selected>{p['status']}</option>")
        return (f"<tr class='{'warn' if p['status'] != 'HOLD' else ''}'><td><b>{SL(p['symbol'])}</b>"
                f"<div class='sub'>{E(p['tags'])}</div></td>"
                f"<td>{p['entry']:.2f}</td><td>{'-' if p['last'] is None else format(p['last'], '.2f')}"
                f"<div class='sub'>{E(valuation_label(p, 'valuation_basis', 'valuation_timestamp', 'valuation_session_date'))}</div>"
                f"<div class='sub'>{'' if p.get('session_low') is None else 'session low '+format(p['session_low'], '.2f')}</div></td>"
                f"<td>{p['stop']:.2f}</td><td>{p['held']}d</td>"
                f"<td class='{cls(p['pnl'])}'>{'-' if p['pnl'] is None else format(p['pnl'], '+,.0f')}</td>"
                f"<td>{'' if p.get('planned_r') is None else format(p['planned_r'], '+.2f') + 'R'}</td>"
                f"<td>{'' if p['r_now'] is None else format(p['r_now'], '+.2f') + 'R'}<div class='sub'>{'' if p.get('net_r_denominator') is None else 'denom $'+format(p['net_r_denominator'], ',.2f')}</div></td>"
                f"<td>{'' if p.get('paid_costs') is None else '$'+format(p['paid_costs'], ',.2f')+' paid'}"
                f"<div class='sub'>{'' if p.get('estimated_costs') is None else '$'+format(p['estimated_costs'], ',.2f')+' estimated exit'}</div></td>"
                f"<td><b>{p['status']}</b></td><td><button type='button' class='sm' data-stopid='{p['id']}' data-cur='{p['stop']}'>Stop</button> "
                f"<select class='sm' id='rs-{p['id']}' aria-label='Exit reason'>{sel}</select> "
                f"<button type='button' class='sm' data-closeid='{p['id']}' data-last='{p['last'] if p['last'] is not None else ''}' data-sym='{E(p['symbol'])}'>Close</button></td></tr>")
    pos = "".join(pos_row(p) for p in s["positions"]) or \
        "<tr><td colspan=11 class='mut'>No filled paper positions. Create a plan (&#9656;) and record or model a fill; manage plans on <a href='/journal'>Journal</a>.</td></tr>"
    errs = f"<div class='banner err'>{E(s['error'])}</div>" if s.get("error") else ""
    if runtime.get("last_refresh_error"):
        errs += (f"<div class='banner err'><b>Refresh failed; showing the last successful snapshot.</b> "
                 f"Snapshot built {E(str(s.get('built_at') or s.get('built')))}. "
                 f"{E(str(runtime['last_refresh_error']))}</div>")
    elif fresh.get("is_stale") and fresh.get("staleness_context") == "EXPECTED_CLOSED_SESSION_AGE":
        errs += "<div class='banner'><b>Quotes are stale by the live threshold because the session is closed.</b> Valuation uses the completed daily close shown above; the delayed quote is timestamp context only.</div>"
    elif fresh.get("is_stale"):
        errs += "<div class='banner err'><b>Unexpected stale data during the regular-session clock window.</b> Review per-symbol quote validity and failed API requests before acting.</div>"
    body = f"""<div id="ck" data-ver="{E(status['version'])}">
<div class="nav"><b>Swing Cockpit {VERSION}</b><a href="/live">Live</a><a href="/journal">Journal</a><a href="/signals">Signals</a><a href="/daily">Daily</a><a href="/reports">Reports</a><a href="/errors">Errors</a><form method="get" action="/stock" class="navq" style="margin:0"><input name="symbol" placeholder="Ticker &#8629;" aria-label="Open stock page" size="8" maxlength="15" style="padding:2px 6px"></form>
<a href="/alerts.csv">Alerts CSV</a><span>{mode_txt}</span><span>Next poll: {E(status['next_poll'] or '-')}</span>
<button type="button" data-refresh="live">Refresh live</button><button type="button" data-refresh="daily">Rebuild daily</button>
<span id="ck-msg" aria-live="polite"></span></div>
{META_BAR}
<div class="banner"><b>Review aid, not signals.</b> MQS, priorities and regime are untested ranking rules; the underlying
breakout / earnings-gap / RSI(2) rules showed no edge vs SPY in 2012-2021 backtests. Intraday tags are provisional.</div>{errs}
 {head}{freshness_cards}{data_quality}
<h2>Top review opportunities <span class="sub">(priority ranking, not recommendations)</span></h2><div class="opp">{opp_html}</div>
<div class="grid2"><div><h2>Alert centre (today, by priority)</h2><div class="wrap" style="max-height:360px;overflow-y:auto">
<table><tr><th>Review priority</th><th>ET</th><th>Symbol</th><th>Event</th><th>Detail</th></tr>{al_rows}</table></div></div>
<div><h2>My watchlist</h2><div class="wrap"><table><tr><th>Status</th><th>Symbol</th><th>Valuation price</th><th>Today</th><th>Tags</th>
<th>Review priority</th><th>Note</th><th>Updated</th><th></th></tr>{wl_html}</table></div>
<h2>Filled paper positions <a class="sub" href="/journal">journal &rarr;</a></h2><div class="wrap"><table><tr><th>Symbol</th><th>Entry</th><th>Valuation price</th><th>Stop</th><th>Held</th><th>Net P&amp;L</th><th>Plan R</th><th>Net R</th><th>Costs</th><th>Status</th><th>Actions</th></tr>{pos}</table></div>
<div class="sub">Position rows state their valuation source. A provisional delayed-quote session low or an unmodeled completed-bar low at/below stop is an indication, not an execution. Eligible planned-order stop fills are modeled only from completed daily bars; gap-through fills use the worse opening price plus the trade's persisted cost policy.</div></div></div>
<h2>Sectors (today, click to filter)</h2><div class="heat">{sec_html}</div><div class="sub" id="ck-secf"></div>
<h2>Top {TOP_N} by Momentum Quality Score + your watched stocks</h2>
<div class="bar">{prio_btns}<input id="ck-q" type="search" placeholder="Symbol" aria-label="Search symbol">
<label><input id="ck-ign" type="checkbox"> show ignored</label><span class="sub" id="ck-count" aria-live="polite"></span></div>
<div class="wrap"><table id="ck-tbl"><thead><tr><th data-k>#</th><th>Symbol</th><th data-k>MQS</th><th data-k>Review priority</th><th>Tags</th><th>60d</th>
<th data-k>Valuation price</th><th data-k>Today</th><th data-k>Sector</th><th data-k>RS 63D</th><th data-k>52W hi</th><th data-k>RVol</th>
<th data-k>Entry</th><th data-k>Stop</th><th data-k>2xATR reward/risk</th><th data-k>Shares</th><th data-k>Earnings (sessions)</th><th>Watchlist</th></tr></thead>
<tbody>{tbl}</tbody></table></div>
<div class="sub">Account ${st['account']:,.0f} &middot; risk {st['risk']}%/trade &middot; max position {st['max_pos']}% &middot; default stop: {E(st['stop'])}.
 Reward/risk = distance to the displayed 2xATR objective divided by entry-to-stop risk (green &ge;2, amber &ge;{MIN_RR_OK}, red below). Red earnings = within {EARN_WARN_DAYS} sessions, referenced to snapshot as-of.
 MQS nominal weights: {E(', '.join(f'{k} {int(w * 100)}%' for k, w in MQS_WEIGHTS.items()))}; nominal sum 95%, normalized by dividing the weighted percentile sum by 0.95.
 Core MQS is shown separately from the {MQS_EARN_PENALTY}-point earnings adjustment. Score version {E(s.get('score_version') or 'legacy/unversioned')}. Ranked at prior close {s['daily_asof']}.</div>
<div class="sub">Built {s['built']} ET. Market clock uses weekdays and regular US hours only; US exchange holidays are not checked. {('Universe stocks without data: ' + E(', '.join(s['missing']))) if s['missing'] else ''}</div>
</div>"""
    return (f"<!doctype html><html lang='en'><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>"
            f"<title>Swing Cockpit - {mode}</title><style>body{{margin:0}}{CSS}</style></head><body>{body}<script>{JS}</script></body></html>")


def _error_time_et(value):
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(ET).strftime("%Y-%m-%d %H:%M:%S ET")
    except (TypeError, ValueError):
        return str(value or "-")


def _current_data_impacts(snap):
    """Summarize current snapshot exclusions; this is evidence of data impact, not an API-error guess."""
    fresh = (snap or {}).get("freshness") or {}
    groups = {}
    for item in fresh.get("symbols") or []:
        reason = item.get("exclusion_reason")
        if reason:
            key = str(reason).split(":", 1)[0]
            groups.setdefault(("Daily / MQS", key), []).append(item.get("symbol") or "?")
    for item in ((fresh.get("quotes") or {}).get("symbols") or []):
        if not item.get("valid"):
            key = str(item.get("exclusion_reason") or "invalid_quote").split(":", 1)[0]
            groups.setdefault(("Live quote", key), []).append(item.get("symbol") or "?")
    for item in fresh.get("analysis_exclusions") or []:
        key = str(item.get("exclusion_reason") or "analysis_excluded").split(":", 1)[0]
        groups.setdefault(("Analysis / valuation", key), []).append(item.get("symbol") or "?")
    return [{"area": area, "reason": reason, "symbols": list(dict.fromkeys(symbols))}
            for (area, reason), symbols in sorted(groups.items())]


def render_error_log(events, snap, runtime, outcome_filter="", source_filter="", severity_filter=""):
    meter = apimeter.snapshot()
    reconciliation = meter.get("error_reconciliation") or {}
    summary = apimeter.error_summary()
    fresh = (snap or {}).get("freshness") or {}
    coverage = fresh.get("coverage") or {}
    quotes = fresh.get("quotes") or {}
    data_impacts = _current_data_impacts(snap)

    def event_row(event):
        outcome = event.get("outcome") or "UNKNOWN"
        severity = str(event.get("severity") or "ERROR").upper()
        severity_class = "bad" if severity == "ERROR" else ("mid" if severity == "WARNING" else "mut")
        if outcome == "RECOVERED_BY_RETRY":
            outcome_text, outcome_class = "Recovered by retry", "ok"
        elif outcome == "ATTEMPT_OUTCOME_UNKNOWN":
            outcome_text, outcome_class = "Attempt only; outcome unknown", "mid"
        else:
            outcome_text, outcome_class = "Unresolved", "bad"
        status = event.get("status")
        attempts = ("-" if event.get("failed_attempts") is None else
                    f"{event.get('failed_attempts')}/{event.get('total_attempts') or event.get('failed_attempts')} failed")
        symbols = event.get("symbols") or []
        symbols_text = ", ".join(symbols[:12]) + (f" +{len(symbols)-12}" if len(symbols) > 12 else "")
        request = event.get("request") or event.get("source") or "-"
        error = event.get("error") or (f"HTTP {status}" if status is not None else "-")
        return (f"<tr><td>{E(_error_time_et(event.get('at_utc')))}<div class='sub'>UTC {E(str(event.get('at_utc') or '-'))}</div></td>"
                f"<td><b class='{severity_class}'>{E(severity)}</b></td>"
                f"<td><b class='{outcome_class}'>{E(outcome_text)}</b><div class='sub'>{E(str(event.get('source') or '-'))}</div></td>"
                f"<td><code>{E(str(request))}</code><div class='sub'>status {E(str(status if status is not None else '-'))} &middot; {E(attempts)}</div>"
                f"<div class='sub'>{E(str(error))}</div></td><td>{E(symbols_text or '-')}</td>"
                f"<td><b>{E(str(event.get('affected_area') or '-'))}</b><div class='sub'>{E(str(event.get('effect') or '-'))}</div></td></tr>")

    event_rows = "".join(event_row(e) for e in events) or "<tr><td colspan='6' class='mut'>No retained errors match this filter.</td></tr>"
    impact_rows = "".join(
        f"<tr><td>{E(x['area'])}</td><td>{E(x['reason'])}</td><td>{len(x['symbols'])}</td>"
        f"<td>{E(', '.join(x['symbols'][:20]))}{E(' +' + str(len(x['symbols'])-20) if len(x['symbols']) > 20 else '')}</td></tr>"
        for x in data_impacts) or "<tr><td colspan='4' class='mut'>No per-symbol exclusions are recorded in the current snapshot.</td></tr>"
    refresh = runtime.get("last_refresh_error")
    snapshot_effect = ("Refresh failed; the last successful snapshot is still displayed. " + str(refresh)) if refresh else \
        "No unresolved top-level refresh failure is recorded. Per-symbol exclusions can still appear below."
    filters = ("<div class='bar'><b>Filter:</b> <a href='/errors'>All</a> "
               "<a href='/errors?outcome=UNRESOLVED'>Unresolved</a> "
               "<a href='/errors?outcome=RECOVERED_BY_RETRY'>Recovered</a> "
               "<a href='/errors?severity=ERROR'>Severity: ERROR</a> "
               "<a href='/errors?severity=WARNING'>Severity: WARNING</a> "
               "<a href='/errors?source=leeway_api'>Leeway API</a> "
               "<a href='/errors?source=cockpit_poll'>Poll failures</a> "
               "<a href='/errors.csv'>Download CSV</a></div>")
    return f"""
<h1>Dedicated error log</h1>
<div class='banner'><b>What this log means.</b> HTTP failures are counted per request attempt. This page groups logged retries into logical operations, marks recovered retries separately, removes credentials from request details, and states the expected or observed dashboard effect. A legacy/unattributed count means the daily meter retained attempts that the operation log cannot reconstruct; it is not presented as detailed errors.</div>
<div class='cards'>
 <div class='card'><div class='lbl'>API failed attempts today (UTC)</div><div class='big'>{int(reconciliation.get('attempt_errors_today') or 0):,}</div><div class='sub'>{int(meter.get('requests') or 0):,} total attempts; period {E(str(reconciliation.get('period_utc') or '-'))}</div></div>
 <div class='card'><div class='lbl'>Logged operations today</div><div class='big'>{int(reconciliation.get('logged_error_operations_today') or 0):,}</div><div class='sub'>{int(reconciliation.get('logged_failed_attempts_today') or 0):,} attributable failed attempts; each operation is listed below</div></div>
 <div class='card'><div class='lbl'>Legacy / unattributed attempts today</div><div class='big mid'>{int(reconciliation.get('legacy_unattributed_attempt_errors_today') or 0):,}</div><div class='sub'>counter only; no request detail is claimed</div></div>
 <div class='card'><div class='lbl'>Unresolved operations, last 24h</div><div class='big bad'>{int(summary.get('unresolved_24h') or 0):,}</div><div class='sub'>API and application events</div></div>
 <div class='card'><div class='lbl'>Recovered by retry, last 24h</div><div class='big ok'>{int(summary.get('recovered_24h') or 0):,}</div><div class='sub'>No known data loss from those operations</div></div>
 <div class='card'><div class='lbl'>Retained log</div><div class='big'>{int(summary.get('retained') or 0):,}</div><div class='sub'>max {int(summary.get('max_events') or 0):,} events / {int(summary.get('retention_days') or 0)} days</div></div>
</div>
<div class='banner {'err' if refresh else ''}'><b>Current dashboard effect:</b> {E(snapshot_effect)}</div>
<div class='cards'>
 <div class='card'><div class='lbl'>Live quote coverage</div><div class='big'>{E(str(quotes.get('received','-')))} / {E(str(quotes.get('requested','-')))}</div><div class='sub'>valid for session {E(str(quotes.get('valid_for_session','-')))}</div></div>
 <div class='card'><div class='lbl'>Current daily bars</div><div class='big'>{E(str(coverage.get('current_daily_bar','-')))} / {E(str(coverage.get('universe_expected','-')))}</div><div class='sub'>reference {E(str(coverage.get('reference_session','-')))}</div></div>
 <div class='card'><div class='lbl'>Score eligible</div><div class='big'>{E(str(coverage.get('score_eligible','-')))} / {E(str(coverage.get('universe_expected','-')))}</div><div class='sub'>analysis rows {E(str(coverage.get('analysis_rows','-')))} / {E(str(coverage.get('analysis_candidates','-')))}</div></div>
</div>
<h2>Current snapshot exclusions</h2>
<div class='wrap'><table><thead><tr><th>Area</th><th>Reason</th><th>Count</th><th>Symbols</th></tr></thead><tbody>{impact_rows}</tbody></table></div>
<h2>Retained operations</h2>{filters}
<div class='sub'>Active filters: outcome={E(outcome_filter or 'all')}, source={E(source_filter or 'all')}, severity={E(severity_filter or 'all')}. Newest first.</div>
<div class='wrap'><table><thead><tr><th>Timestamp</th><th>Severity</th><th>Outcome</th><th>Request</th><th>Symbol(s)</th><th>Affected functionality</th></tr></thead><tbody>{event_rows}</tbody></table></div>
<div class='sub'>Stored in <code>/data/api_error_log.json</code>. The log is additive to, and separate from, SQLite journal/watchlist/position/history data. No API token, password or Authorization header is stored.</div>
"""


# ----------------------------- LOCAL STORE (no API) -------------------------
def store_px(sym):
    return adjusted(pd.read_pickle(STORE / "px" / f"{sym}.pkl"))


def store_sector(sym):
    f = STORE / "sector" / f"{sym}.json"
    return json.loads(f.read_text()) if f.exists() else {}


def stock_data(sym, cfg, rng):
    """Everything the /stock page needs. Local store first; API only if the stock was never stored."""
    pk = STORE / "px" / f"{sym}.pkl"
    if pk.exists():
        raw = pd.read_pickle(pk)
    elif OFFLINE:
        return None
    else:
        raw = update_prices(sym)
    px = adjusted(raw)
    spy = store_px("SPY.US")
    ef = STORE / "earn2" / f"{sym}.json"
    if not ef.exists() and not OFFLINE:
        try:
            update_earnings([sym])
        except Exception:
            pass
    earn = load_earnings(sym)
    sec = store_sector(sym) or ({} if OFFLINE else sector_of(sym)) or {}
    snap = json.loads(SNAP.read_text()) if SNAP.exists() else {}
    row = next((r for r in snap.get("rows", []) if r["symbol"] == sym), None)
    from_snap = row is not None
    asof = px.index[-1]
    if row is None:
        row = analyse(sym, px, spy, earn, asof, 1.0)
        if row:
            row["plan"] = trade_plan(row, cfg)
            row["priority"], row["prio_why"] = priority(row, (snap.get("regime") or {}).get("label", "MIXED"))
    mq = None
    if from_snap and row.get("mqs") is not None:
        mq = {"mqs": row["mqs"], "base": row.get("mqs_base"), "earnings_adjustment": row.get("earnings_adjustment"),
              "rank": row.get("mqs_rank"), "comps": row.get("comps", {}),
              "contributions": row.get("contributions", {}), "score_version": row.get("score_version"),
              "reason": str(row.get("reason", "")).replace("near 52W high", "high relative proximity rank")}
    else:
        ctx = _ctx.get("data")
        if ctx is not None:
            m = ctx["mqs"]
            m = m[m["symbol"] == sym]
            if len(m):
                m = m.iloc[0]
                mq = {"mqs": float(m["mqs"]), "base": float(m["mqs_base"]),
                      "earnings_adjustment": float(m["earnings_adjustment"]), "score_version": m["score_version"],
                      "rank": int(m["mqs_rank"]), "reason": m["reason"],
                      "comps": {k: round(float(m[f"p_{k}"]) * 100) for k in MQS_WEIGHTS},
                      "contributions": {k: round(float(m[f"c_{k}"]), 2) for k in MQS_WEIGHTS}}
    names = (_ctx.get("data") or {}).get("names", {})
    name = (row or {}).get("name") or names.get(sym, "")
    n = stockpage.RANGES.get(rng, 126)
    cf, hi52, k = stockpage.chart_frame(px, n)
    trades = journal.trades_for(sym)
    last = row["close"] if from_snap else float(px["raw_close"].iloc[-1])
    chg = row["chg_1d"] if from_snap else float(px["close"].iloc[-1] / px["close"].iloc[-2] - 1)
    spy_last = next((i["last"] for i in snap.get("indexes", []) if i["symbol"] == "SPY"), None)
    levels, markers = [], []
    plan = (row or {}).get("plan") or {}
    open_t = [t for t in trades if t["status"] == "OPEN"]
    planned_t = [o for o in journal.planned_orders() if o["symbol"] == sym]
    for t in open_t:
        levels += [(t["entry_price"], f"Entry#{t['id']}", "#2563eb", False), (t["stop"], f"Stop#{t['id']}", "#dc2626", False)]
    if plan.get("valid") and not open_t:
        levels += [(plan["entry"], "Plan entry", "#475569", True), (plan["stop"], "Plan stop", "#b91c1c", True),
                   (plan["targets"][1], "2R", "#15803d", True)]
    for t in trades:
        t["m"] = journal.trade_metrics(t, last, spy_last)
        markers.append((t["entry_date"], "entry", f"Paper entry #{t['id']} @ {t['entry_price']:.2f}", "#2563eb"))
        if t["status"] == "CLOSED" and t["exit_date"]:
            col = "#16a34a" if (t["m"]["pnl"] or 0) > 0 else "#dc2626"
            markers.append((t["exit_date"], "exit", f"Exit #{t['id']} @ {t['exit_price']:.2f} ({t['exit_reason']})", col))
    sigs = journal.signals_for(sym)
    for sgl in sigs:
        top = sgl["combo"].split("+")[0]
        markers.append((sgl["day"], "signal", f"{sgl['day']} {sgl['combo']} ({sgl['source']})",
                        stockpage.TAG_COL.get(top, "#64748b")))
    react_days = []
    for e in earn.itertuples(index=False):
        b = str(e.bam)
        rd = e.report_date + (pd.offsets.BDay(1) if b.startswith("after") else pd.offsets.BDay(0))
        react_days.append(pd.Timestamp(rd))
    svg, cdata = stockpage.chart_svg(cf, levels, markers, [x for x in react_days if x >= cf.index[0]], hi52)
    nd, dte = next_earnings(earn, asof)
    c = px["close"]
    a = float(atr14(px).iloc[-1])
    facts = [("Distance to 52W high", stockpage.pct(float(c.iloc[-1] / c.iloc[-252:].max() - 1))),
             ("Above SMA50 / SMA200", f"{'yes' if c.iloc[-1] > c.rolling(50).mean().iloc[-1] else 'no'} / "
                                      f"{'yes' if c.iloc[-1] > c.rolling(200).mean().iloc[-1] else 'no'}"),
             ("ATR14", f"{a * k:,.2f} ({a / c.iloc[-1] * 100:.1f}% of price)"),
             ("RSI2 / RSI14", f"{rsi(c, 2).iloc[-1]:.0f} / {rsi(c, 14).iloc[-1]:.0f}"),
             ("Avg $ volume 20d", f"${(px['raw_close'] * px['volume']).iloc[-20:].mean() / 1e6:,.0f}M"),
             ("History", f"{len(px):,} sessions since {px.index[0].date()}")]
    return {"symbol": sym, "name": name, "sector": sec.get("sector"), "etf": sec.get("etf"), "row": row,
            "row_from_snapshot": from_snap, "range": rng if rng in stockpage.RANGES else "6m",
            "last": last, "chg": chg,
            "last_label": (f"delayed quote {snap.get('quote_time')} ET (provisional)" if from_snap and snap.get("mode") in ("LIVE", "FINAL", "SESSION_END_PROVISIONAL")
                           else f"completed daily close {asof.date()}; latest delayed quote timestamp {snap.get('latest_delayed_quote_time') or 'n/a'}"),
            "mqs": mq, "mqs_hist": journal.mqs_history(sym), "wl": wl_get().get(sym),
            "next_earnings": nd, "days_to_earnings": dte, "daily_asof": str(asof.date()),
            "today": str(now_et().date()), "open_trade": bool(open_t), "planned_order": bool(planned_t),
            "svg": svg, "cdata": cdata,
            "stats": {"returns": stockpage.returns_vs_spy(px, spy), "facts": facts},
            "earnings": stockpage.earnings_history(earn, px, spy, asof),
            "signals": stockpage.signal_forward(sigs, px, spy), "trades": trades,
            "alerts": [alert_for_display(a, str(asof.date())) for a in journal.alerts_for(sym.replace(".US", ""))]}


def live_positions(snap):
    """v3.2.2: open paper trades straight from SQLite on every page load (the snapshot is only
    rebuilt every 15 min, and not at all while the market is closed). Last price: snapshot row,
    else last raw close in the local store."""
    rows = {r["symbol"]: r for r in snap.get("rows", [])}
    asof = pd.Timestamp(snap.get("asof") or now_et().date())
    out = []
    for p in journal.open_trades():
        s = p["symbol"]
        last = rows[s]["close"] if s in rows else None
        if last is None:
            try:
                last = float(pd.read_pickle(STORE / "px" / f"{s}.pkl")["close"].iloc[-1])
            except Exception:
                last = None
        stop, ep, init = float(p["stop"]), float(p["entry_price"]), float(p["initial_stop"])
        held = max(int(np.busday_count(pd.Timestamp(p["entry_date"]).date(), asof.date())), 0)
        if last is None:
            status = "NO DATA"
        else:
            status = "STOP REVIEW INDICATION" if last <= stop else "TIME REVIEW" if held >= TIME_EXIT_DAYS else "HOLD"
        met = journal.trade_metrics(p, last) if last is not None else {}
        out.append({"id": p["id"], "symbol": s, "entry": ep, "shares": float(p["shares"]),
                    "last": last, "stop": stop, "held": held, "status": status, "tags": p.get("tags") or "",
                    "pnl": met.get("pnl"), "r_now": met.get("r"), "planned_r": met.get("planned_r"),
                    "modeled_costs": met.get("modeled_costs"), "paid_costs": met.get("paid_costs"),
                    "estimated_costs": met.get("estimated_costs"), "net_r_denominator": met.get("net_r_denominator")})
    return out


# ----------------------------- SERVER ---------------------------------------
STATUS = {"started": None, "last_poll": None, "last_successful_poll": None, "last_poll_secs": None,
          "last_daily": None, "last_error": None, "last_refresh_error": None,
          "last_refresh_error_at": None, "consecutive_failures": 0, "recent_errors": [], "busy": None}
_job_lock = threading.Lock()


def runtime_state():
    saved = reliability.load_json(RUNTIME, {}) or {}
    out = {**saved}
    for k, v in STATUS.items():
        out[k] = v.isoformat(timespec="seconds") if isinstance(v, datetime) else v
    out["snapshot_version"] = snap_version()
    return out


def save_runtime():
    reliability.atomic_write_json(RUNTIME, runtime_state())


def next_poll(t=None):
    t = t or now_et()
    d = t
    for _ in range(8):
        if d.weekday() < 5:
            first = d.replace(hour=9, minute=45, second=0, microsecond=0)
            if t < first:
                return first
            if t < d.replace(hour=16, minute=0, second=0, microsecond=0):
                return t.replace(second=0, microsecond=0) + timedelta(minutes=15 - t.minute % 15)
        d = (d + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        t = d
    return None


def fmt_dt(dt):
    return None if dt is None else f"{dt:%a %d %b %H:%M} ET / {dt.astimezone(WIB):%H:%M} WIB"


def job_poll(cfg):
    if not _job_lock.acquire(blocking=False):
        return False
    STATUS["busy"] = "live"
    save_runtime()
    try:
        poll(cfg)
        STATUS["last_poll"] = now_et()
        STATUS["last_successful_poll"] = STATUS["last_poll"]
        STATUS["last_error"] = None
        STATUS["last_refresh_error"] = None
        STATUS["consecutive_failures"] = 0
    except Exception as e:
        at = now_et()
        msg = f"{at:%Y-%m-%d %H:%M:%S} ET poll: {type(e).__name__}: {e}"
        STATUS["last_error"] = msg
        STATUS["last_refresh_error"] = msg
        STATUS["last_refresh_error_at"] = at
        STATUS["consecutive_failures"] = int(STATUS.get("consecutive_failures") or 0) + 1
        STATUS["recent_errors"] = ([msg] + list(STATUS.get("recent_errors") or []))[:10]
        apimeter.record_application_error(
            "cockpit_poll", msg, "Entire live cockpit refresh",
            "The refresh failed and the last successful snapshot was retained. Live quotes, valuations, regime, rankings and alerts may be stale until a later poll succeeds.",
            request="scheduled/manual live refresh")
        traceback.print_exc()
    finally:
        STATUS["busy"] = None
        save_runtime()
        _job_lock.release()
    return True


def job_daily(cfg):
    if not _job_lock.acquire(blocking=False):
        return False
    STATUS["busy"] = "daily"
    save_runtime()
    old = sys.argv
    try:
        import swing_dashboard as sd
        sys.argv = ["swing_dashboard.py", "--no-open", "--universe", cfg.universe,
                    "--account", str(cfg.account), "--risk", str(cfg.risk),
                    "--max-pos", str(cfg.max_pos), "--stop", str(cfg.stop),
                    "--commission-per-share", str(cfg.commission_per_share),
                    "--min-commission", str(cfg.min_commission)]
        sd.main()
        STATUS["last_daily"] = now_et()
        journal.import_signals_log()
    except BaseException as e:
        at = now_et()
        msg = f"{at:%Y-%m-%d %H:%M:%S} ET daily: {type(e).__name__}: {e}"
        STATUS["last_error"] = msg
        STATUS["last_refresh_error"] = msg
        STATUS["last_refresh_error_at"] = at
        STATUS["consecutive_failures"] = int(STATUS.get("consecutive_failures") or 0) + 1
        STATUS["recent_errors"] = ([msg] + list(STATUS.get("recent_errors") or []))[:10]
        apimeter.record_application_error(
            "cockpit_daily", msg, "Daily dashboard rebuild",
            "The daily rebuild failed. The prior generated daily dashboard/report remains in place; SQLite journal, positions, watchlist and history are unchanged.",
            request="manual/scheduled daily rebuild")
    finally:
        sys.argv = old
        STATUS["busy"] = None
        save_runtime()
        _job_lock.release()
    return True


def scheduler(cfg):
    job_poll(cfg)
    last_slot, final_day, daily_day = None, None, None
    while True:
        t = now_et()
        if t.weekday() < 5:
            m = t.hour * 60 + t.minute
            slot = (t.date(), m // 15)
            if 585 <= m <= 960 and slot != last_slot:
                last_slot = slot
                job_poll(cfg)
            if m >= 980 and final_day != t.date():
                final_day = t.date()
                job_poll(cfg)
            if m >= 1110 and daily_day != t.date():
                daily_day = t.date()
                job_daily(cfg)
                job_poll(cfg)
        time.sleep(20)


def snap_version():
    return str(int(SNAP.stat().st_mtime)) if SNAP.exists() else "0"


class Handler(BaseHTTPRequestHandler):
    cfg = None
    server_version = "SwingCockpit"

    def log_message(self, fmt, *a):
        if self.path.startswith(("/api/version", "/api/meta")):
            return
        sys.stderr.write(f"[{now_et():%H:%M:%S} ET] {fmt % a}\n")

    def _auth(self):
        if self.cfg.no_auth:
            return True
        h = self.headers.get("Authorization", "")
        if not h.startswith("Basic "):
            return False
        try:
            u, _, p = base64.b64decode(h[6:]).decode("utf-8").partition(":")
        except Exception:
            return False
        return hmac.compare_digest(u, self.cfg.user) and hmac.compare_digest(p, self.cfg.password)

    def _send(self, code, body, ctype="text/html; charset=utf-8", extra=None):
        b = body.encode("utf-8") if isinstance(body, str) else body
        self.send_response(code)
        for k, v in {"Content-Type": ctype, "Content-Length": str(len(b)), "Cache-Control": "no-store",
                     "X-Swing-Cockpit-Version": release.RELEASE_VERSION,
                     "X-Content-Type-Options": "nosniff", "Referrer-Policy": "no-referrer",
                     "X-Frame-Options": "DENY", **(extra or {})}.items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(b)

    def _json(self, code, obj):
        self._send(code, json.dumps(obj, default=str), "application/json")

    def _with_nav(self, page):
        """Inject the cockpit menu + status line into a standalone HTML page (daily dashboard, reports)."""
        bar = (f"<style>{CSS}#ck.inj{{min-height:0;padding:8px 14px 0}}</style>"
               f"<div id='ck' class='inj'><div class='nav'><b>Swing Cockpit {VERSION}</b><a href='/live'>Live</a>"
               f"<a href='/journal'>Journal</a><a href='/signals'>Signals</a><a href='/daily'>Daily</a>"
               f"<a href='/reports'>Reports</a><a href='/errors'>Errors</a>{NAV_SEARCH}<span id='ck-msg' aria-live='polite'></span></div>{META_BAR}</div>")
        js = f"<script>{JS}</script>"
        i = page.find("<body")
        j = page.find(">", i) + 1 if i >= 0 else 0
        page = page[:j] + bar + page[j:]
        k = page.rfind("</body>")
        return page[:k] + js + page[k:] if k >= 0 else page + js

    def _simple(self, title, inner):
        return (f"<!doctype html><html><head><meta charset='utf-8'><title>{E(title)}</title><style>body{{margin:0}}{CSS}</style>"
                f"</head><body><div id='ck'><div class='nav'><b>Swing Cockpit {VERSION}</b><a href='/live'>Live</a>"
                f"<a href='/journal'>Journal</a><a href='/signals'>Signals</a><a href='/daily'>Daily</a>"
                f"<a href='/reports'>Reports</a><a href='/errors'>Errors</a>{NAV_SEARCH}<span id='ck-msg' aria-live='polite'></span></div>{META_BAR}{inner}</div>"
                f"<script>{JS}</script></body></html>")

    def do_GET(self):
        p = urlparse(self.path).path.rstrip("/") or "/"
        if p == "/healthz":
            return self._send(200, "ok", "text/plain")
        if not self._auth():
            return self._send(401, "Authentication required", "text/plain",
                              {"WWW-Authenticate": 'Basic realm="swing", charset="UTF-8"'})
        if p == "/":
            return self._send(302, "", extra={"Location": "/live"})
        if p == "/live":
            if not SNAP.exists():
                return self._send(200, self._simple("Starting", "<p style='padding:12px'>Building first snapshot "
                                                    "(first start downloads sector data, a few minutes). "
                                                    "This page does not auto-refresh: reload in a minute.</p>"))
            snap = reliability.load_json(SNAP, {}) or {}
            if not snap:
                return self._send(503, self._simple("Starting", "<div class='banner err'>Snapshot is unreadable; the last refresh error is available at /api/status.</div>"))
            status = {"version": snap_version(), "next_poll": fmt_dt(next_poll()), "runtime": runtime_state()}
            try:
                snap["positions"] = live_positions(snap)
            except Exception as e:
                print(f"[warn] positions: {e}", file=sys.stderr)
            return self._send(200, render(snap, wl_get(), alerts_get(snap["asof"]), status))
        if p == "/daily":
            f = Path("dashboard.html")
            return self._send(200, self._with_nav(f.read_text(encoding="utf-8")) if f.exists()
                              else self._simple("Daily", "<p style='padding:12px'>Not built yet - use Rebuild daily on /live.</p>"))
        if p == "/reports":
            files = sorted(REPORTS.glob("*.*"), reverse=True) if REPORTS.exists() else []
            li = "".join(f"<li><a href='/reports/{E(f.name)}'>{E(f.name)}</a></li>" for f in files
                         if re.match(r"^[\w\-.]+\.(html|csv)$", f.name))
            return self._send(200, self._simple("Reports", f"<ul>{li or '<li>none</li>'}</ul>"))
        if p.startswith("/reports/"):
            name = p.split("/", 2)[2]
            f = (REPORTS / name).resolve()
            if not re.match(r"^[\w\-.]+\.(html|csv)$", name) or f.parent != REPORTS.resolve() or not f.exists():
                return self._send(404, "not found", "text/plain")
            if name.endswith(".csv"):
                return self._send(200, f.read_bytes(), "text/csv; charset=utf-8")
            return self._send(200, self._with_nav(f.read_text(encoding="utf-8")))
        if p == "/errors":
            from urllib.parse import parse_qs
            query = parse_qs(urlparse(self.path).query)
            outcome = (query.get("outcome") or [""])[0]
            source = (query.get("source") or [""])[0]
            severity = (query.get("severity") or [""])[0].upper()
            outcome = outcome if outcome in ("UNRESOLVED", "RECOVERED_BY_RETRY") else ""
            source = source if source in ("leeway_api", "cockpit_poll", "cockpit_daily") else ""
            severity = severity if severity in ("ERROR", "WARNING", "INFO") else ""
            events = apimeter.error_events(200, outcome=outcome or None, source=source or None,
                                           severity=severity or None)
            snap = reliability.load_json(SNAP, {}) or {}
            return self._send(200, self._simple("Errors", render_error_log(
                events, snap, runtime_state(), outcome, source, severity)))
        if p == "/errors.csv":
            return self._send(200, apimeter.error_csv(), "text/csv; charset=utf-8",
                              {"Content-Disposition": "attachment; filename=swing_cockpit_error_log.csv"})
        if p == "/stock" or p.startswith("/stock/"):
            from urllib.parse import parse_qs, quote
            q = parse_qs(urlparse(self.path).query)
            raw = (q.get("symbol") or [""])[0] if p == "/stock" else p.split("/", 2)[2]
            try:
                sym = journal.norm_symbol(raw)
            except ValueError:
                return self._send(400, self._simple("Stock", "<p style='padding:12px'>Invalid ticker.</p>"))
            if p == "/stock":
                return self._send(302, "", extra={"Location": "/stock/" + quote(sym.replace(".US", ""))})
            rng = (q.get("range") or ["6m"])[0]
            try:
                d = stock_data(sym, self.cfg, rng)
            except Exception as e:
                traceback.print_exc()
                return self._send(200, self._simple(sym, f"<div class='banner err'>Could not load {E(sym)}: "
                                                         f"{E(type(e).__name__)}: {E(str(e))}</div>"))
            if d is None:
                return self._send(404, self._simple(sym, f"<p style='padding:12px'>No local data for {E(sym)}.</p>"))
            return self._send(200, self._simple(sym.replace(".US", ""), stockpage.render_stock(d)))
        if p == "/journal":
            snap = reliability.load_json(SNAP, {}) if SNAP.exists() else {}
            have = {r["symbol"] for r in snap.get("rows", [])}
            for pos in live_positions(snap):          # last price for trades outside the top 20
                if pos["symbol"] not in have and pos["last"] is not None:
                    snap.setdefault("rows", []).append({"symbol": pos["symbol"], "close": pos["last"]})
            return self._send(200, self._simple("Journal", journal.render_journal(snap)))
        if p == "/journal.csv":
            return self._send(200, journal.journal_csv(), "text/csv; charset=utf-8",
                              {"Content-Disposition": "attachment; filename=paper_journal.csv"})
        if p == "/signals":
            from urllib.parse import parse_qs
            src = (parse_qs(urlparse(self.path).query).get("source") or ["daily"])[0]
            src = src if src in ("daily", "live", "all") else "daily"
            try:
                journal.import_signals_log()
                fwd = journal.forward_table(store_px, store_sector, store_px("SPY.US"))
                inner = journal.render_signals(fwd, src)
            except Exception as e:
                inner = f"<div class='banner err'>Signal stats failed: {E(type(e).__name__)}: {E(str(e))}</div>"
            return self._send(200, self._simple("Signals", inner))
        if p == "/alerts.csv":
            df = pd.DataFrame(alerts_get(limit=100000))
            return self._send(200, df.to_csv(index=False), "text/csv; charset=utf-8")
        if p == "/api/version":
            return self._json(200, {"version": snap_version(), "release": release.release_info()})
        if p == "/api/meta":
            if not OFFLINE and apimeter.balance_stale():
                threading.Thread(target=apimeter.refresh_balance, args=(_get,), daemon=True).start()
            lp = STATUS.get("last_poll")
            return self._json(200, {"api": apimeter.snapshot(), "version": snap_version(),
                                    "release": release.release_info(),
                                    "last_poll": None if lp is None else f"{lp:%H:%M} ET",
                                    "last_poll_secs": STATUS.get("last_poll_secs"), "busy": STATUS.get("busy"),
                                    "freshness": (reliability.load_json(SNAP, {}) or {}).get("freshness"),
                                    "runtime": runtime_state(),
                                    "server_ms": int(time.time() * 1000)})
        if p == "/api/watchlist":
            return self._json(200, wl_get())
        if p == "/api/portfolio":
            snap = reliability.load_json(SNAP, {}) or {}
            prices = {r["symbol"]: r.get("close") for r in snap.get("rows", [])}
            return self._json(200, journal.portfolio_summary(self.cfg.account, prices))
        if p == "/api/status":
            s = runtime_state()
            s.update(now=fmt_dt(now_et()), next_poll=fmt_dt(next_poll()), version=VERSION,
                     release=release.release_info(),
                     freshness=(reliability.load_json(SNAP, {}) or {}).get("freshness"),
                     api=apimeter.snapshot(), error_log=apimeter.error_summary())
            return self._json(200, s)
        if p == "/api/errors":
            from urllib.parse import parse_qs
            query = parse_qs(urlparse(self.path).query)
            outcome = (query.get("outcome") or [""])[0]
            source = (query.get("source") or [""])[0]
            severity = (query.get("severity") or [""])[0].upper()
            try:
                limit = int((query.get("limit") or ["200"])[0])
            except ValueError:
                limit = 200
            return self._json(200, {"summary": apimeter.error_summary(),
                                    "events": apimeter.error_events(limit, outcome or None, source or None,
                                                                   severity or None)})
        self._send(404, "not found", "text/plain")

    def _trades(self, p, body):
        snap = json.loads(SNAP.read_text()) if SNAP.exists() else {}
        spy_last = next((i["last"] for i in snap.get("indexes", []) if i["symbol"] == "SPY"), None)
        today = now_et().date()
        stamp = now_et().isoformat(timespec="seconds")
        try:
            if p == "/api/trades/open":
                sym = journal.norm_symbol(body.get("symbol"))
                row = next((r for r in snap.get("rows", []) if r["symbol"] == sym), None)
                tid = journal.open_trade(body, row, spy_last, (snap.get("regime") or {}).get("label"), today, stamp,
                                         account=self.cfg.account, risk_pct=self.cfg.risk,
                                         slippage_bps=self.cfg.slippage_bps,
                                         commission_per_share=self.cfg.commission_per_share,
                                         min_commission=self.cfg.min_commission)
                return self._json(200, {"ok": True, "id": tid})
            m = re.match(r"^/api/trades/(\d+)/(close|stop|delete)$", p)
            if not m:
                return self._json(404, {"ok": False, "error": "not found"})
            tid, act = int(m.group(1)), m.group(2)
            if act == "close":
                journal.close_trade(tid, body.get("exit_price"), body.get("exit_reason"), body.get("exit_date"),
                                    spy_last, today, stamp, exit_source="MANUAL_EXPLICIT", apply_slippage=False)
            elif act == "stop":
                journal.move_stop(tid, body.get("stop"), today.isoformat())
            else:
                t = journal.get_trade(tid)
                if not t or t["status"] != "CLOSED":
                    raise ValueError("only closed trades can be deleted (close it first)")
                journal.delete_trade(tid)
            return self._json(200, {"ok": True})
        except ValueError as e:
            return self._json(400, {"ok": False, "error": str(e)})

    def _orders(self, p, body):
        snap = reliability.load_json(SNAP, {}) or {}
        spy_last = next((i["last"] for i in snap.get("indexes", []) if i["symbol"] == "SPY"), None)
        today, stamp = now_et().date(), now_et().isoformat(timespec="seconds")
        try:
            if p == "/api/orders/plan":
                sym = journal.norm_symbol(body.get("symbol"))
                row = next((r for r in snap.get("rows", []) if r["symbol"] == sym), None)
                oid = journal.plan_order(
                    body, row, (snap.get("regime") or {}).get("label"), today, stamp,
                    (row or {}).get("price_timestamp") or snap.get("quote_time"), self.cfg.account,
                    self.cfg.slippage_bps, self.cfg.commission_per_share, self.cfg.min_commission,
                    self.cfg.risk)
                return self._json(200, {"ok": True, "id": oid, "status": "PLANNED"})
            m = re.match(r"^/api/orders/(\d+)/(fill|cancel)$", p)
            if not m:
                return self._json(404, {"ok": False, "error": "not found"})
            oid, action = int(m.group(1)), m.group(2)
            if action == "cancel":
                journal.cancel_order(oid, stamp)
                return self._json(200, {"ok": True, "status": "CANCELLED"})
            tid = journal.fill_order(
                oid, body.get("observed_price"), body.get("fill_date"),
                body.get("fill_source") or "DELAYED_QUOTE_MANUAL", body.get("fill_quote_time"),
                spy_last, today, stamp, apply_slippage=True, account=self.cfg.account, risk_pct=self.cfg.risk)
            return self._json(200, {"ok": True, "status": "FILLED", "trade_id": tid})
        except ValueError as e:
            return self._json(400, {"ok": False, "error": str(e)})

    def do_POST(self):
        if not self._auth():
            return self._send(401, "Authentication required", "text/plain",
                              {"WWW-Authenticate": 'Basic realm="swing", charset="UTF-8"'})
        if self.headers.get("X-Cockpit") != "1":
            return self._json(403, {"ok": False, "error": "missing X-Cockpit header"})
        p = urlparse(self.path).path.rstrip("/")
        try:
            n = min(int(self.headers.get("Content-Length") or 0), 4096)
            body = json.loads(self.rfile.read(n) or b"{}")
        except Exception:
            return self._json(400, {"ok": False, "error": "bad JSON"})
        if p == "/api/watchlist":
            sym = str(body.get("symbol", "")).upper().strip()
            stt = str(body.get("status", "")).upper()
            if not SYM_RE.match(sym) or stt not in ("WATCH", "REVIEW", "IGNORE", "CLEAR", "NOTE"):
                return self._json(400, {"ok": False, "error": "bad symbol or status"})
            sym = sym if "." in sym else sym + ".US"
            if stt == "NOTE":
                cur = wl_get().get(sym)
                wl_set(sym, cur["status"] if cur else "WATCH", str(body.get("note", ""))[:200])
            else:
                wl_set(sym, stt)
            return self._json(200, {"ok": True, "watchlist": wl_get().get(sym)})
        if p.startswith("/api/trades/"):
            return self._trades(p, body)
        if p.startswith("/api/orders/"):
            return self._orders(p, body)
        if p in ("/api/refresh/live", "/api/refresh/daily"):
            if STATUS["busy"]:
                return self._json(409, {"ok": False, "error": f"busy: {STATUS['busy']}"})
            job = job_daily if p.endswith("daily") else job_poll
            threading.Thread(target=lambda: (job(self.cfg), job_poll(self.cfg) if job is job_daily else None),
                             daemon=True).start()
            return self._json(200, {"ok": True})
        self._json(404, {"ok": False, "error": "not found"})


def main():
    global OFFLINE
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8050)
    ap.add_argument("--universe", default="universe.csv")
    ap.add_argument("--account", type=float, default=10_000)
    ap.add_argument("--risk", type=float, default=1.0, help="%% of account risked per trade")
    ap.add_argument("--max-pos", dest="max_pos", type=float, default=25.0, help="max %% of account per position")
    ap.add_argument("--stop", default="structural", choices=["structural", "atr", "sma20"])
    ap.add_argument("--slippage-bps", type=float, default=float(os.getenv("PAPER_SLIPPAGE_BPS", "5")))
    ap.add_argument("--commission-per-share", type=float, default=float(os.getenv("PAPER_COMMISSION_PER_SHARE", "0.005")))
    ap.add_argument("--min-commission", type=float, default=float(os.getenv("PAPER_MIN_COMMISSION", "1")))
    ap.add_argument("--quote-delay-min", type=float, default=float(os.getenv("LIVE_QUOTE_DELAY_MINUTES", "15")))
    ap.add_argument("--quote-stale-min", type=float, default=float(os.getenv("QUOTE_STALE_AFTER_MINUTES", "30")))
    ap.add_argument("--webhook")
    ap.add_argument("--webhook-min", dest="webhook_min", default="HIGH", choices=list(PRIO))
    ap.add_argument("--offline", action="store_true")
    ap.add_argument("--no-auth", action="store_true")
    ap.add_argument("--no-scheduler", action="store_true")
    ap.add_argument("--once", action="store_true", help="one poll, print summary, exit")
    cfg = ap.parse_args()
    if min(cfg.slippage_bps, cfg.commission_per_share, cfg.min_commission, cfg.quote_delay_min, cfg.quote_stale_min) < 0:
        ap.error("cost and freshness thresholds must be non-negative")
    OFFLINE = cfg.offline
    cfg.user = os.getenv("DASH_USER", "admin")
    cfg.password = os.getenv("DASH_PASS", "")
    if not Path(cfg.universe).exists():
        sys.exit(f"[STOP] {cfg.universe} not found.")
    if not OFFLINE and not os.getenv("LEEWAY_TOKEN"):
        if not sys.stdin.isatty():
            sys.exit("[STOP] LEEWAY_TOKEN is not set (put it in .env).")
        os.environ["LEEWAY_TOKEN"] = getpass.getpass("LEEWAY_TOKEN (hidden): ").strip()
    migrated = journal.ensure_schema(DB_PATH, backup_before_migrate=True)
    if migrated:
        print("Applied additive v3.3.1 SQLite migration after creating an integrity-checked backup.")
    db().close()
    apimeter.install()
    journal.connect().close()
    n = journal.import_positions_csv(POSITIONS)
    if n:
        print(f"Imported {n} position(s) from positions.csv into paper trades (file renamed to positions.csv.imported)")
    journal.import_signals_log()
    if cfg.once:
        poll(cfg)
        return
    if not cfg.no_auth and len(cfg.password) < 12:
        sys.exit("[STOP] set DASH_PASS (12+ characters) - the cockpit is exposed through cloudflared.")
    Handler.cfg = cfg
    STATUS["started"] = now_et()
    saved = reliability.load_json(RUNTIME, {}) or {}
    for k in ("consecutive_failures", "recent_errors", "last_refresh_error"):
        if k in saved:
            STATUS[k] = saved[k]
    for k in ("last_successful_poll", "last_refresh_error_at"):
        if saved.get(k):
            try:
                STATUS[k] = datetime.fromisoformat(saved[k])
            except (TypeError, ValueError):
                pass
    save_runtime()
    if not cfg.no_scheduler:
        threading.Thread(target=scheduler, args=(cfg,), daemon=True).start()
    print(f"Swing Cockpit {VERSION} on http://{cfg.host}:{cfg.port} (user '{cfg.user}') | next poll {fmt_dt(next_poll())}")
    ThreadingHTTPServer((cfg.host, cfg.port), Handler).serve_forever()


if __name__ == "__main__":
    main()
