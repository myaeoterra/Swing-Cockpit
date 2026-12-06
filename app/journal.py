"""
Swing Cockpit v3 - paper trading (v3.0) + signal research (v3.1).

Storage: the same SQLite file as the watchlist (cockpit.db in /data).
  paper_trades : open/closed paper positions with the context at entry
  signals      : every tagged stock per day (source 'daily' = full-universe EOD screen,
                 'live' = cockpit top-20 confirmed at the close)
Forward returns are computed from the local daily price store (no API calls) and
compared with SPY over the same sessions.

Nothing here is a validated trading system. Small samples (n < 100) are flagged.
"""
from __future__ import annotations

import hashlib, html, json, math, os, re, sqlite3, threading
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import reliability

DB_PATH = Path("cockpit.db")
LOCK = threading.Lock()
HORIZONS = (5, 10, 20)
MIN_N = 100
EXIT_REASONS = ("STOP", "TARGET", "TIME", "EARNINGS", "MANUAL")
ORDER_STATUSES = ("PLANNED", "FILLED", "CANCELLED", "EXPIRED")
SCHEMA_VERSION = 332
SYM_RE = re.compile(r"^[A-Z0-9][A-Z0-9.\-]{0,14}$")
E = html.escape
NO_OPEN = ("<tr><td colspan=15 class='mut'>No filled open paper positions. Create a planned order on /live "
           "and then record or model its fill, or use the explicit-fill form above.</td></tr>")
NO_CLOSED = "<tr><td colspan=17 class='mut'>None yet.</td></tr>"
NO_ROWS = "<tr><td colspan=11 class='mut'>none</td></tr>"

SCHEMA = """
CREATE TABLE IF NOT EXISTS paper_trades(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  symbol TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('OPEN','CLOSED')),
  entry_date TEXT NOT NULL, entry_price REAL NOT NULL, shares REAL NOT NULL,
  stop REAL NOT NULL, initial_stop REAL NOT NULL,
  tags TEXT DEFAULT '', priority TEXT, mqs REAL, regime TEXT, sector TEXT,
  spy_entry REAL, note TEXT DEFAULT '', opened_at TEXT,
  exit_date TEXT, exit_price REAL, exit_reason TEXT, spy_exit REAL, closed_at TEXT,
  order_id INTEGER, planned_entry REAL, planned_stop REAL, planned_shares REAL,
  planned_risk REAL, planned_target_2r REAL,
  entry_commission REAL NOT NULL DEFAULT 0, exit_commission REAL NOT NULL DEFAULT 0,
  entry_slippage REAL NOT NULL DEFAULT 0, exit_slippage REAL NOT NULL DEFAULT 0,
  fill_source TEXT, fill_quote_time TEXT, exit_source TEXT,
  score_version TEXT, mqs_base REAL, earnings_adjustment REAL,
  stop_effective_date TEXT, last_evaluated_date TEXT,
  actual_initial_risk REAL, max_risk_budget REAL,
  cost_policy TEXT, slippage_bps REAL, commission_per_share REAL, min_commission REAL,
  entry_cost_status TEXT, exit_cost_status TEXT,
  entry_bar_policy TEXT, entry_bar_stop_status TEXT, stop_eligible_date TEXT);
CREATE INDEX IF NOT EXISTS ix_pt_status ON paper_trades(status);
CREATE TABLE IF NOT EXISTS paper_orders(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  symbol TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('PLANNED','FILLED','CANCELLED','EXPIRED')),
  order_type TEXT NOT NULL CHECK(order_type IN ('MARKET_NEXT_OPEN','BUY_STOP','LIMIT')),
  planned_date TEXT NOT NULL, planned_entry REAL NOT NULL, planned_stop REAL NOT NULL,
  planned_shares REAL NOT NULL, planned_risk REAL NOT NULL, planned_target_2r REAL,
  quote_time TEXT, quote_delay_min REAL,
  tags TEXT DEFAULT '', priority TEXT, mqs REAL, mqs_base REAL,
  earnings_adjustment REAL, score_version TEXT, regime TEXT, sector TEXT,
  slippage_bps REAL NOT NULL DEFAULT 5, commission_per_share REAL NOT NULL DEFAULT 0.005,
  min_commission REAL NOT NULL DEFAULT 1,
  note TEXT DEFAULT '', created_at TEXT NOT NULL,
  fill_date TEXT, fill_price REAL, fill_source TEXT, fill_quote_time TEXT,
  fill_commission REAL, fill_slippage REAL, trade_id INTEGER, filled_at TEXT,
  cancelled_at TEXT, first_eligible_session TEXT,
  intent_mode TEXT NOT NULL DEFAULT 'LIVE_INTENT', entry_bar_policy TEXT,
  max_risk_budget REAL, cost_policy TEXT);
CREATE INDEX IF NOT EXISTS ix_po_status ON paper_orders(status);
CREATE TABLE IF NOT EXISTS signals(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  day TEXT NOT NULL, symbol TEXT NOT NULL, tag TEXT NOT NULL, combo TEXT NOT NULL,
  source TEXT NOT NULL, mqs REAL, priority TEXT, regime TEXT, close_raw REAL,
  score_version TEXT, mqs_base REAL, earnings_adjustment REAL,
  UNIQUE(day, symbol, tag, source));
CREATE INDEX IF NOT EXISTS ix_sig_day ON signals(day);
CREATE INDEX IF NOT EXISTS ix_sig_sym ON signals(symbol);
CREATE TABLE IF NOT EXISTS mqs_history(
  day TEXT NOT NULL, symbol TEXT NOT NULL, mqs REAL, rank INTEGER, reason TEXT,
  mqs_base REAL, earnings_adjustment REAL, score_version TEXT, components_json TEXT,
  PRIMARY KEY(day, symbol));
CREATE TABLE IF NOT EXISTS app_meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
"""

MIGRATION_COLUMNS = {
    "paper_trades": {
        "order_id": "INTEGER", "planned_entry": "REAL", "planned_stop": "REAL",
        "planned_shares": "REAL", "planned_risk": "REAL", "planned_target_2r": "REAL",
        "entry_commission": "REAL NOT NULL DEFAULT 0", "exit_commission": "REAL NOT NULL DEFAULT 0",
        "entry_slippage": "REAL NOT NULL DEFAULT 0", "exit_slippage": "REAL NOT NULL DEFAULT 0",
        "fill_source": "TEXT", "fill_quote_time": "TEXT", "exit_source": "TEXT",
        "score_version": "TEXT", "mqs_base": "REAL", "earnings_adjustment": "REAL",
        "stop_effective_date": "TEXT", "last_evaluated_date": "TEXT",
        "actual_initial_risk": "REAL", "max_risk_budget": "REAL",
        "cost_policy": "TEXT", "slippage_bps": "REAL", "commission_per_share": "REAL",
        "min_commission": "REAL", "entry_cost_status": "TEXT", "exit_cost_status": "TEXT",
        "entry_bar_policy": "TEXT", "entry_bar_stop_status": "TEXT", "stop_eligible_date": "TEXT",
    },
    "signals": {
        "score_version": "TEXT", "mqs_base": "REAL", "earnings_adjustment": "REAL",
    },
    "mqs_history": {
        "mqs_base": "REAL", "earnings_adjustment": "REAL", "score_version": "TEXT",
        "components_json": "TEXT",
    },
    "paper_orders": {
        "first_eligible_session": "TEXT", "intent_mode": "TEXT NOT NULL DEFAULT 'LIVE_INTENT'",
        "entry_bar_policy": "TEXT", "max_risk_budget": "REAL", "cost_policy": "TEXT",
    },
}

_schema_ready = set()


def database_sha256(path=None):
    path = Path(path or DB_PATH)
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def backup_database(path=None, out_dir=Path("backups"), label="backup"):
    """Create an online, integrity-checked SQLite backup and return its path."""
    path, out_dir = Path(path or DB_PATH), Path(out_dir)
    if not path.exists():
        raise FileNotFoundError(path)
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S-%f")
    dest = out_dir / f"{path.stem}-{label}-{stamp}.db"
    src = sqlite3.connect(path, timeout=30)
    dst = sqlite3.connect(dest)
    try:
        src.backup(dst)
        ok = dst.execute("PRAGMA integrity_check").fetchone()[0]
        if ok != "ok":
            raise RuntimeError(f"backup integrity_check failed: {ok}")
    finally:
        dst.close(); src.close()
    manifest = {"source": str(path), "backup": str(dest), "created_at": datetime.now().isoformat(timespec="seconds"),
                "sha256": database_sha256(dest), "size": dest.stat().st_size}
    reliability.atomic_write_json(dest.with_suffix(".json"), manifest)
    return dest


def ensure_schema(path=None, backup_before_migrate=True):
    """Apply only additive migrations; back up an existing database before first change."""
    path = Path(path or DB_PATH)
    key = str(path.resolve())
    if key in _schema_ready:
        return False
    path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(path, timeout=30)
    try:
        existing_tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        missing = []
        for table, columns in MIGRATION_COLUMNS.items():
            if table not in existing_tables:
                continue
            have = {r[1] for r in con.execute(f"PRAGMA table_info({table})")}
            missing.extend((table, name, decl) for name, decl in columns.items() if name not in have)
        needs = bool(missing or (path.exists() and existing_tables and "paper_orders" not in existing_tables))
        con.close()
        if needs and backup_before_migrate:
            backup_database(path, path.parent / "backups", "pre-v332-migration")
        con = sqlite3.connect(path, timeout=30)
        con.executescript(SCHEMA)
        for table, name, decl in missing:
            con.execute(f"ALTER TABLE {table} ADD COLUMN {name} {decl}")
        # Backfill audit fields without altering old financial outcomes.
        con.execute("UPDATE paper_trades SET planned_entry=COALESCE(planned_entry,entry_price),"
                    "planned_stop=COALESCE(planned_stop,initial_stop),planned_shares=COALESCE(planned_shares,shares),"
                    "planned_risk=COALESCE(planned_risk,(entry_price-initial_stop)*shares),"
                    "fill_source=COALESCE(fill_source,'LEGACY_EXPLICIT_FILL'),"
                    "stop_effective_date=COALESCE(stop_effective_date,entry_date),"
                    "last_evaluated_date=COALESCE(last_evaluated_date,entry_date),"
                    "cost_policy=COALESCE(cost_policy,'legacy-default-assumed'),"
                    "slippage_bps=COALESCE(slippage_bps,5),commission_per_share=COALESCE(commission_per_share,0.005),"
                    "min_commission=COALESCE(min_commission,1),entry_cost_status=COALESCE(entry_cost_status,'LEGACY_RECORDED'),"
                    "exit_cost_status=COALESCE(exit_cost_status,CASE WHEN status='CLOSED' THEN 'LEGACY_RECORDED' ELSE 'ESTIMATED' END),"
                    "entry_bar_policy=COALESCE(entry_bar_policy,'LEGACY_NO_SAME_BAR_REPLAY'),"
                    "entry_bar_stop_status=COALESCE(entry_bar_stop_status,'LEGACY_NOT_REPLAYED'),"
                    "stop_eligible_date=COALESCE(stop_eligible_date,entry_date)")
        if "paper_orders" in {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}:
            for oid, typ, planned, created, first in con.execute(
                    "SELECT id,order_type,planned_date,created_at,first_eligible_session FROM paper_orders"):
                if first:
                    continue
                try:
                    d = date.fromisoformat(str(planned)[:10])
                    eligible = reliability.next_weekday(d).isoformat()
                except Exception:
                    eligible = str(planned)[:10]
                policy = ("SAME_BAR_AMBIGUOUS_NOT_MODELED" if typ == "BUY_STOP" else
                          "SAME_BAR_ORDERED_PATH_ACTIVE" if typ == "LIMIT" else "SAME_BAR_ACTIVE_FROM_OPEN")
                con.execute("UPDATE paper_orders SET first_eligible_session=?,intent_mode=COALESCE(intent_mode,'LIVE_INTENT'),"
                            "entry_bar_policy=COALESCE(entry_bar_policy,?),cost_policy=COALESCE(cost_policy,'legacy-order-policy') WHERE id=?",
                            (eligible, policy, oid))
        con.execute("INSERT OR REPLACE INTO app_meta(key,value) VALUES('schema_version',?)", (str(SCHEMA_VERSION),))
        con.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
        con.commit()
        if con.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
            raise RuntimeError("database integrity_check failed after migration")
    finally:
        con.close()
    _schema_ready.add(key)
    return needs


def connect():
    ensure_schema(DB_PATH)
    con = sqlite3.connect(DB_PATH, timeout=15, check_same_thread=False)
    con.row_factory = sqlite3.Row
    return con


def _rows(sql, args=()):
    with LOCK:
        con = connect()
        try:
            return [dict(r) for r in con.execute(sql, args).fetchall()]
        finally:
            con.close()


def _exec(sql, args=(), many=False):
    with LOCK:
        con = connect()
        try:
            cur = con.executemany(sql, args) if many else con.execute(sql, args)
            con.commit()
            return cur.lastrowid, cur.rowcount
        finally:
            con.close()


def norm_symbol(s):
    s = str(s or "").upper().strip()
    if not SYM_RE.match(s):
        raise ValueError("bad symbol")
    return s if "." in s else s + ".US"


def _num(x, name, positive=True):
    try:
        v = float(x)
    except (TypeError, ValueError):
        raise ValueError(f"{name} must be a number")
    if not math.isfinite(v) or (positive and v <= 0):
        raise ValueError(f"{name} must be > 0")
    return v


def _day(x, today):
    try:
        d = date.fromisoformat(str(x)[:10])
    except ValueError:
        raise ValueError("date must be YYYY-MM-DD")
    if d > today:
        raise ValueError("date cannot be in the future")
    return d.isoformat()


def _aware_datetime(value, name="timestamp"):
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        raise ValueError(f"{name} must be ISO-8601 with a timezone")
    if dt.tzinfo is None:
        raise ValueError(f"{name} must include a timezone")
    return dt


# ----------------------------- v3.0 PAPER TRADES ----------------------------
def planned_orders():
    return _rows("SELECT * FROM paper_orders WHERE status='PLANNED' ORDER BY planned_date,id")


def all_orders(limit=500):
    return _rows("SELECT * FROM paper_orders ORDER BY id DESC LIMIT ?", (int(limit),))


def get_order(oid):
    rows = _rows("SELECT * FROM paper_orders WHERE id=?", (int(oid),))
    return rows[0] if rows else None


def _portfolio_summary_connection(con, account):
    """Connection-local summary used for an atomic fill-time buying-power check."""
    planned = [dict(r) for r in con.execute("SELECT * FROM paper_orders WHERE status='PLANNED'")]
    opened = [dict(r) for r in con.execute("SELECT * FROM paper_trades WHERE status='OPEN'")]
    closed = [dict(r) for r in con.execute("SELECT * FROM paper_trades WHERE status='CLOSED'")]
    realized = sum((trade_metrics(t)["pnl"] or 0) for t in closed)
    open_capital = sum(float(t["entry_price"]) * float(t["shares"]) + float(t.get("entry_commission") or 0)
                       for t in opened)
    planned_capital = sum(float(o["planned_entry"]) * float(o["planned_shares"]) +
                          reliability.modeled_commission(o["planned_shares"], o["commission_per_share"], o["min_commission"])
                          for o in planned)
    return {"available_cash": float(account) + realized - open_capital - planned_capital,
            "planned": planned, "open_capital": open_capital, "planned_capital": planned_capital}


def plan_order(body, ctx_row, regime, today, now_txt, quote_time, account,
               slippage_bps=reliability.DEFAULT_SLIPPAGE_BPS,
               commission_per_share=reliability.DEFAULT_COMMISSION_PER_SHARE,
               min_commission=reliability.DEFAULT_MIN_COMMISSION,
               risk_pct=1.0):
    """Store an intent only. A plan never becomes a position without a distinct fill event."""
    sym = norm_symbol(body.get("symbol"))
    entry = _num(body.get("entry_price"), "planned entry")
    shares = _num(body.get("shares"), "shares")
    stop = _num(body.get("stop"), "planned stop")
    if stop >= entry:
        raise ValueError("planned stop must be below planned entry (long only)")
    if shares > 1e7:
        raise ValueError("shares too large")
    order_type = str(body.get("order_type") or "MARKET_NEXT_OPEN").upper()
    if order_type not in reliability.ORDER_TYPES:
        raise ValueError("bad order type")
    created = _aware_datetime(now_txt, "created_at")
    d = _day(body.get("planned_date") or created.date().isoformat(), today)
    if d < created.date().isoformat():
        raise ValueError("live order plan date cannot precede order creation date; use the separate research/backtest path for history")
    if _rows("SELECT id FROM paper_orders WHERE status='PLANNED' AND symbol=?", (sym,)):
        raise ValueError(f"{sym} already has a planned order")
    if _rows("SELECT id FROM paper_trades WHERE status='OPEN' AND symbol=?", (sym,)):
        raise ValueError(f"{sym} already has an open paper position")
    account = _num(account, "account")
    risk_pct = _num(risk_pct, "risk percent")
    commission = reliability.modeled_commission(shares, commission_per_share, min_commission)
    commitment = entry * shares + commission
    pf = portfolio_summary(account)
    if commitment > pf["available_cash"] + 1e-9:
        raise ValueError(f"planned order needs ${commitment:,.2f}; available cash is ${pf['available_cash']:,.2f}")
    r = ctx_row or {}
    planned_risk = (entry - stop) * shares
    exit_commission_est = reliability.modeled_commission(shares, commission_per_share, min_commission)
    max_risk_budget = account * risk_pct / 100.0
    if planned_risk + commission + exit_commission_est > max_risk_budget + 1e-9:
        raise ValueError(f"planned initial risk including round-trip commissions is ${planned_risk + commission + exit_commission_est:,.2f}; maximum budget is ${max_risk_budget:,.2f}")
    target_2r = entry + 2 * (entry - stop)
    timing = reliability.order_timing_policy(order_type, created)
    first_eligible = timing["first_eligible_session"]
    if d > created.date().isoformat():
        first_eligible = (reliability.next_weekday(date.fromisoformat(d)).isoformat()
                          if order_type == "MARKET_NEXT_OPEN" else d)
    policy = reliability.cost_policy(slippage_bps, commission_per_share, min_commission)
    quote_delay = None
    if quote_time:
        try:
            q = datetime.fromisoformat(str(quote_time).replace("Z", "+00:00"))
            if q.tzinfo is None:
                q = q.replace(tzinfo=created.tzinfo)
            quote_delay = max((created - q.astimezone(created.tzinfo)).total_seconds() / 60, 0)
        except Exception:
            quote_delay = None
    oid, _ = _exec(
        "INSERT INTO paper_orders(symbol,status,order_type,planned_date,planned_entry,planned_stop,planned_shares,"
        "planned_risk,planned_target_2r,quote_time,quote_delay_min,tags,priority,mqs,mqs_base,earnings_adjustment,"
        "score_version,regime,sector,slippage_bps,commission_per_share,min_commission,note,created_at,"
        "first_eligible_session,intent_mode,entry_bar_policy,max_risk_budget,cost_policy) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (sym, "PLANNED", order_type, d, entry, stop, shares, planned_risk, target_2r, quote_time, quote_delay,
         "+".join(sorted(r.get("tags") or [])) or "NONE", r.get("priority"), r.get("mqs"), r.get("mqs_base"),
         r.get("earnings_adjustment"), r.get("score_version"), regime, r.get("etf") or r.get("sector"),
          float(slippage_bps), float(commission_per_share), float(min_commission),
          str(body.get("note") or "")[:300], created.isoformat(timespec="seconds"), first_eligible,
          reliability.LIVE_INTENT, timing["entry_bar_policy"], max_risk_budget,
          json.dumps(policy, sort_keys=True)))
    return oid


def cancel_order(oid, now_txt):
    order = get_order(oid)
    if not order or order["status"] != "PLANNED":
        raise ValueError("no planned order with that id")
    _exec("UPDATE paper_orders SET status='CANCELLED',cancelled_at=? WHERE id=?", (now_txt, int(oid)))


def fill_order(oid, observed_price, fill_date, fill_source, fill_quote_time,
               spy_entry, today, now_txt, *, apply_slippage=True, account, risk_pct):
    """Explicitly fill a planned order and atomically create the position."""
    order = get_order(oid)
    if not order or order["status"] != "PLANNED":
        raise ValueError("no planned order with that id")
    d = _day(fill_date or today.isoformat(), today)
    if d < order["planned_date"]:
        raise ValueError("fill date before planned date")
    first_eligible = order.get("first_eligible_session") or reliability.next_weekday(date.fromisoformat(order["planned_date"])).isoformat()
    if d < first_eligible:
        raise ValueError(f"fill date precedes first eligible session {first_eligible}; observations before order creation cannot fill a live order")
    source = str(fill_source or "DELAYED_QUOTE_MANUAL")[:60]
    if not source.startswith("MODEL_COMPLETED_DAILY_BAR"):
        created = _aware_datetime(order.get("created_at"), "order created_at")
        observed_at = _aware_datetime(fill_quote_time, "fill observation timestamp")
        recorded_at = _aware_datetime(now_txt, "fill recorded_at")
        if observed_at < created:
            raise ValueError("fill observation timestamp precedes order creation")
        if observed_at > recorded_at + timedelta(minutes=reliability.DEFAULT_QUOTE_FUTURE_TOLERANCE_MINUTES):
            raise ValueError("fill observation timestamp is after the fill recording time")
    model = reliability.model_manual_fill(
        observed_price, order["planned_shares"], side="BUY", apply_slippage=apply_slippage,
        slippage_bps=order["slippage_bps"], commission_per_share=order["commission_per_share"],
        min_commission=order["min_commission"])
    fill = model["fill_price"]
    if order["planned_stop"] >= fill:
        raise ValueError("modeled fill is not above the planned stop")
    account = _num(account, "account")
    risk_pct = _num(risk_pct, "risk percent")
    exit_commission_est = reliability.modeled_commission(
        order["planned_shares"], order["commission_per_share"], order["min_commission"])
    actual_initial_risk = ((fill - order["planned_stop"]) * order["planned_shares"] +
                           model["commission"] + exit_commission_est)
    max_risk_budget = account * risk_pct / 100.0
    if actual_initial_risk > max_risk_budget + 1e-9:
        raise ValueError(f"fill-time initial risk is ${actual_initial_risk:,.2f}; maximum budget is ${max_risk_budget:,.2f}")
    policy = reliability.cost_policy(order["slippage_bps"], order["commission_per_share"], order["min_commission"])
    entry_bar_policy = order.get("entry_bar_policy") or (
        "SAME_BAR_AMBIGUOUS_NOT_MODELED" if order["order_type"] == "BUY_STOP" else
        "SAME_BAR_ORDERED_PATH_ACTIVE" if order["order_type"] == "LIMIT" else "SAME_BAR_ACTIVE_FROM_OPEN")
    ambiguous = entry_bar_policy == "SAME_BAR_AMBIGUOUS_NOT_MODELED"
    stop_eligible_date = reliability.next_weekday(date.fromisoformat(d)).isoformat() if ambiguous else d
    entry_bar_stop_status = "AMBIGUOUS_NOT_MODELED" if ambiguous else "PENDING_COMPLETED_BAR_EVALUATION"
    last_evaluated_date = d if ambiguous else None
    with LOCK:
        con = connect()
        try:
            pf = _portfolio_summary_connection(con, account)
            planned_commitment = (order["planned_entry"] * order["planned_shares"] +
                                  reliability.modeled_commission(order["planned_shares"], order["commission_per_share"], order["min_commission"]))
            available_for_this_order = pf["available_cash"] + planned_commitment
            actual_commitment = fill * order["planned_shares"] + model["commission"]
            if actual_commitment > available_for_this_order + 1e-9:
                raise ValueError(f"fill-time cash needed is ${actual_commitment:,.2f}; available for this order is ${available_for_this_order:,.2f}")
            cur = con.execute(
                "INSERT INTO paper_trades(symbol,status,entry_date,entry_price,shares,stop,initial_stop,tags,priority,mqs,"
                "regime,sector,spy_entry,note,opened_at,order_id,planned_entry,planned_stop,planned_shares,planned_risk,"
                "planned_target_2r,entry_commission,entry_slippage,fill_source,fill_quote_time,score_version,mqs_base,"
                "earnings_adjustment,stop_effective_date,last_evaluated_date,actual_initial_risk,max_risk_budget,"
                "cost_policy,slippage_bps,commission_per_share,min_commission,entry_cost_status,exit_cost_status,"
                "entry_bar_policy,entry_bar_stop_status,stop_eligible_date) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (order["symbol"], "OPEN", d, fill, order["planned_shares"], order["planned_stop"], order["planned_stop"],
                 order["tags"], order["priority"], order["mqs"], order["regime"], order["sector"], spy_entry,
                 order["note"], now_txt, order["id"], order["planned_entry"], order["planned_stop"],
                 order["planned_shares"], order["planned_risk"], order["planned_target_2r"], model["commission"],
                 model["slippage_cost"], source, fill_quote_time, order["score_version"], order["mqs_base"],
                  order["earnings_adjustment"], d, last_evaluated_date, actual_initial_risk, max_risk_budget,
                  json.dumps(policy, sort_keys=True), order["slippage_bps"], order["commission_per_share"],
                  order["min_commission"], "MODELED_PAID", "ESTIMATED", entry_bar_policy,
                  entry_bar_stop_status, stop_eligible_date))
            tid = cur.lastrowid
            changed = con.execute(
                "UPDATE paper_orders SET status='FILLED',fill_date=?,fill_price=?,fill_source=?,fill_quote_time=?,"
                "fill_commission=?,fill_slippage=?,trade_id=?,filled_at=? WHERE id=? AND status='PLANNED'",
                (d, fill, source, fill_quote_time, model["commission"], model["slippage_cost"], tid, now_txt, int(oid)))
            if changed.rowcount != 1:
                raise ValueError("order was already processed")
            con.commit()
            return tid
        except Exception:
            con.rollback()
            raise
        finally:
            con.close()


def open_trade(body, ctx_row, spy_last, regime, today, now_txt, *, account, risk_pct,
               slippage_bps=reliability.DEFAULT_SLIPPAGE_BPS,
               commission_per_share=reliability.DEFAULT_COMMISSION_PER_SHARE,
               min_commission=reliability.DEFAULT_MIN_COMMISSION):
    """Record an already-filled position explicitly (manual/history path, not a trade plan)."""
    sym = norm_symbol(body.get("symbol"))
    entry = _num(body.get("entry_price"), "entry")
    shares = _num(body.get("shares"), "shares")
    stop = _num(body.get("stop"), "stop")
    if stop >= entry:
        raise ValueError("stop must be below entry (long only)")
    if shares > 1e7:
        raise ValueError("shares too large")
    d = _day(body.get("entry_date") or today.isoformat(), today)
    if _rows("SELECT id FROM paper_trades WHERE status='OPEN' AND symbol=?", (sym,)) and not body.get("allow_add"):
        raise ValueError(f"{sym} already has an open paper position")
    r = ctx_row or {}
    account = _num(account, "account")
    risk_pct = _num(risk_pct, "risk percent")
    commission = reliability.modeled_commission(shares, commission_per_share, min_commission)
    exit_commission_est = reliability.modeled_commission(shares, commission_per_share, min_commission)
    commitment = entry * shares + commission
    available = portfolio_summary(account)["available_cash"]
    if commitment > available + 1e-9:
        raise ValueError(f"manual fill needs ${commitment:,.2f}; available cash is ${available:,.2f}")
    actual_initial_risk = (entry - stop) * shares + commission + exit_commission_est
    max_risk_budget = account * risk_pct / 100.0
    if actual_initial_risk > max_risk_budget + 1e-9:
        raise ValueError(f"manual fill initial risk is ${actual_initial_risk:,.2f}; maximum budget is ${max_risk_budget:,.2f}")
    policy = reliability.cost_policy(slippage_bps, commission_per_share, min_commission)
    tid, _ = _exec(
        "INSERT INTO paper_trades(symbol,status,entry_date,entry_price,shares,stop,initial_stop,tags,priority,mqs,"
        "regime,sector,spy_entry,note,opened_at,planned_entry,planned_stop,planned_shares,planned_risk,entry_commission,"
        "fill_source,fill_quote_time,score_version,mqs_base,earnings_adjustment,stop_effective_date,last_evaluated_date,"
        "actual_initial_risk,max_risk_budget,cost_policy,slippage_bps,commission_per_share,min_commission,"
        "entry_cost_status,exit_cost_status,entry_bar_policy,entry_bar_stop_status,stop_eligible_date) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (sym, "OPEN", d, entry, shares, stop, stop, "+".join(sorted(r.get("tags") or [])) or "NONE",
         r.get("priority"), r.get("mqs"), regime, r.get("etf") or r.get("sector"), spy_last,
         str(body.get("note") or "")[:300], now_txt, entry, stop, shares, (entry - stop) * shares, commission,
         str(body.get("fill_source") or "MANUAL_EXPLICIT")[:60], body.get("fill_quote_time"), r.get("score_version"),
          r.get("mqs_base"), r.get("earnings_adjustment"), d, d, actual_initial_risk, max_risk_budget,
          json.dumps(policy, sort_keys=True), float(slippage_bps), float(commission_per_share), float(min_commission),
          "MODELED_PAID", "ESTIMATED", "MANUAL_EXPLICIT_NO_AUTO_SAME_BAR", "NOT_AUTO_MODELED", d))
    return tid


def move_stop(tid, stop, effective_date=None):
    t = get_trade(tid)
    if not t or t["status"] != "OPEN":
        raise ValueError("no open trade with that id")
    stop = _num(stop, "stop")
    if stop >= t["entry_price"] * 10:
        raise ValueError("stop not plausible")
    effective_date = str(effective_date or date.today())[:10]
    _exec("UPDATE paper_trades SET stop=?,stop_effective_date=?,last_evaluated_date=? WHERE id=?",
          (stop, effective_date, effective_date, int(tid)))


def mark_trade_evaluated(tid, day):
    t = get_trade(tid)
    same = bool(t and str(day)[:10] == t.get("entry_date") and
                t.get("entry_bar_stop_status") == "PENDING_COMPLETED_BAR_EVALUATION")
    _exec("UPDATE paper_trades SET last_evaluated_date=?,entry_bar_stop_status=CASE WHEN ? THEN 'EVALUATED_NO_TRIGGER' ELSE entry_bar_stop_status END "
          "WHERE id=? AND status='OPEN'", (str(day)[:10], int(same), int(tid)))


def close_trade(tid, exit_price, reason, exit_date, spy_exit, today, now_txt,
                exit_source="MANUAL_EXPLICIT", apply_slippage=False,
                 slippage_bps=None, commission_per_share=None, min_commission=None):
    t = get_trade(tid)
    if not t or t["status"] != "OPEN":
        raise ValueError("no open trade with that id")
    slippage_bps = float(t.get("slippage_bps") if slippage_bps is None and t.get("slippage_bps") is not None else
                         reliability.DEFAULT_SLIPPAGE_BPS if slippage_bps is None else slippage_bps)
    commission_per_share = float(t.get("commission_per_share") if commission_per_share is None and t.get("commission_per_share") is not None else
                                 reliability.DEFAULT_COMMISSION_PER_SHARE if commission_per_share is None else commission_per_share)
    min_commission = float(t.get("min_commission") if min_commission is None and t.get("min_commission") is not None else
                           reliability.DEFAULT_MIN_COMMISSION if min_commission is None else min_commission)
    model = reliability.model_manual_fill(
        exit_price, t["shares"], side="SELL", apply_slippage=apply_slippage,
        slippage_bps=slippage_bps, commission_per_share=commission_per_share,
        min_commission=min_commission)
    px = model["fill_price"]
    reason = str(reason or "MANUAL").upper()
    if reason not in EXIT_REASONS:
        raise ValueError("bad exit reason")
    d = _day(exit_date or today.isoformat(), today)
    if d < t["entry_date"]:
        raise ValueError("exit date before entry date")
    _exec("UPDATE paper_trades SET status='CLOSED',exit_price=?,exit_reason=?,exit_date=?,spy_exit=?,closed_at=?,"
           "exit_commission=?,exit_slippage=?,exit_source=?,exit_cost_status='MODELED_PAID' WHERE id=?",
          (px, reason, d, spy_exit, now_txt, model["commission"], model["slippage_cost"],
           str(exit_source or "MANUAL_EXPLICIT")[:60], int(tid)))


def close_trade_modeled_stop(tid, model, exit_date, spy_exit, today, now_txt):
    """Close from a completed-bar stop model; `model` must come from model_stop_fill."""
    t = get_trade(tid)
    if not t or t["status"] != "OPEN":
        raise ValueError("no open trade with that id")
    d = _day(exit_date, today)
    if d < t["entry_date"]:
        raise ValueError("exit date before entry date")
    same_bar = d == t["entry_date"]
    _exec("UPDATE paper_trades SET status='CLOSED',exit_price=?,exit_reason='STOP',exit_date=?,spy_exit=?,closed_at=?,"
          "exit_commission=?,exit_slippage=?,exit_source=?,exit_cost_status='MODELED_PAID',"
          "entry_bar_stop_status=CASE WHEN ? THEN 'TRIGGERED_AND_MODELED' ELSE entry_bar_stop_status END WHERE id=?",
          (float(model["fill_price"]), d, spy_exit, now_txt, float(model["commission"]),
           float(model["slippage_cost"]), "MODEL_COMPLETED_BAR_GAP" if model.get("gap_through") else "MODEL_COMPLETED_BAR_STOP",
           int(same_bar), int(tid)))


def delete_trade(tid):
    _exec("DELETE FROM paper_trades WHERE id=?", (int(tid),))


def get_trade(tid):
    r = _rows("SELECT * FROM paper_trades WHERE id=?", (int(tid),))
    return r[0] if r else None


def open_trades():
    return _rows("SELECT * FROM paper_trades WHERE status='OPEN' ORDER BY entry_date, id")


def closed_trades():
    return _rows("SELECT * FROM paper_trades WHERE status='CLOSED' ORDER BY exit_date, id")


def import_positions_csv(path=Path("positions.csv")):
    """One-time: move legacy positions.csv rows into paper_trades, then rename the file."""
    if not path.exists():
        return 0
    p = pd.read_csv(path)
    if not {"symbol", "entry_date", "entry_price", "shares"} <= set(p.columns):
        return 0
    n = 0
    for r in p.to_dict("records"):
        try:
            sym = norm_symbol(r["symbol"])
            entry = float(r["entry_price"])
            stop = float(r["stop"]) if "stop" in r and pd.notna(r.get("stop")) else entry * 0.92
            if stop >= entry:
                stop = entry * 0.92
            _exec("INSERT INTO paper_trades(symbol,status,entry_date,entry_price,shares,stop,initial_stop,tags,note,opened_at,"
                  "planned_entry,planned_stop,planned_shares,planned_risk,fill_source,stop_effective_date,last_evaluated_date) "
                  "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                  (sym, "OPEN", str(r["entry_date"])[:10], entry, float(r["shares"]), stop, stop, "IMPORTED",
                   "imported from positions.csv" + ("" if "stop" in r and pd.notna(r.get("stop")) else "; stop set to -8% (none given)"),
                    datetime.now().strftime("%Y-%m-%d %H:%M"), entry, stop, float(r["shares"]),
                    (entry - stop) * float(r["shares"]), "LEGACY_CSV_IMPORT", str(r["entry_date"])[:10], str(r["entry_date"])[:10]))
            n += 1
        except Exception:
            continue
    path.rename(path.with_suffix(".csv.imported"))
    return n


def trade_metrics(t, last=None, spy_last=None):
    """Net P&L plus planned and executed R.

    Slippage is already embedded in execution prices and is reported for attribution,
    not subtracted a second time.  Net R denominator is executed entry-to-initial-stop
    price risk plus the paid entry commission and paid (closed) or estimated (open)
    exit commission under the trade's persisted cost policy.
    """
    px = t["exit_price"] if t["status"] == "CLOSED" else last
    out = {"pnl": None, "gross_pnl": None, "r": None, "planned_r": None,
           "ret": None, "spy_ret": None, "excess": None, "modeled_costs": None,
           "paid_costs": None, "estimated_costs": None, "net_r_denominator": None,
           "cost_policy": t.get("cost_policy") or "legacy-default-assumed"}
    if px is None:
        return out
    entry_comm = float(t.get("entry_commission") or 0)
    cps = float(t.get("commission_per_share") if t.get("commission_per_share") is not None else reliability.DEFAULT_COMMISSION_PER_SHARE)
    minimum = float(t.get("min_commission") if t.get("min_commission") is not None else reliability.DEFAULT_MIN_COMMISSION)
    exit_comm = (float(t.get("exit_commission") or 0) if t["status"] == "CLOSED" else
                 reliability.modeled_commission(t["shares"], cps, minimum))
    gross = (px - t["entry_price"]) * t["shares"]
    out["gross_pnl"] = gross
    paid_slippage = float(t.get("entry_slippage") or 0) + (float(t.get("exit_slippage") or 0) if t["status"] == "CLOSED" else 0)
    paid_commissions = entry_comm + (exit_comm if t["status"] == "CLOSED" else 0)
    estimated = 0.0 if t["status"] == "CLOSED" else exit_comm
    out["paid_costs"] = paid_commissions + paid_slippage
    out["estimated_costs"] = estimated
    out["modeled_costs"] = out["paid_costs"] + estimated
    out["pnl"] = gross - entry_comm - exit_comm
    filled_risk = (t["entry_price"] - t["initial_stop"]) * t["shares"] + entry_comm + exit_comm
    out["net_r_denominator"] = filled_risk
    out["r"] = out["pnl"] / filled_risk if filled_risk > 0 else None
    planned_entry = t.get("planned_entry") or t["entry_price"]
    planned_risk = t.get("planned_risk") or ((planned_entry - (t.get("planned_stop") or t["initial_stop"])) * t["shares"])
    out["planned_r"] = ((px - planned_entry) * t["shares"]) / planned_risk if planned_risk and planned_risk > 0 else None
    out["ret"] = px / t["entry_price"] - 1
    s1 = t["spy_exit"] if t["status"] == "CLOSED" else spy_last
    if t.get("spy_entry") and s1:
        out["spy_ret"] = s1 / t["spy_entry"] - 1
        out["excess"] = out["ret"] - out["spy_ret"]
    return out


def portfolio_summary(account, prices=None):
    """Cash reservation, committed capital and auditable stop-risk totals.

    Existing ``open_stop_risk`` / ``planned_risk`` fields remain price-only for
    compatibility.  The ``*_with_costs`` fields reconcile to the order/fill risk
    gates by adding paid entry and estimated exit commissions.
    """
    account = _num(account, "account")
    prices = prices or {}
    planned, opened, closed = planned_orders(), open_trades(), closed_trades()
    realized = sum((trade_metrics(t)["pnl"] or 0) for t in closed)
    open_capital = sum(float(t["entry_price"]) * float(t["shares"]) + float(t.get("entry_commission") or 0) for t in opened)
    planned_capital = sum(float(o["planned_entry"]) * float(o["planned_shares"]) +
                          reliability.modeled_commission(o["planned_shares"], o["commission_per_share"], o["min_commission"])
                          for o in planned)
    open_risk = sum(max(float(t["entry_price"]) - float(t["stop"]), 0.0) * float(t["shares"]) for t in opened)
    planned_risk = sum(float(o["planned_risk"]) for o in planned)
    open_risk_costs = sum(
        max(float(t["entry_price"]) - float(t["stop"]), 0.0) * float(t["shares"])
        + float(t.get("entry_commission") or 0.0)
        + reliability.modeled_commission(
            t["shares"],
            t.get("commission_per_share") if t.get("commission_per_share") is not None else reliability.DEFAULT_COMMISSION_PER_SHARE,
            t.get("min_commission") if t.get("min_commission") is not None else reliability.DEFAULT_MIN_COMMISSION,
        )
        for t in opened
    )
    planned_risk_costs = sum(
        float(o["planned_risk"])
        + 2.0 * reliability.modeled_commission(o["planned_shares"], o["commission_per_share"], o["min_commission"])
        for o in planned
    )
    unrealized = 0.0
    for t in opened:
        last = prices.get(t["symbol"])
        if last is not None:
            unrealized += trade_metrics(t, float(last))["pnl"] or 0
    available = account + realized - open_capital - planned_capital
    return {"starting_cash": account, "realized_net_pnl": realized, "unrealized_net_pnl": unrealized,
            "available_cash": available, "open_capital": open_capital, "planned_capital": planned_capital,
            "committed_capital": open_capital + planned_capital, "open_stop_risk": open_risk,
            "planned_risk": planned_risk, "portfolio_risk": open_risk + planned_risk,
            "open_stop_risk_with_costs": open_risk_costs,
            "planned_risk_with_costs": planned_risk_costs,
            "portfolio_risk_with_costs": open_risk_costs + planned_risk_costs,
            "equity_estimate": account + realized + unrealized,
            "planned_orders": len(planned), "open_positions": len(opened)}


def journal_stats(closed):
    if not closed:
        return {"overall": None, "groups": {}}
    df = pd.DataFrame([{**t, **trade_metrics(t)} for t in closed])

    def agg(g):
        w, l = g[g["pnl"] > 0], g[g["pnl"] <= 0]
        gl = abs(l["pnl"].sum())
        return {"n": int(len(g)), "win": float((g["pnl"] > 0).mean()), "avg_r": float(g["r"].mean()),
                "sum_r": float(g["r"].sum()), "pnl": float(g["pnl"].sum()),
                "pf": float(w["pnl"].sum() / gl) if gl > 0 else None,
                "excess": float(g["excess"].mean()) if g["excess"].notna().any() else None}
    groups = {}
    for col, lab in (("tags", "Setup (tags at entry)"), ("priority", "Review priority at entry"),
                     ("regime", "Regime at entry"), ("exit_reason", "Exit reason")):
        d = df.assign(k=df[col].fillna("n/a"))
        groups[lab] = sorted(((k, agg(g)) for k, g in d.groupby("k")), key=lambda x: -x[1]["n"])
    curve = df.sort_values(["exit_date", "id"])["r"].fillna(0).cumsum().tolist()
    return {"overall": agg(df), "groups": groups, "curve": curve}


# ----------------------------- v3.3 MQS HISTORY / STOCK QUERIES ------------
def log_mqs(day, mq):
    recs = []
    for r in mq.to_dict("records"):
        comps = {k[2:]: r[k] for k in r if k.startswith("c_")}
        recs.append((day, r["symbol"], float(r["mqs"]), int(r["mqs_rank"]), str(r["reason"]),
                     float(r.get("mqs_base", r["mqs"])), float(r.get("earnings_adjustment", 0)),
                     r.get("score_version"), json.dumps(comps, sort_keys=True)))
    if recs:
        _exec("INSERT OR REPLACE INTO mqs_history(day,symbol,mqs,rank,reason,mqs_base,earnings_adjustment,"
              "score_version,components_json) VALUES(?,?,?,?,?,?,?,?,?)", recs, many=True)


def mqs_history(symbol, limit=60):
    return _rows("SELECT day,mqs,rank,reason,mqs_base,earnings_adjustment,score_version,components_json "
                 "FROM mqs_history WHERE symbol=? ORDER BY day DESC LIMIT ?", (symbol, limit))


def signals_for(symbol, limit=200):
    return _rows("SELECT day,combo,source,mqs,priority,regime,score_version,mqs_base,earnings_adjustment FROM signals WHERE symbol=? "
                 "GROUP BY day,source ORDER BY day DESC LIMIT ?", (symbol, limit))


def trades_for(symbol):
    return _rows("SELECT * FROM paper_trades WHERE symbol=? ORDER BY id DESC", (symbol,))


def alerts_for(base_symbol, limit=40):
    try:
        return _rows("SELECT day,time_et,priority,type,detail FROM alerts WHERE symbol=? ORDER BY id DESC LIMIT ?",
                     (base_symbol, limit))
    except sqlite3.OperationalError:
        return []


# ----------------------------- v3.1 SIGNALS ---------------------------------
def log_signals(day, rows, regime, source):
    recs = []
    for r in rows:
        tags = sorted(r.get("tags") or [])
        if not tags:
            continue
        combo = "+".join(tags)
        for t in tags:
            recs.append((day, r["symbol"], t, combo, source, r.get("mqs"), r.get("priority"), regime, r.get("close"),
                         r.get("score_version"), r.get("mqs_base"), r.get("earnings_adjustment")))
    if recs:
        _exec("INSERT OR IGNORE INTO signals(day,symbol,tag,combo,source,mqs,priority,regime,close_raw,score_version,"
              "mqs_base,earnings_adjustment) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", recs, many=True)
    return len(recs)


def import_signals_log(path=Path("signals_log.csv")):
    """Idempotent import of the daily screener's log (swing_dashboard.py) as source 'daily'."""
    if not path.exists():
        return 0
    try:
        d = pd.read_csv(path)
    except Exception:
        return 0
    if not {"date", "symbol", "tag"} <= set(d.columns) or d.empty:
        return 0
    combo = d.groupby(["date", "symbol"])["tag"].apply(lambda x: "+".join(sorted(set(x))))
    recs = [(r.date, r.symbol, r.tag, combo[(r.date, r.symbol)], "daily", None, None, None, None, None, None, None)
            for r in d.itertuples(index=False)]
    _, n = _exec("INSERT OR IGNORE INTO signals(day,symbol,tag,combo,source,mqs,priority,regime,close_raw,score_version,"
                 "mqs_base,earnings_adjustment) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", recs, many=True)
    return n


_fwd_cache = {"key": None, "df": None}


def forward_table(px_loader, sector_loader, spy):
    """One row per signal with forward excess returns vs SPY (adjusted closes, local store only)."""
    sig = pd.DataFrame(_rows("SELECT day,symbol,tag,combo,source,mqs,regime FROM signals"))
    key = (len(sig), str(spy.index[-1].date()))
    if _fwd_cache["key"] == key:
        return _fwd_cache["df"]
    if sig.empty:
        _fwd_cache.update(key=key, df=sig)
        return sig
    sig["day"] = pd.to_datetime(sig["day"])
    sc = spy["close"]
    spy200 = (sc > sc.rolling(200).mean())
    out = []
    for sym, g in sig.groupby("symbol"):
        try:
            c = px_loader(sym)["close"]
        except Exception:
            continue
        sec = (sector_loader(sym) or {})
        for r in g.itertuples(index=False):
            if r.day not in c.index or r.day not in sc.index:
                continue
            i, j = c.index.get_loc(r.day), sc.index.get_loc(r.day)
            rec = {"day": r.day, "symbol": sym, "tag": r.tag, "combo": r.combo, "source": r.source,
                   "sector": sec.get("etf") or sec.get("sector") or "Unknown",
                   "spy_regime": "SPY>SMA200" if bool(spy200.iloc[j]) else "SPY<SMA200"}
            for h in HORIZONS:
                if i + h < len(c) and j + h < len(sc) and c.index[i + h] == sc.index[j + h]:
                    rec[f"x{h}"] = (c.iloc[i + h] / c.iloc[i] - 1) - (sc.iloc[j + h] / sc.iloc[j] - 1)
                else:
                    rec[f"x{h}"] = np.nan
            out.append(rec)
    df = pd.DataFrame(out)
    _fwd_cache.update(key=key, df=df)
    return df


def group_stats(df, by):
    res = []
    if df.empty:
        return res
    for k, g in df.groupby(by):
        row = {"key": k if isinstance(k, str) else " / ".join(map(str, k)), "logged": int(len(g))}
        for h in HORIZONS:
            x = g[f"x{h}"].dropna()
            n = len(x)
            row[f"n{h}"] = n
            row[f"m{h}"] = float(x.mean()) if n else None
            row[f"hit{h}"] = float((x > 0).mean()) if n else None
            row[f"t{h}"] = float(x.mean() / (x.std(ddof=1) / math.sqrt(n))) if n > 2 and x.std(ddof=1) > 0 else None
        res.append(row)
    return sorted(res, key=lambda r: -r["logged"])


# ----------------------------- HTML -----------------------------------------
def _pct(x, d=2):
    return "" if x is None or (isinstance(x, float) and not math.isfinite(x)) else f"{x * 100:+.{d}f}%"


def _f(x, spec, suffix=""):
    return "" if x is None or (isinstance(x, float) and not math.isfinite(x)) else format(x, spec) + suffix


def _c(x):
    return "pos" if x is not None and x > 0 else "neg" if x is not None and x < 0 else ""


def _curve(vals, w=520, h=90):
    if len(vals) < 2:
        return "<div class='mut'>Needs 2+ closed trades.</div>"
    lo, hi = min(min(vals), 0), max(max(vals), 0)
    rg = (hi - lo) or 1
    y = lambda v: h - (v - lo) / rg * h
    pts = " ".join(f"{i * w / (len(vals) - 1):.1f},{y(v):.1f}" for i, v in enumerate(vals))
    return (f"<svg width='100%' viewBox='0 0 {w} {h}' preserveAspectRatio='none' role='img' aria-label='Cumulative R'>"
            f"<line x1='0' x2='{w}' y1='{y(0):.1f}' y2='{y(0):.1f}' stroke='#94a3b8' stroke-dasharray='3'/>"
            f"<polyline fill='none' stroke='#2563eb' stroke-width='2' points='{pts}'/></svg>")


def render_journal(snap):
    snap = snap or {}
    last = {r["symbol"]: r["close"] for r in snap.get("rows", [])}
    spy_last = next((i["last"] for i in snap.get("indexes", []) if i["symbol"] == "SPY"), None)
    today = snap.get("asof", "")
    ot, ct, po = open_trades(), closed_trades(), planned_orders()
    st = journal_stats(ct)
    o = st["overall"]
    account = float((snap.get("settings") or {}).get("account") or 10_000)
    pf = portfolio_summary(account, last)
    unreal = sum((trade_metrics(t, last.get(t["symbol"]))["pnl"] or 0) for t in ot)
    cards = [("Available cash", f"${pf['available_cash']:,.0f}", _c(pf["available_cash"]), f"start ${account:,.0f}"),
             ("Committed capital", f"${pf['committed_capital']:,.0f}", "", f"filled ${pf['open_capital']:,.0f} + planned ${pf['planned_capital']:,.0f}"),
             ("Portfolio risk", f"${pf['portfolio_risk']:,.0f}", "", f"open stops ${pf['open_stop_risk']:,.0f} + plans ${pf['planned_risk']:,.0f}"),
             ("Planned / open", f"{len(po)} / {len(ot)}", "", f"unrealised {unreal:+,.0f}"),
             ("Closed", str(o["n"]) if o else "0", "", ""),
             ("Win rate", f"{o['win'] * 100:.0f}%" if o else "-", "", ""),
             ("Avg R", f"{o['avg_r']:+.2f}" if o and o["avg_r"] == o["avg_r"] else "-", _c(o and o["avg_r"]), f"total {o['sum_r']:+.1f}R" if o else ""),
             ("Profit factor", f"{o['pf']:.2f}" if o and o["pf"] else "-", "", ""),
             ("Avg excess vs SPY", _pct(o["excess"]) if o else "-", _c(o and o["excess"]), "per trade")]
    cards_h = "".join(f"<div class='card'><div class='lbl'>{a}</div><div class='big {c}'>{b}</div><div class='sub'>{d}</div></div>"
                      for a, b, c, d in cards)
    reasons = "".join(f"<option>{x}</option>" for x in EXIT_REASONS)

    def orow(t):
        m = trade_metrics(t, last.get(t["symbol"]), spy_last)
        lp = last.get(t["symbol"])
        return (f"<tr><td>{t['id']}</td><td><b><a class='sl' href='/stock/{E(t['symbol'].replace('.US', ''))}'>{E(t['symbol'].replace('.US', ''))}</a></b></td><td>{E(t['entry_date'])}</td>"
                f"<td>{t['entry_price']:.2f}</td><td>{t['shares']:g}</td><td>{t['stop']:.2f}"
                f"<div class='sub'>init {t['initial_stop']:.2f}</div></td><td>{_f(lp, '.2f')}</td>"
                f"<td class='{_c(m['pnl'])}'>{_f(m['pnl'], '+,.0f')}</td>"
                f"<td>{_f(m['planned_r'], '+.2f', 'R')}</td><td>{_f(m['r'], '+.2f', 'R')}<div class='sub'>denom ${_f(m['net_r_denominator'], ',.2f')}</div></td>"
                f"<td>${_f(m['paid_costs'], ',.2f')} paid<div class='sub'>${_f(m['estimated_costs'], ',.2f')} estimated exit; {E(str(t.get('cost_policy') or 'legacy'))}</div></td>"
                f"<td class='{_c(m['excess'])}'>{_pct(m['excess'])}</td>"
                f"<td>{E(t['tags'] or '')}</td><td class='sub' style='white-space:normal'>{E(t['note'] or '')}</td>"
                f"<td><button type='button' class='sm' data-stopid='{t['id']}' data-cur='{t['stop']}'>Move stop</button> "
                f"<select class='sm' id='rs-{t['id']}' aria-label='Exit reason'>{reasons}</select> "
                f"<button type='button' class='sm' data-closeid='{t['id']}' data-last='{lp or ''}' data-sym='{E(t['symbol'])}'>Close</button>"
                f"</td></tr>")

    def crow(t):
        m = trade_metrics(t)
        return (f"<tr><td>{t['id']}</td><td><b><a class='sl' href='/stock/{E(t['symbol'].replace('.US', ''))}'>{E(t['symbol'].replace('.US', ''))}</a></b></td><td>{E(t['entry_date'])}</td>"
                f"<td>{E(t['exit_date'] or '')}</td><td>{t['entry_price']:.2f}</td><td>{t['exit_price']:.2f}</td><td>{t['shares']:g}</td>"
                f"<td class='{_c(m['pnl'])}'>{m['pnl']:+,.0f}</td><td>{_f(m['planned_r'], '+.2f', 'R')}</td>"
                f"<td class='{_c(m['r'])}'>{_f(m['r'], '+.2f', 'R')}<div class='sub'>denom ${_f(m['net_r_denominator'], ',.2f')}</div></td>"
                f"<td>${_f(m['paid_costs'], ',.2f')} paid<div class='sub'>{E(str(t.get('cost_policy') or 'legacy'))}</div></td>"
                f"<td class='{_c(m['excess'])}'>{_pct(m['excess'])}</td><td>{E(t['exit_reason'] or '')}</td>"
                f"<td>{E(t['tags'] or '')}</td><td>{E(t['priority'] or '')}</td><td>{E(t['regime'] or '')}</td>"
                f"<td><button type='button' class='sm' data-delid='{t['id']}'>Delete</button></td></tr>")

    def gtable(lab, items):
        body = "".join(f"<tr><td><b>{E(str(k))}</b></td><td>{g['n']}</td><td>{g['win'] * 100:.0f}%</td>"
                       f"<td class='{_c(g['avg_r'])}'>{g['avg_r']:+.2f}</td><td>{g['sum_r']:+.1f}</td>"
                       f"<td>{_f(g['pf'], '.2f')}</td><td class='{_c(g['excess'])}'>{_pct(g['excess'])}</td>"
                       f"<td class='{_c(g['pnl'])}'>{g['pnl']:+,.0f}</td></tr>" for k, g in items)
        return (f"<div><h2>{E(lab)}</h2><div class='wrap'><table><tr><th>Group</th><th>n</th><th>Win</th><th>Avg R</th>"
                f"<th>Sum R</th><th>PF</th><th>Excess</th><th>P&amp;L</th></tr>{body}</table></div></div>")
    groups = "".join(gtable(lab, items) for lab, items in st["groups"].items())
    def prow(o):
        return (f"<tr><td>{o['id']}</td><td><b><a class='sl' href='/stock/{E(o['symbol'].replace('.US',''))}'>{E(o['symbol'].replace('.US',''))}</a></b></td>"
                f"<td>{E(o['order_type'])}<div class='sub'>{E(o.get('entry_bar_policy') or '')}</div></td><td>{o['planned_date']}<div class='sub'>created {E(o.get('created_at') or '')}; first eligible {E(o.get('first_eligible_session') or '')}</div></td><td>{o['planned_entry']:.2f}</td>"
                f"<td>{o['planned_stop']:.2f}</td><td>{o['planned_shares']:g}</td><td>${o['planned_risk']:,.0f} price risk<div class='sub'>max ${float(o.get('max_risk_budget') or 0):,.0f}; costs per {E(str(o.get('cost_policy') or 'legacy'))}</div></td>"
                f"<td>{E(o['quote_time'] or '')}<div class='sub'>{'' if o['quote_delay_min'] is None else format(o['quote_delay_min'],'.0f')+' min old at plan'}</div></td>"
                f"<td><button type='button' class='sm' data-fillid='{o['id']}' data-entry='{o['planned_entry']}' data-sym='{E(o['symbol'])}'>Record fill</button> "
                f"<button type='button' class='sm' data-cancelid='{o['id']}'>Cancel</button></td></tr>")
    add = (f"<form id='ck-add' class='bar' autocomplete='off'><b>Record explicit filled trade</b>"
           f"<input name='symbol' placeholder='Symbol' aria-label='Symbol' required size='7'>"
           f"<input name='entry_date' type='date' aria-label='Entry date' value='{E(today)}'>"
           f"<input name='entry_price' type='number' step='0.01' min='0.01' placeholder='Entry' aria-label='Entry price' required>"
           f"<input name='shares' type='number' step='1' min='1' placeholder='Shares' aria-label='Shares' required>"
           f"<input name='stop' type='number' step='0.01' min='0.01' placeholder='Stop' aria-label='Stop' required>"
           f"<input name='note' placeholder='Note' aria-label='Note' maxlength='300'>"
           f"<input type='hidden' name='fill_source' value='MANUAL_EXPLICIT'><button type='submit'>Record fill</button></form>")
    return (f"<h2>Paper-trading journal</h2>"
            f"<div class='banner'>Paper trades only. A trade plan is not a fill. Delayed quotes create planned orders; a position appears only after an explicit fill or a completed-bar model. "
            f"Planned R uses planned entry/stop. Net R denominator = executed entry-to-initial-stop price risk + paid entry commission + paid (closed) or estimated (open) exit commission. Slippage is embedded in execution prices and is not subtracted twice. Costs are labelled paid versus estimated.</div>"
            f"<div class='banner'>Same-bar policy: next-open entries activate stops on the entry bar; buy-stop entry-bar stop ordering is ambiguous in daily OHLC and is not modeled until the next observed session; long-limit same-bar paths are modeled only when the fill remains above the stop. Live order bars cannot precede order creation.</div>"
            f"<div class='cards'>{cards_h}</div>{add}"
            f"<h2>Planned orders (not filled)</h2><div class='wrap'><table><tr><th>#</th><th>Symbol</th><th>Type</th><th>Planned</th><th>Entry</th><th>Stop</th><th>Shares</th><th>Plan risk</th><th>Quote evidence</th><th>Actions</th></tr>"
            f"{''.join(prow(x) for x in po) or '<tr><td colspan=10 class=mut>No planned orders.</td></tr>'}</table></div>"
            f"<h2>Filled open positions</h2><div class='wrap'><table><tr><th>#</th><th>Symbol</th><th>Entry date</th><th>Entry</th><th>Shares</th>"
            f"<th>Stop</th><th>Last</th><th>Net P&amp;L</th><th>Plan R</th><th>Net R</th><th>Costs</th><th>vs SPY</th><th>Tags</th><th>Note</th><th>Actions</th></tr>"
            f"{''.join(orow(t) for t in ot) or NO_OPEN}</table></div>"
            f"<h2>Cumulative R (closed trades)</h2><div class='card'>{_curve(st.get('curve', []))}</div>"
            f"<div class='grid2'>{groups}</div>"
            f"<h2>Closed trades <a class='sub' href='/journal.csv'>CSV</a></h2><div class='wrap'><table><tr><th>#</th><th>Symbol</th><th>Entry</th>"
            f"<th>Exit</th><th>Entry px</th><th>Exit px</th><th>Shares</th><th>Net P&amp;L</th><th>Plan R</th><th>Net R</th><th>Costs</th><th>vs SPY</th><th>Reason</th>"
            f"<th>Tags</th><th>Review priority</th><th>Regime</th><th></th></tr>"
            f"{''.join(crow(t) for t in reversed(ct)) or NO_CLOSED}</table></div>")


def journal_csv():
    rows = [{**t, **{k: v for k, v in trade_metrics(t).items()}} for t in open_trades() + closed_trades()]
    return pd.DataFrame(rows).to_csv(index=False)


def render_signals(fwd, source):
    srcs = ("daily", "live", "all")
    btns = "".join(f"<a class='tile' style='display:inline-block;width:auto;padding:4px 10px;{'font-weight:700' if s == source else ''}' "
                   f"href='/signals?source={s}'>{s}</a>" for s in srcs)
    df = fwd if source == "all" or fwd.empty else fwd[fwd["source"] == source]
    if df.empty:
        return (f"<h2>Signal research</h2><div class='bar'>{btns}</div><div class='card mut'>No signals with price data yet "
                f"for source '{E(source)}'. They accumulate from the daily screen and the live close.</div>")
    first, lastd = df["day"].min().date(), df["day"].max().date()

    def table(title, rows, note=""):
        head = "".join(f"<th>+{h}d excess</th><th>hit</th><th>t</th>" for h in HORIZONS)
        body = ""
        for r in rows:
            cells = ""
            for h in HORIZONS:
                n = r[f"n{h}"]
                small = " class='mut'" if n < MIN_N else ""
                cells += (f"<td{small}><span class='{_c(r[f'm{h}'])}'>{_pct(r[f'm{h}'])}</span><div class='sub'>n={n}</div></td>"
                          f"<td{small}>{_f(None if r[f'hit{h}'] is None else r[f'hit{h}'] * 100, '.0f', '%')}</td>"
                          f"<td{small}>{_f(r[f't{h}'], '.1f')}</td>")
            body += f"<tr><td><b>{E(r['key'])}</b></td><td>{r['logged']}</td>{cells}</tr>"
        return (f"<h2>{E(title)}</h2>{note}<div class='wrap'><table><tr><th>Group</th><th>Logged</th>{head}</tr>"
                f"{body or NO_ROWS}</table></div>")
    combos = group_stats(df.drop_duplicates(["day", "symbol", "source"]), "combo")[:20]
    return (f"<h2>Signal research</h2><div class='bar'>Source: {btns} <span class='sub'>daily = full universe EOD screen; "
            f"live = cockpit top-20 confirmed at close. 'all' double-counts stocks logged by both.</span></div>"
            f"<div class='banner'>Forward returns minus SPY, same sessions, from adjusted daily closes ({first} to {lastd}). "
            f"Grey = fewer than {MIN_N} observations: do not draw conclusions. t &ge; 2 is the minimum for 'maybe real', "
            f"and overlapping holding periods make t optimistic.</div>"
            + table("By tag", group_stats(df, "tag"))
            + table("By tag combination (one row per stock-day)", combos)
            + table("Tag x market regime (SPY vs SMA200 on signal day)", group_stats(df, ["tag", "spy_regime"]))
            + table("Tag x sector", group_stats(df, ["tag", "sector"])[:40]))
