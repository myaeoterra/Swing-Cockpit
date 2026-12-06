"""Reliability helpers for the standalone Swing Cockpit v3.3 line.

This module intentionally has no web framework or database dependency.  It contains
small, deterministic functions used by the cockpit, the paper ledger and regression
tests: atomic state writes, freshness summaries, and conservative paper-fill models.
"""
from __future__ import annotations

import json
import math
import os
import tempfile
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Iterable, Mapping

RUNTIME_VERSION = "v3.3.2-safeguards-1"
DEFAULT_QUOTE_DELAY_MINUTES = 15.0
DEFAULT_QUOTE_STALE_AFTER_MINUTES = 30.0
DEFAULT_QUOTE_FUTURE_TOLERANCE_MINUTES = 2.0
DEFAULT_SLIPPAGE_BPS = 5.0
DEFAULT_COMMISSION_PER_SHARE = 0.005
DEFAULT_MIN_COMMISSION = 1.0
ORDER_TYPES = ("MARKET_NEXT_OPEN", "BUY_STOP", "LIMIT")
COST_POLICY_VERSION = "paper-cost-v1"
LIVE_INTENT = "LIVE_INTENT"


def next_weekday(value: date) -> date:
    """Return the next Mon-Fri date.

    This deliberately does not claim to know US exchange holidays.  The ledger still
    requires an actual completed bar for the returned date or a later date.
    """
    d = value + timedelta(days=1)
    while d.weekday() >= 5:
        d += timedelta(days=1)
    return d


def order_timing_policy(order_type: str, created_at: datetime) -> dict[str, str]:
    """Return the first daily bar that a live order may use and its entry-bar policy.

    MARKET_NEXT_OPEN is always eligible at the next observed session open; because the
    entry is known to occur at the open, a protective stop may be evaluated against that
    same completed bar.  A BUY_STOP created before 09:30 ET may use that session, but its
    same-bar stop ordering is unknowable from OHLC and is therefore *not* modeled.  A
    BUY_STOP created after the open waits for the next session, preventing retrospective
    use of an earlier high.  LIMIT follows the same timing gate; once a daily low reaches
    a long limit above its stop, the price path through the entry and stop is ordered, so
    same-bar stop evaluation is allowed when the modeled fill remains above the stop.
    """
    typ = str(order_type).upper()
    if typ not in ORDER_TYPES:
        raise ValueError("bad order type")
    if created_at.tzinfo is None:
        raise ValueError("created_at must include a timezone")
    before_open = (created_at.hour, created_at.minute, created_at.second) < (9, 30, 0)
    if typ == "MARKET_NEXT_OPEN":
        first = next_weekday(created_at.date())
        policy = "SAME_BAR_ACTIVE_FROM_OPEN"
    elif typ == "BUY_STOP":
        first = created_at.date() if before_open and created_at.weekday() < 5 else next_weekday(created_at.date())
        policy = "SAME_BAR_AMBIGUOUS_NOT_MODELED"
    else:
        first = created_at.date() if before_open and created_at.weekday() < 5 else next_weekday(created_at.date())
        policy = "SAME_BAR_ORDERED_PATH_ACTIVE"
    return {"first_eligible_session": first.isoformat(), "entry_bar_policy": policy}


def cost_policy(slippage_bps: float, commission_per_share: float, min_commission: float) -> dict[str, float | str]:
    return {
        "version": COST_POLICY_VERSION,
        "slippage_bps": max(float(slippage_bps), 0.0),
        "commission_per_share": max(float(commission_per_share), 0.0),
        "min_commission": max(float(min_commission), 0.0),
    }


def atomic_write_text(path: Path | str, text: str) -> None:
    """Durably replace a small text file without exposing a partial file."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=path.parent)
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            tmp.unlink(missing_ok=True)


def atomic_write_json(path: Path | str, value: Any) -> None:
    atomic_write_text(path, json.dumps(value, default=str, separators=(",", ":")))


def load_json(path: Path | str, default: Any = None) -> Any:
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return default


def iso_time(value: datetime | None) -> str | None:
    return value.isoformat(timespec="seconds") if value is not None else None


def quote_freshness(
    quotes: Mapping[str, Mapping[str, Any]],
    requested: Iterable[str],
    now: datetime,
    timestamp_reader,
    expected_delay_minutes: float = DEFAULT_QUOTE_DELAY_MINUTES,
    stale_after_minutes: float = DEFAULT_QUOTE_STALE_AFTER_MINUTES,
    future_tolerance_minutes: float = DEFAULT_QUOTE_FUTURE_TOLERANCE_MINUTES,
) -> dict[str, Any]:
    """Summarize quote timestamps and coverage without pretending delayed data is real-time."""
    wanted = list(dict.fromkeys(requested))
    received = [s for s in wanted if s in quotes and quotes[s]]
    per_symbol = []
    times = []
    for symbol in wanted:
        row = quotes.get(symbol) or {}
        ts = timestamp_reader(row) if row else None
        signed_age = (now - ts).total_seconds() / 60.0 if ts is not None else None
        age = max(signed_age, 0.0) if signed_age is not None else None
        future_by = max(-signed_age, 0.0) if signed_age is not None else None
        future = bool(future_by is not None and future_by > future_tolerance_minutes)
        valid = bool(row and ts is not None and not future and age <= stale_after_minutes)
        if ts is not None and not future:
            times.append(ts)
        per_symbol.append({
            "symbol": symbol,
            "source": "leeway_delayed_quote" if row else None,
            "session_date": ts.date().isoformat() if ts else None,
            "timestamp": iso_time(ts),
            "age_minutes": None if age is None else round(age, 1),
            "future_by_minutes": None if not future else round(future_by, 1),
            "is_stale": bool(ts is None or future or age > stale_after_minutes),
            "valid": valid,
            "exclusion_reason": (None if valid else "future_quote_timestamp" if future else "stale_quote" if ts is not None else
                                 "missing_timestamp" if row else "request_missing_from_response"),
        })
    newest = max(times) if times else None
    oldest = min(times) if times else None
    newest_age = max((now - newest).total_seconds() / 60.0, 0.0) if newest else None
    oldest_age = max((now - oldest).total_seconds() / 60.0, 0.0) if oldest else None
    coverage = len(received) / len(wanted) if wanted else 1.0
    stale = newest is None or newest_age > stale_after_minutes
    return {
        "requested": len(wanted),
        "received": len(received),
        "coverage_pct": round(coverage * 100.0, 1),
        "oldest_quote_at": iso_time(oldest),
        "newest_quote_at": iso_time(newest),
        "newest_quote_age_min": None if newest_age is None else round(newest_age, 1),
        "oldest_quote_age_min": None if oldest_age is None else round(oldest_age, 1),
        "expected_delay_min": float(expected_delay_minutes),
        "stale_after_min": float(stale_after_minutes),
        "future_tolerance_min": float(future_tolerance_minutes),
        "is_stale": bool(stale),
        "symbols": per_symbol,
    }


def modeled_commission(
    shares: float,
    per_share: float = DEFAULT_COMMISSION_PER_SHARE,
    minimum: float = DEFAULT_MIN_COMMISSION,
) -> float:
    shares = abs(float(shares))
    if shares == 0:
        return 0.0
    return round(max(shares * max(float(per_share), 0.0), max(float(minimum), 0.0)), 4)


def _valid_number(value: Any, name: str, *, positive: bool = True) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError):
        raise ValueError(f"{name} must be a number")
    if not math.isfinite(number) or (positive and number <= 0):
        raise ValueError(f"{name} must be > 0")
    return number


def model_entry_fill(
    order_type: str,
    planned_entry: float,
    shares: float,
    bar_open: float,
    bar_high: float,
    bar_low: float | None = None,
    *,
    slippage_bps: float = DEFAULT_SLIPPAGE_BPS,
    commission_per_share: float = DEFAULT_COMMISSION_PER_SHARE,
    min_commission: float = DEFAULT_MIN_COMMISSION,
) -> dict[str, float] | None:
    """Model a long entry from a *completed* daily bar.

    MARKET_NEXT_OPEN fills from the bar open. BUY_STOP fills only if the high reaches
    the trigger and uses max(trigger, open), so a gap above the trigger is not filled
    at the stale trigger. LIMIT fills only if the low reaches the limit and uses
    min(limit, open), allowing price improvement on a gap down.
    """
    order_type = str(order_type).upper()
    if order_type not in ORDER_TYPES:
        raise ValueError("bad order type")
    trigger = _valid_number(planned_entry, "planned entry")
    qty = _valid_number(shares, "shares")
    opn = _valid_number(bar_open, "bar open")
    high = _valid_number(bar_high, "bar high")
    low = _valid_number(bar_low, "bar low") if bar_low is not None else None
    if order_type == "MARKET_NEXT_OPEN":
        base = opn
    elif order_type == "BUY_STOP":
        if high < trigger:
            return None
        base = max(trigger, opn)
    else:
        if low is None or low > trigger:
            return None
        base = min(trigger, opn)
    bps = max(float(slippage_bps), 0.0)
    fill = base * (1.0 + bps / 10_000.0)
    return {
        "base_price": round(base, 6),
        "fill_price": round(fill, 6),
        "slippage_cost": round((fill - base) * qty, 4),
        "commission": modeled_commission(qty, commission_per_share, min_commission),
    }


def model_manual_fill(
    observed_price: float,
    shares: float,
    *,
    side: str,
    apply_slippage: bool,
    slippage_bps: float = DEFAULT_SLIPPAGE_BPS,
    commission_per_share: float = DEFAULT_COMMISSION_PER_SHARE,
    min_commission: float = DEFAULT_MIN_COMMISSION,
) -> dict[str, float]:
    """Turn an explicitly entered price into a paper execution and cost record."""
    base = _valid_number(observed_price, "observed price")
    qty = _valid_number(shares, "shares")
    side = str(side).upper()
    if side not in ("BUY", "SELL"):
        raise ValueError("side must be BUY or SELL")
    sign = 1.0 if side == "BUY" else -1.0
    bps = max(float(slippage_bps), 0.0) if apply_slippage else 0.0
    fill = base * (1.0 + sign * bps / 10_000.0)
    return {
        "base_price": round(base, 6),
        "fill_price": round(fill, 6),
        "slippage_cost": round(abs(fill - base) * qty, 4),
        "commission": modeled_commission(qty, commission_per_share, min_commission),
    }


def model_stop_fill(
    stop: float,
    shares: float,
    bar_open: float,
    bar_low: float,
    *,
    slippage_bps: float = DEFAULT_SLIPPAGE_BPS,
    commission_per_share: float = DEFAULT_COMMISSION_PER_SHARE,
    min_commission: float = DEFAULT_MIN_COMMISSION,
) -> dict[str, float] | None:
    """Model a long stop from a completed daily bar, including gap-through behavior."""
    stop = _valid_number(stop, "stop")
    qty = _valid_number(shares, "shares")
    opn = _valid_number(bar_open, "bar open")
    low = _valid_number(bar_low, "bar low")
    if low > stop:
        return None
    base = min(stop, opn)  # a gap below the stop fills at the worse opening price
    bps = max(float(slippage_bps), 0.0)
    fill = base * (1.0 - bps / 10_000.0)
    return {
        "base_price": round(base, 6),
        "fill_price": round(fill, 6),
        "slippage_cost": round((base - fill) * qty, 4),
        "commission": modeled_commission(qty, commission_per_share, min_commission),
        "gap_through": bool(opn < stop),
    }
