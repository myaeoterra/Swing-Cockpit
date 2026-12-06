"""Pure shared calculations for Swing Cockpit V3.3.4.1.

This module is deliberately small and side-effect free.  Both the live cockpit and the
standalone daily dashboard call these functions so regime labels, trade plans, position
sizes, and earnings-surprise missing-value handling cannot drift between pages.
"""
from __future__ import annotations

import math
from typing import Any, Mapping


def _number(value: Any) -> float | None:
    """Return a finite float, preserving an explicit numeric zero."""
    if value is None or value == "":
        return None
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def session_count(value: Any) -> str:
    n = int(value)
    return f"{n} session" if n == 1 else f"{n} sessions"


def market_breadth(records, above50_key="above50", above200_key="above200") -> dict[str, Any]:
    """Calculate the two regime breadth percentages from one eligible record set."""
    rows = list(records)
    if not rows:
        return {"above50": 0.0, "above200": 0.0, "n": 0}
    def get(row, key):
        return row.get(key) if isinstance(row, Mapping) else getattr(row, key)
    return {"above50": 100.0 * sum(bool(get(row, above50_key)) for row in rows) / len(rows),
            "above200": 100.0 * sum(bool(get(row, above200_key)) for row in rows) / len(rows),
            "n": len(rows)}


def market_regime(spy, qqq, breadth: Mapping[str, Any]) -> dict[str, Any]:
    """Return the canonical five-check regime used by both /live and /daily."""
    def above(frame, window: int) -> bool:
        if frame is None or "close" not in frame or len(frame) < window:
            return False
        close = frame["close"]
        last = _number(close.iloc[-1])
        average = _number(close.rolling(window).mean().iloc[-1])
        return bool(last is not None and average is not None and last > average)

    above50 = _number(breadth.get("above50"))
    above200 = _number(breadth.get("above200"))
    checks = [
        ("SPY > SMA200", above(spy, 200)),
        ("SPY > SMA50", above(spy, 50)),
        ("QQQ > SMA50", above(qqq, 50)),
        ("Universe > SMA50 >= 60%", above50 is not None and above50 >= 60),
        ("Universe > SMA200 >= 60%", above200 is not None and above200 >= 60),
    ]
    score = sum(bool(ok) for _, ok in checks)
    label = {5: "STRONG RISK-ON", 4: "RISK-ON", 3: "MIXED", 2: "DEFENSIVE"}.get(score, "RISK-OFF")
    if not checks[0][1] and label in ("STRONG RISK-ON", "RISK-ON", "MIXED"):
        label = "DEFENSIVE"
    return {"label": label, "score": score, "checks": checks}


def modeled_commission(shares: Any, per_share: Any, minimum: Any) -> float:
    qty = abs(_number(shares) or 0.0)
    if qty == 0:
        return 0.0
    rate = max(_number(per_share) or 0.0, 0.0)
    floor = max(_number(minimum) or 0.0, 0.0)
    return round(max(qty * rate, floor), 4)


def position_size(entry: Any, stop: Any, *, account: Any, risk_pct: Any,
                  max_position_pct: Any, commission_per_share: Any,
                  min_commission: Any) -> dict[str, Any]:
    """Canonical risk/cap/commission sizing calculation for both pages."""
    entry_value, stop_value = _number(entry), _number(stop)
    account_value = _number(account) or 0.0
    risk_percent = _number(risk_pct) or 0.0
    cap_percent = _number(max_position_pct) or 0.0
    max_risk_budget = max(account_value * risk_percent / 100.0, 0.0)
    if (entry_value is None or stop_value is None or account_value <= 0 or
            not 0 < stop_value < entry_value):
        return {"shares": 0, "risk_ps": None, "risk_pct": None,
                "capital": 0.0, "cap_pct": 0.0, "dollar_risk": 0.0,
                "commission_each_side": 0.0, "planned_risk_with_costs": 0.0,
                "planned_risk_pct_account": 0.0, "max_risk_budget": max_risk_budget,
                "max_risk_pct": risk_percent / 100.0,
                "sizeable": False, "size_status": "NOT_SIZEABLE_UNDER_CURRENT_SETTINGS"}
    risk_per_share = entry_value - stop_value
    risk_limit = max_risk_budget / risk_per_share if risk_per_share > 0 else 0.0
    capital_limit = account_value * cap_percent / 100.0 / entry_value
    shares = max(int(min(risk_limit, capital_limit)), 0)
    while shares > 0:
        commission = modeled_commission(shares, commission_per_share, min_commission)
        if shares * risk_per_share + 2 * commission <= max_risk_budget + 1e-12:
            break
        shares -= 1
    commission = modeled_commission(shares, commission_per_share, min_commission)
    planned_risk = shares * risk_per_share + (2 * commission if shares else 0.0)
    capital = shares * entry_value
    return {"shares": shares, "risk_ps": risk_per_share,
            "risk_pct": risk_per_share / entry_value, "capital": capital,
            "cap_pct": capital / account_value, "dollar_risk": shares * risk_per_share,
            "commission_each_side": commission, "planned_risk_with_costs": planned_risk,
            "planned_risk_pct_account": planned_risk / account_value,
            "max_risk_budget": max_risk_budget, "max_risk_pct": risk_percent / 100.0,
            "sizeable": shares >= 1,
            "size_status": "SIZEABLE" if shares >= 1 else "NOT_SIZEABLE_UNDER_CURRENT_SETTINGS"}


def _setting(settings: Any, name: str, default: Any = None) -> Any:
    if isinstance(settings, Mapping):
        return settings.get(name, default)
    return getattr(settings, name, default)


def trade_plan(row: Mapping[str, Any], settings: Any) -> dict[str, Any]:
    """Canonical live/daily plan, including entry rule, stop choice, cap and costs."""
    last = _number(row.get("close"))
    atr = _number(row.get("atr_raw"))
    tags = set(row.get("tags") or [])
    prior_high = _number(row.get("hi_raw"))
    if last is None or atr is None:
        return {"entry": last, "entry_type": "Unavailable", "valid": False, "stops": [],
                "shares": 0, "sizeable": False,
                "size_status": "NOT_SIZEABLE_UNDER_CURRENT_SETTINGS"}
    if ("BREAKOUT" in tags or "NEAR_HIGH" in tags) and prior_high is not None and last < prior_high:
        entry, entry_type = round(prior_high * 1.001, 2), "Buy-stop 0.1% above 52W high"
    else:
        entry, entry_type = round(last, 2), "At market (last price)"
    options = {
        "structural": ("10-day low", row.get("low10_raw")),
        "atr": ("2x ATR", entry - 2 * atr),
        "sma20": ("SMA20", row.get("sma20_raw")),
    }
    stops = []
    sizing_args = {
        "account": _setting(settings, "account", 0),
        "risk_pct": _setting(settings, "risk", 0),
        "max_position_pct": _setting(settings, "max_pos", 0),
        "commission_per_share": _setting(settings, "commission_per_share", 0),
        "min_commission": _setting(settings, "min_commission", 0),
    }
    for key, (label, raw_stop) in options.items():
        stop = _number(raw_stop)
        stop = round(stop, 2) if stop is not None else None
        if stop is None or not 0 < stop < entry:
            continue
        size = position_size(entry, stop, **sizing_args)
        stops.append({"key": key, "label": label, "stop": stop,
                      "risk_ps": size["risk_ps"], "risk_pct": size["risk_pct"],
                      "shares": size["shares"]})
    selected_key = _setting(settings, "stop", "structural")
    chosen = next((item for item in stops if item["key"] == selected_key), stops[0] if stops else None)
    if chosen is None:
        return {"entry": entry, "entry_type": entry_type, "valid": False, "stops": stops,
                "shares": 0, "sizeable": False,
                "size_status": "NOT_SIZEABLE_UNDER_CURRENT_SETTINGS"}
    size = position_size(entry, chosen["stop"], **sizing_args)
    risk_per_share = size["risk_ps"]
    objective = entry + 2 * atr
    return {"entry": entry, "entry_type": entry_type, "valid": True, "stops": stops,
            "stop": chosen["stop"], "stop_label": chosen["label"],
            "risk_ps": risk_per_share, "risk_pct": size["risk_pct"],
            "targets": [round(entry + n * risk_per_share, 2) for n in (1, 2, 3)],
            "atr_objective": round(objective, 2),
            "rr": 2 * atr / risk_per_share if risk_per_share else 0.0,
            **size}


def earnings_surprise(actual: Any, estimate: Any, min_abs_estimate: float = 0.05) -> dict[str, Any]:
    """Return a surprise only when both cache fields are present and usable.

    Explicit numeric zero is data, not missing.  Therefore actual=0 with a non-zero
    estimate can legitimately produce -100%; actual=None/""/NaN produces n/a.
    """
    actual_value, estimate_value = _number(actual), _number(estimate)
    if actual_value is None:
        return {"value": None, "status": "MISSING_ACTUAL", "actual": None,
                "estimate": estimate_value}
    if estimate_value is None:
        return {"value": None, "status": "MISSING_ESTIMATE", "actual": actual_value,
                "estimate": None}
    if abs(estimate_value) < min_abs_estimate:
        return {"value": None, "status": "ESTIMATE_TOO_CLOSE_TO_ZERO", "actual": actual_value,
                "estimate": estimate_value}
    value = (actual_value - estimate_value) / abs(estimate_value)
    return {"value": value, "status": "EXPLICIT_ZERO_ACTUAL" if actual_value == 0 else "CALCULATED",
            "actual": actual_value, "estimate": estimate_value}
