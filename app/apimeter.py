"""
Leeway API usage meter and durable dashboard error log.

Counts every real HTTP request to api.leeway.tech made inside this process (cockpit polls,
the in-process /daily rebuild, retries included) by wrapping requests.Session.request.
Successful-request latency and the daily request total remain in api_usage.json.

Failed API operations are grouped across retries and retained in api_error_log.json. The log
never stores the Leeway token. An operation that succeeds after one or more failed HTTP
attempts is marked RECOVERED_BY_RETRY; a final failure is marked UNRESOLVED.
"""
from __future__ import annotations

import csv
import io
import json
import threading
import time
import uuid
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlparse

import requests

HOST = "api.leeway.tech"
FILE = Path("api_usage.json")
ERROR_FILE = Path("api_error_log.json")
BALANCE_EVERY_S = 300
MAX_ERROR_EVENTS = 500
ERROR_RETENTION_DAYS = 30
ERROR_LOG_SCHEMA_VERSION = 2
_SECRET_KEYS = {"apitoken", "token", "api_token", "apikey", "api_key", "authorization", "password"}

_lock = threading.Lock()
_state = {"day": None, "requests": 0, "errors": 0, "by": {}, "first_balance": None,
          "balance": None, "balance_at": None, "failed_requests": []}
_lat = deque(maxlen=50)
_last = {"ms": None, "status": None, "path": None, "at": None}
_saved = [0.0]
_installed = [False]
_errors_loaded = [False]
_error_events: list[dict] = []
_operation = threading.local()


def _utc_now():
    return datetime.now(timezone.utc)


def _utc_day():
    return _utc_now().strftime("%Y-%m-%d")


def _load():
    if FILE.exists():
        try:
            s = json.loads(FILE.read_text(encoding="utf-8"))
            if s.get("day") == _utc_day():
                _state.update(s)
        except Exception:
            pass


def _roll():
    d = _utc_day()
    if _state["day"] != d:
        bal = _state.get("balance")
        _state.update(day=d, requests=0, errors=0, by={}, first_balance=bal, failed_requests=[])


def _atomic_json(path: Path, value) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(value, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    tmp.replace(path)


def _save(force=False):
    if force or time.time() - _saved[0] > 5:
        try:
            _atomic_json(FILE, _state)
            _saved[0] = time.time()
        except Exception:
            pass


def _event_datetime(event):
    try:
        return datetime.fromisoformat(str(event.get("at_utc", "")).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return datetime.min.replace(tzinfo=timezone.utc)


def _prune_events(events):
    cutoff = _utc_now() - timedelta(days=ERROR_RETENTION_DAYS)
    current = [e for e in events if _event_datetime(e) >= cutoff]
    current.sort(key=_event_datetime, reverse=True)
    return current[:MAX_ERROR_EVENTS]


def _severity(outcome, affected_area="", source=""):
    """Return the operational severity shown in the dedicated error log."""
    if outcome == "RECOVERED_BY_RETRY":
        return "WARNING"
    if outcome == "ATTEMPT_OUTCOME_UNKNOWN":
        return "INFO"
    if "telemetry" in str(affected_area).lower():
        return "WARNING"
    return "ERROR"


def _normalize_event(event):
    """Upgrade retained v1 events in memory without inventing request outcomes."""
    row = dict(event)
    row["severity"] = str(row.get("severity") or _severity(
        row.get("outcome"), row.get("affected_area"), row.get("source"))).upper()
    return row


def _load_errors_locked():
    global _error_events
    if _errors_loaded[0]:
        return
    _errors_loaded[0] = True
    try:
        raw = json.loads(ERROR_FILE.read_text(encoding="utf-8")) if ERROR_FILE.exists() else {}
        rows = raw.get("events", []) if isinstance(raw, dict) else []
        _error_events = _prune_events([_normalize_event(x) for x in rows if isinstance(x, dict)])
    except Exception:
        _error_events = []


def _save_errors_locked():
    try:
        _atomic_json(ERROR_FILE, {"version": ERROR_LOG_SCHEMA_VERSION, "retention_days": ERROR_RETENTION_DAYS,
                                  "max_events": MAX_ERROR_EVENTS, "events": _error_events})
    except Exception:
        pass


def _seed_legacy_failures_locked():
    """Import only the old meter's retained attempts; do not invent their final outcome."""
    global _error_events
    if _error_events:
        return
    seeded = []
    for failure in _state.get("failed_requests") or []:
        endpoint = str(failure.get("endpoint") or "unknown")
        symbols = _symbols(endpoint)
        area, _ = _impact(endpoint, symbols, recovered=False)
        seeded.append({"event_id": "legacy-" + uuid.uuid4().hex,
                       "at_utc": failure.get("at_utc") or _utc_now().isoformat(timespec="seconds"),
                       "source": "legacy_api_meter", "outcome": "ATTEMPT_OUTCOME_UNKNOWN",
                       "severity": "INFO",
                       "method": None, "request": endpoint, "endpoint": endpoint,
                       "category": failure.get("category") or _category(endpoint),
                       "status": failure.get("status"), "error": failure.get("error") or "request attempt failed",
                       "total_attempts": None, "failed_attempts": 1,
                       "statuses": [failure.get("status")], "duration_ms": None, "symbols": symbols,
                       "affected_area": area,
                       "effect": "Imported from the pre-upgrade current-day meter. The final retry outcome and actual data effect cannot be reconstructed; compare it with the current freshness and refresh status."})
    if seeded:
        _error_events = _prune_events(seeded)
        _save_errors_locked()


def _category(url):
    parts = [p for p in urlparse(str(url)).path.split("/") if p]
    try:
        i = parts.index("public")
        return parts[i + 1] if i + 1 < len(parts) else "other"
    except ValueError:
        return "other"


def _safe_parameters(url, params=None):
    pairs = list(parse_qsl(urlparse(str(url)).query, keep_blank_values=True))
    if isinstance(params, dict):
        for key, value in params.items():
            if isinstance(value, (list, tuple)):
                pairs.extend((str(key), str(v)) for v in value)
            elif value is not None:
                pairs.append((str(key), str(value)))
    safe = []
    for key, value in pairs:
        if key.lower() in _SECRET_KEYS:
            continue
        safe.append((key, value[:500]))
    return safe


def _symbols(endpoint, params=None):
    found = []
    parts = [p for p in endpoint.split("/") if p]
    if "live" in parts:
        i = parts.index("live")
        if i + 1 < len(parts):
            found.append(parts[i + 1])
    elif "historicalquotes" in parts:
        i = parts.index("historicalquotes")
        if i + 1 < len(parts):
            found.append(parts[i + 1])
    elif "fundamentals" in parts:
        i = parts.index("fundamentals")
        if i + 1 < len(parts):
            found.append(parts[i + 1])
    for key, value in _safe_parameters(endpoint, params):
        if key.lower() in ("multi", "symbols"):
            found.extend(x.strip() for x in value.split(",") if x.strip())
    return list(dict.fromkeys(found))[:100]


def _request_description(url, params=None):
    parsed = urlparse(str(url))
    endpoint = parsed.path
    safe = _safe_parameters(url, params)
    return endpoint + (("?" + urlencode(safe, doseq=True)) if safe else "")


def _impact(endpoint, symbols, recovered=False):
    if recovered:
        return ("API retry", "A later retry succeeded; this operation caused no known dashboard data loss.")
    if "/live/" in endpoint:
        return ("Live quotes, valuations and provisional dashboard",
                "The live refresh is aborted when a quote batch fails; the last successful snapshot is retained until a later poll succeeds.")
    if "/historicalquotes/" in endpoint:
        if any(str(s).upper() == "SPY.US" for s in symbols):
            return ("Daily history, freshness, MQS and regime",
                    "SPY history is required; an unresolved SPY load can abort the refresh. A non-SPY failure excludes that symbol from current-bar and score coverage.")
        return ("Daily history, freshness and MQS",
                "The affected symbol can be excluded from current daily-bar and score coverage; existing cache remains untouched.")
    if "/events/earnings" in endpoint:
        return ("Earnings context and MQS adjustment",
                "The refresh continues with the existing earnings cache. A symbol with no cache may lack the earnings-proximity adjustment.")
    if "/fundamentals/" in endpoint:
        return ("Sector mapping and sector alignment",
                "The refresh continues, but the affected symbol can show an unknown sector/ETF and no sector-alignment context.")
    if "/general/dailyrequestsleft" in endpoint:
        return ("API telemetry only",
                "Price, watchlist, positions and history are unchanged; the displayed API balance may be stale.")
    return ("API-backed dashboard data",
            "The request did not complete. Review the current freshness and coverage section to confirm whether the latest snapshot excluded data or was retained.")


def start_operation(path, params=None, method="GET"):
    """Start a logical Leeway operation so failed HTTP retries can be grouped."""
    endpoint = urlparse(str(path)).path
    op = {"event_id": uuid.uuid4().hex, "started_at_utc": _utc_now().isoformat(timespec="seconds"),
          "method": str(method).upper(), "endpoint": endpoint, "category": _category(path),
          "request": _request_description(path, params), "symbols": _symbols(endpoint, params),
          "total_attempts": 0, "failed_attempts": 0, "statuses": [], "last_error": None,
          "last_status": None, "duration_ms": None}
    _operation.current = op
    return op["event_id"]


def finish_operation(operation_id, success, error=None):
    """Finish the current logical request and persist one grouped event if anything failed."""
    op = getattr(_operation, "current", None)
    if not op or op.get("event_id") != operation_id:
        return
    try:
        if not success and error:
            op["last_error"] = f"{type(error).__name__}: {error}"[:500]
        if not success and op["failed_attempts"] == 0:
            op["failed_attempts"] = 1
        if op["failed_attempts"] or not success:
            outcome = "RECOVERED_BY_RETRY" if success else "UNRESOLVED"
            area, effect = _impact(op["endpoint"], op["symbols"], recovered=success)
            event = {"event_id": op["event_id"], "at_utc": _utc_now().isoformat(timespec="seconds"),
                     "source": "leeway_api", "outcome": outcome, "method": op["method"],
                     "request": op["request"], "endpoint": op["endpoint"], "category": op["category"],
                     "status": op.get("last_status"), "error": op.get("last_error") or
                                (f"HTTP {op['last_status']}" if op.get("last_status") is not None else "request failed"),
                     "total_attempts": op["total_attempts"], "failed_attempts": op["failed_attempts"],
                     "statuses": op["statuses"], "duration_ms": op.get("duration_ms"),
                     "symbols": op["symbols"], "affected_area": area, "effect": effect,
                     "severity": _severity(outcome, area, "leeway_api")}
            _append_event(event)
    finally:
        try:
            del _operation.current
        except AttributeError:
            pass


def _append_event(event):
    global _error_events
    with _lock:
        _load_errors_locked()
        _error_events = _prune_events([event] + _error_events)
        _save_errors_locked()


def record_application_error(source, error, affected_area, effect, request=None, severity="ERROR"):
    """Persist a non-HTTP cockpit failure with an explicit observed effect."""
    event = {"event_id": uuid.uuid4().hex, "at_utc": _utc_now().isoformat(timespec="seconds"),
             "source": str(source), "outcome": "UNRESOLVED", "method": None,
             "request": request or str(source), "endpoint": None, "category": "application",
             "status": None, "error": str(error)[:500], "total_attempts": None,
             "failed_attempts": None, "statuses": [], "duration_ms": None, "symbols": [],
             "affected_area": str(affected_area), "effect": str(effect),
             "severity": str(severity or "ERROR").upper()}
    _append_event(event)
    return event["event_id"]


def record(url, ms, status, error=None, method="GET", params=None):
    cat = _category(url)
    endpoint = urlparse(str(url)).path
    with _lock:
        _roll()
        _state["requests"] += 1
        _state["by"][cat] = _state["by"].get(cat, 0) + 1
        failed = status is None or (isinstance(status, int) and status >= 400)
        if failed:
            _state["errors"] += 1
            failure = {"at_utc": _utc_now().isoformat(timespec="seconds"), "endpoint": endpoint,
                       "category": cat, "status": status,
                       "error": str(error)[:240] if error else
                                (f"HTTP {status}" if status is not None else "request exception")}
            _state["failed_requests"] = ([failure] + list(_state.get("failed_requests") or []))[:20]
        if ms is not None and status is not None and status < 400:
            _lat.append(ms)
        _last.update(ms=ms, status=status, path=cat, at=time.time())
        op = getattr(_operation, "current", None)
        if op is not None:
            op["total_attempts"] += 1
            op["last_status"] = status
            op["duration_ms"] = None if ms is None else round(ms)
            if failed:
                op["failed_attempts"] += 1
                op["statuses"].append(status)
                op["last_error"] = (str(error)[:500] if error else
                                    (f"HTTP {status}" if status is not None else "request exception"))
        _save()


def install():
    """Patch requests once so every Leeway request in this process is counted."""
    if _installed[0]:
        return
    _installed[0] = True
    with _lock:
        had_error_file = ERROR_FILE.exists()
        _load()
        _roll()
        _load_errors_locked()
        if not had_error_file:
            _seed_legacy_failures_locked()
    orig = requests.Session.request

    def metered(self, method, url, *a, **kw):
        if HOST not in str(url):
            return orig(self, method, url, *a, **kw)
        t0 = time.perf_counter()
        try:
            response = orig(self, method, url, *a, **kw)
        except Exception as exc:
            record(str(url), None, None, f"{type(exc).__name__}: {exc}", method, kw.get("params"))
            raise
        record(str(url), (time.perf_counter() - t0) * 1000, response.status_code,
               method=method, params=kw.get("params"))
        return response

    requests.Session.request = metered


def set_balance(v):
    try:
        v = int(float(v))
    except (TypeError, ValueError):
        return
    with _lock:
        _roll()
        fb = _state.get("first_balance")
        if fb is None or v > (_state.get("balance") or -1) + 1000:
            _state["first_balance"] = v
        _state["balance"] = v
        _state["balance_at"] = time.time()
        _save(force=True)


def balance_stale():
    b = _state.get("balance_at")
    return b is None or time.time() - b > BALANCE_EVERY_S


def refresh_balance(getter, force=False):
    """getter = the app's _get. Never raises."""
    if not force and not balance_stale():
        return
    try:
        value = getter("/general/dailyrequestsleft")
        if isinstance(value, dict):
            set_balance(value.get("callsLeft", value.get("requestsLeft")))
    except Exception:
        pass


def reconcile_attempt_errors(attempt_errors, day, events):
    """Explain how much of the daily attempt counter has reconstructable log detail."""
    day = str(day or "")
    today_events = [event for event in events
                    if str(event.get("at_utc") or "")[:10] == day]
    logged_attempts = sum(int(event.get("failed_attempts") or 0)
                          for event in today_events if event.get("source") == "leeway_api")
    logged_operations = sum(event.get("source") == "leeway_api" and
                            int(event.get("failed_attempts") or 0) > 0
                            for event in today_events)
    attempt_errors = int(attempt_errors or 0)
    return {
        "period_utc": day,
        "attempt_errors_today": attempt_errors,
        "logged_failed_attempts_today": logged_attempts,
        "logged_error_operations_today": logged_operations,
        "application_error_events_today": sum(event.get("source") != "leeway_api" for event in today_events),
        "legacy_unattributed_attempt_errors_today": max(attempt_errors - logged_attempts, 0),
    }


def snapshot():
    with _lock:
        _roll()
        _load_errors_locked()
        lat = list(_lat)
        bal, fb = _state.get("balance"), _state.get("first_balance")
        day = str(_state["day"] or "")
        attempt_errors = int(_state.get("errors") or 0)
        reconciliation = reconcile_attempt_errors(attempt_errors, day, _error_events)
        return {"day_utc": _state["day"], "requests": _state["requests"], "errors": attempt_errors,
                "by": dict(sorted(_state["by"].items(), key=lambda x: -x[1])),
                "balance": bal,
                "balance_age_s": None if not _state.get("balance_at") else int(time.time() - _state["balance_at"]),
                "used_today": (fb - bal) if (bal is not None and fb is not None and fb >= bal) else None,
                "lat_avg_ms": round(sum(lat) / len(lat)) if lat else None,
                "lat_last_ms": None if _last["ms"] is None else round(_last["ms"]),
                "last_status": _last["status"], "last_path": _last["path"],
                "failed_requests": list(_state.get("failed_requests") or []),
                "error_reconciliation": reconciliation,
                "error_log": error_summary_locked()}


def error_events(limit=200, outcome=None, source=None, severity=None):
    try:
        limit = max(1, min(int(limit), MAX_ERROR_EVENTS))
    except (TypeError, ValueError):
        limit = 200
    with _lock:
        _load_errors_locked()
        rows = list(_error_events)
    if outcome:
        rows = [e for e in rows if e.get("outcome") == outcome]
    if source:
        rows = [e for e in rows if e.get("source") == source]
    if severity:
        rows = [e for e in rows if e.get("severity") == str(severity).upper()]
    return rows[:limit]


def error_summary_locked():
    _load_errors_locked()
    cutoff = _utc_now() - timedelta(hours=24)
    recent = [e for e in _error_events if _event_datetime(e) >= cutoff]
    return {"retained": len(_error_events),
            "unresolved_24h": sum(e.get("outcome") == "UNRESOLVED" for e in recent),
            "recovered_24h": sum(e.get("outcome") == "RECOVERED_BY_RETRY" for e in recent),
            "errors_24h": sum(e.get("severity") == "ERROR" for e in recent),
            "warnings_24h": sum(e.get("severity") == "WARNING" for e in recent),
            "latest_at_utc": _error_events[0].get("at_utc") if _error_events else None,
            "retention_days": ERROR_RETENTION_DAYS, "max_events": MAX_ERROR_EVENTS}


def error_summary():
    with _lock:
        return error_summary_locked()


def error_csv(events=None):
    rows = events if events is not None else error_events(MAX_ERROR_EVENTS)
    out = io.StringIO(newline="")
    fields = ["at_utc", "severity", "outcome", "source", "method", "request", "status", "error",
              "failed_attempts", "total_attempts", "symbols", "affected_area", "effect"]
    writer = csv.DictWriter(out, fieldnames=fields, extrasaction="ignore")
    writer.writeheader()
    for event in rows:
        row = dict(event)
        row["symbols"] = ",".join(event.get("symbols") or [])
        writer.writerow(row)
    return out.getvalue()
