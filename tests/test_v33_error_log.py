from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app"))
import apimeter
import journal
import swing_cockpit as cockpit


class ErrorLogTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.old_file, self.old_error_file = apimeter.FILE, apimeter.ERROR_FILE
        self.old_state = dict(apimeter._state)
        self.old_events = list(apimeter._error_events)
        self.old_loaded = apimeter._errors_loaded[0]
        apimeter.FILE = self.root / "api_usage.json"
        apimeter.ERROR_FILE = self.root / "api_error_log.json"
        apimeter._state.update(day=None, requests=0, errors=0, by={}, first_balance=None,
                               balance=None, balance_at=None, failed_requests=[])
        apimeter._error_events = []
        apimeter._errors_loaded[0] = True
        if hasattr(apimeter._operation, "current"):
            del apimeter._operation.current

    def tearDown(self):
        apimeter.FILE, apimeter.ERROR_FILE = self.old_file, self.old_error_file
        apimeter._state.clear(); apimeter._state.update(self.old_state)
        apimeter._error_events = self.old_events
        apimeter._errors_loaded[0] = self.old_loaded
        if hasattr(apimeter._operation, "current"):
            del apimeter._operation.current
        self.tmp.cleanup()

    def test_failed_retries_are_grouped_and_secret_is_removed(self):
        url = "https://api.leeway.tech/api/v1/public/live/SPY.US"
        params = {"multi": "QQQ.US,IWM.US", "apitoken": "TOP-SECRET"}
        op = apimeter.start_operation(url, params)
        apimeter.record(url, 120, 503, params=params)
        apimeter.record(url, 90, 200, params=params)
        apimeter.finish_operation(op, True)

        rows = apimeter.error_events()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["outcome"], "RECOVERED_BY_RETRY")
        self.assertEqual(rows[0]["severity"], "WARNING")
        self.assertEqual(rows[0]["failed_attempts"], 1)
        self.assertEqual(rows[0]["total_attempts"], 2)
        self.assertEqual(rows[0]["symbols"], ["SPY.US", "QQQ.US", "IWM.US"])
        self.assertNotIn("TOP-SECRET", json.dumps(rows[0]))
        self.assertNotIn("apitoken", rows[0]["request"].lower())
        self.assertIn("no known dashboard data loss", rows[0]["effect"])
        self.assertEqual(apimeter.snapshot()["errors"], 1)

    def test_unresolved_live_error_states_snapshot_effect(self):
        url = "https://api.leeway.tech/api/v1/public/live/AAPL.US"
        op = apimeter.start_operation(url, {"apitoken": "secret"})
        apimeter.record(url, 50, 500, params={"apitoken": "secret"})
        apimeter.finish_operation(op, False, RuntimeError("upstream down"))

        event = apimeter.error_events()[0]
        self.assertEqual(event["outcome"], "UNRESOLVED")
        self.assertEqual(event["severity"], "ERROR")
        self.assertIn("last successful snapshot", event["effect"])
        self.assertEqual(event["affected_area"], "Live quotes, valuations and provisional dashboard")
        saved = json.loads(apimeter.ERROR_FILE.read_text(encoding="utf-8"))
        self.assertEqual(saved["version"], 2)
        self.assertEqual(saved["events"][0]["event_id"], event["event_id"])

    def test_application_failure_and_csv_export_are_durable(self):
        apimeter.record_application_error(
            "cockpit_poll", "simulated outage", "Entire live cockpit refresh",
            "The last successful snapshot was retained.", request="manual live refresh")
        summary = apimeter.error_summary()
        self.assertEqual(summary["unresolved_24h"], 1)
        exported = apimeter.error_csv()
        self.assertIn("cockpit_poll", exported)
        self.assertIn("last successful snapshot", exported)
        self.assertIn("affected_area", exported.splitlines()[0])
        self.assertIn("severity", exported.splitlines()[0])

    def test_preupgrade_failed_attempts_are_imported_without_inventing_outcome(self):
        # Keep the seed inside the 30-day retention window. A fixed release-date
        # timestamp makes this regression test fail as time passes.
        apimeter._state["failed_requests"] = [{"at_utc": apimeter._utc_now().isoformat(timespec="seconds"),
                                               "endpoint": "/api/v1/public/live/SPY.US",
                                               "category": "live", "status": 503,
                                               "error": "HTTP 503"}]
        with apimeter._lock:
            apimeter._seed_legacy_failures_locked()
        event = apimeter.error_events()[0]
        self.assertEqual(event["outcome"], "ATTEMPT_OUTCOME_UNKNOWN")
        self.assertEqual(event["severity"], "INFO")
        self.assertIn("cannot be reconstructed", event["effect"])
        self.assertEqual(apimeter.error_summary()["unresolved_24h"], 0)

    def test_error_page_reports_current_data_exclusions(self):
        snap = {"freshness": {
            "quotes": {"received": 1, "requested": 2, "valid_for_session": 1,
                       "symbols": [{"symbol": "SPY.US", "valid": True},
                                   {"symbol": "QQQ.US", "valid": False,
                                    "exclusion_reason": "request_missing_from_response"}]},
            "coverage": {"current_daily_bar": 98, "universe_expected": 100,
                         "score_eligible": 97, "reference_session": "2026-10-30",
                         "analysis_rows": 20, "analysis_candidates": 21},
            "symbols": [{"symbol": "AAPL.US", "exclusion_reason": None},
                        {"symbol": "MSFT.US", "exclusion_reason": "load_error:HTTPError:503"}]
        }}
        event = {"at_utc": "2026-10-31T09:00:00+00:00", "outcome": "UNRESOLVED",
                 "severity": "ERROR",
                 "source": "leeway_api", "request": "/live/QQQ.US", "status": 503,
                 "error": "HTTP 503", "failed_attempts": 5, "total_attempts": 5,
                 "symbols": ["QQQ.US"], "affected_area": "Live quotes",
                 "effect": "Snapshot retained"}
        page = cockpit.render_error_log([event], snap, {"last_refresh_error": "poll failed"})
        self.assertIn("Dedicated error log", page)
        self.assertIn("Affected functionality", page)
        self.assertIn("Severity", page)
        self.assertIn("request_missing_from_response", page)
        self.assertIn("load_error", page)
        self.assertIn("Refresh failed; the last successful snapshot is still displayed", page)
        self.assertIn("/data/api_error_log.json", page)

    def test_existing_sqlite_schema_and_v34_boundary_remain_unchanged(self):
        self.assertEqual(journal.SCHEMA_VERSION, 332)
        source = Path(cockpit.__file__).read_text(encoding="utf-8")
        self.assertIn('if p == "/errors"', source)
        self.assertIn('if p == "/api/errors"', source)
        self.assertNotIn("FastAPI", source)
        self.assertNotIn("sqlalchemy", source.lower())


if __name__ == "__main__":
    unittest.main()
