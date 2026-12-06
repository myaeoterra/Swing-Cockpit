from __future__ import annotations

import contextlib
import io
import json
import sqlite3
import sys
import tempfile
import unittest
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app"))
import journal
import reliability
import apimeter
import swing_cockpit as cockpit


class TempJournal(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.old_db = journal.DB_PATH
        journal.DB_PATH = self.root / "cockpit.db"
        journal._schema_ready.clear()

    def tearDown(self):
        journal.DB_PATH = self.old_db
        journal._schema_ready.clear()
        self.tmp.cleanup()


class MQSTests(unittest.TestCase):
    def test_v33_formula_parity_and_separate_adjustment(self):
        d = pd.DataFrame({
            "symbol": ["A.US", "B.US", "C.US", "D.US"],
            "rs63": [0.4, 0.2, -0.1, 0.0], "r21": [0.1, -0.1, 0.2, 0.0],
            "dist_hi": [-0.01, -0.2, -0.05, -0.4], "rvol": [2.0, 0.5, 1.0, 1.5],
            "trend_atr": [3.0, -1.0, 1.0, 0.0],
            "above50": [True, False, True, False], "above200": [True, True, False, False],
            "earn_soon": [False, True, False, False],
        })
        x = d.copy()
        for k in ("rs63", "r21", "dist_hi", "rvol", "trend_atr"):
            x[f"p_{k}"] = x[k].rank(pct=True).fillna(0.5)
        x["p_trend"] = 0.5 * x["above50"].astype(float) + 0.5 * x["above200"].astype(float)
        raw = sum(w * x[f"p_{k}"] for k, w in cockpit.MQS_WEIGHTS.items())
        legacy = (100 * raw / sum(cockpit.MQS_WEIGHTS.values()) - np.where(x["earn_soon"], 5, 0)).round(1)
        expected = dict(zip(x.symbol, legacy))

        got = cockpit.score_mqs(d.copy())
        self.assertEqual(dict(zip(got.symbol, got.mqs)), expected)
        for row in got.to_dict("records"):
            points = sum(row[f"c_{k}"] for k in cockpit.MQS_WEIGHTS)
            self.assertAlmostEqual(points, row["mqs_base"], places=3)
            self.assertAlmostEqual(round(row["mqs_base"] + row["earnings_adjustment"], 1), row["mqs"], places=1)
            self.assertEqual(row["score_version"], cockpit.MQS_SCORE_VERSION)
        b = got.set_index("symbol").loc["B.US"]
        self.assertEqual(b["earnings_adjustment"], -5.0)


class FillModelTests(unittest.TestCase):
    def test_buy_stop_gap_uses_open_not_stale_trigger(self):
        fill = reliability.model_entry_fill("BUY_STOP", 100, 10, bar_open=108, bar_high=111, bar_low=107,
                                            slippage_bps=10, commission_per_share=0.01, min_commission=0)
        self.assertAlmostEqual(fill["base_price"], 108)
        self.assertAlmostEqual(fill["fill_price"], 108.108)
        self.assertGreater(fill["slippage_cost"], 1.0)

    def test_stop_gap_uses_worse_open(self):
        fill = reliability.model_stop_fill(95, 10, bar_open=90, bar_low=88, slippage_bps=10,
                                           commission_per_share=0, min_commission=0)
        self.assertTrue(fill["gap_through"])
        self.assertEqual(fill["base_price"], 90)
        self.assertAlmostEqual(fill["fill_price"], 89.91)

    def test_quote_freshness_reports_timestamp_and_coverage(self):
        now = datetime.fromisoformat("2026-10-30T15:00:00-04:00")
        q = {"SPY.US": {"ts": "2026-10-30T14:44:00-04:00"}}
        result = reliability.quote_freshness(q, ["SPY.US", "QQQ.US"], now,
                                             lambda row: datetime.fromisoformat(row["ts"]))
        self.assertEqual(result["coverage_pct"], 50.0)
        self.assertEqual(result["newest_quote_age_min"], 16.0)
        self.assertFalse(result["is_stale"])


class SchemaAndLedgerTests(TempJournal):
    def test_additive_migration_backs_up_and_preserves_rows(self):
        con = sqlite3.connect(journal.DB_PATH)
        con.executescript("""
        CREATE TABLE paper_trades(id INTEGER PRIMARY KEY, symbol TEXT, status TEXT, entry_date TEXT,
          entry_price REAL, shares REAL, stop REAL, initial_stop REAL, tags TEXT, priority TEXT, mqs REAL,
          regime TEXT, sector TEXT, spy_entry REAL, note TEXT, opened_at TEXT, exit_date TEXT,
          exit_price REAL, exit_reason TEXT, spy_exit REAL, closed_at TEXT);
        CREATE TABLE signals(id INTEGER PRIMARY KEY, day TEXT, symbol TEXT, tag TEXT, combo TEXT, source TEXT,
          mqs REAL, priority TEXT, regime TEXT, close_raw REAL, UNIQUE(day,symbol,tag,source));
        CREATE TABLE mqs_history(day TEXT, symbol TEXT, mqs REAL, rank INTEGER, reason TEXT, PRIMARY KEY(day,symbol));
        INSERT INTO paper_trades VALUES(1,'AAPL.US','OPEN','2026-10-30',100,2,90,90,'NONE',NULL,80,'MIXED','XLK',700,'','now',NULL,NULL,NULL,NULL,NULL);
        INSERT INTO mqs_history VALUES('2026-10-30','AAPL.US',80,1,'test');
        """)
        con.commit(); con.close()
        changed = journal.ensure_schema(journal.DB_PATH, backup_before_migrate=True)
        self.assertTrue(changed)
        con = sqlite3.connect(journal.DB_PATH)
        self.assertEqual(con.execute("SELECT COUNT(*) FROM paper_trades").fetchone()[0], 1)
        self.assertEqual(con.execute("SELECT COUNT(*) FROM mqs_history").fetchone()[0], 1)
        self.assertEqual(con.execute("PRAGMA user_version").fetchone()[0], journal.SCHEMA_VERSION)
        cols = {r[1] for r in con.execute("PRAGMA table_info(paper_trades)")}
        self.assertIn("fill_source", cols)
        self.assertEqual(con.execute("SELECT fill_source FROM paper_trades").fetchone()[0], "LEGACY_EXPLICIT_FILL")
        con.close()
        backups = list((self.root / "backups").glob("*.db"))
        self.assertEqual(len(backups), 1)
        self.assertEqual(sqlite3.connect(backups[0]).execute("PRAGMA integrity_check").fetchone()[0], "ok")

    def test_plan_is_not_position_then_explicit_fill_creates_position(self):
        journal.ensure_schema(journal.DB_PATH)
        ctx = {"tags": ["BREAKOUT"], "priority": "MEDIUM", "mqs": 88.0, "mqs_base": 93.0,
               "earnings_adjustment": -5.0, "score_version": "test-v1", "etf": "XLK"}
        oid = journal.plan_order({"symbol": "AAPL", "entry_price": 100, "shares": 10, "stop": 95,
                                  "order_type": "BUY_STOP"}, ctx, "RISK-ON", date(2026, 10, 30),
                                  "2026-10-30T08:00:00-04:00", "2026-10-30T07:44:00-04:00", 10_000,
                                 slippage_bps=10, commission_per_share=0.01, min_commission=0)
        self.assertEqual(len(journal.planned_orders()), 1)
        self.assertEqual(len(journal.open_trades()), 0)
        tid = journal.fill_order(oid, 102, "2026-10-30", "DELAYED_QUOTE_MANUAL", "2026-10-30T10:00:00-04:00",
                                 700, date(2026, 10, 30), "2026-10-30T10:01:00-04:00", apply_slippage=True,
                                 account=10_000, risk_pct=1)
        self.assertEqual(len(journal.planned_orders()), 0)
        trade = journal.get_trade(tid)
        self.assertEqual(trade["status"], "OPEN")
        self.assertGreater(trade["entry_price"], 102)
        self.assertEqual(trade["score_version"], "test-v1")
        pf = journal.portfolio_summary(10_000, {"AAPL.US": 104})
        self.assertEqual(pf["planned_orders"], 0)
        self.assertEqual(pf["open_positions"], 1)
        self.assertGreater(pf["portfolio_risk"], 0)

    def test_realized_net_r_includes_commission_and_preserves_planned_r(self):
        journal.ensure_schema(journal.DB_PATH)
        tid = journal.open_trade({"symbol": "MSFT", "entry_price": 100, "shares": 10, "stop": 90,
                                  "fill_source": "MANUAL_EXPLICIT"}, {}, 700, "MIXED",
                                  date(2026, 10, 30), "2026-10-30T10:00:00-04:00",
                                  account=10_000, risk_pct=2, commission_per_share=0.01, min_commission=0)
        journal.close_trade(tid, 110, "TARGET", "2026-10-30", 705, date(2026, 10, 30),
                            "2026-10-30 15:00", commission_per_share=0.01, min_commission=0)
        t = journal.get_trade(tid)
        m = journal.trade_metrics(t)
        self.assertLess(m["pnl"], 100)
        self.assertAlmostEqual(m["planned_r"], 1.0, places=6)
        self.assertLess(m["r"], 1.0)
        self.assertGreater(m["modeled_costs"], 0)

    def test_completed_bar_engine_fills_entry_then_gap_stop(self):
        journal.ensure_schema(journal.DB_PATH)
        store = self.root / "cache" / "store"
        (store / "px").mkdir(parents=True)
        dates = pd.to_datetime(["2026-10-28", "2026-10-29", "2026-10-30"])
        def frame(opens, highs, lows, closes):
            return pd.DataFrame({"date": dates, "open": opens, "high": highs, "low": lows, "close": closes,
                                 "adjusted_close": closes, "volume": [1000, 1000, 1000]})
        frame([99, 108, 90], [101, 112, 92], [98, 105, 88], [100, 110, 89]).to_pickle(store / "px" / "AAPL.US.pkl")
        frame([700, 705, 690], [701, 707, 695], [699, 703, 688], [700, 706, 691]).to_pickle(store / "px" / "SPY.US.pkl")
        oid = journal.plan_order({"symbol": "AAPL", "entry_price": 100, "shares": 2, "stop": 95,
                                  "order_type": "BUY_STOP", "planned_date": "2026-10-28"}, {}, "MIXED",
                                  date(2026, 10, 31), "2026-10-28T08:00:00-04:00", None, 10_000,
                                 slippage_bps=10, commission_per_share=0, min_commission=0)
        old_store = cockpit.STORE
        cockpit.STORE = store
        try:
            events = cockpit.process_paper_ledger(
                SimpleNamespace(slippage_bps=10, commission_per_share=0, min_commission=0,
                                account=10_000, risk=1),
                {"asof": pd.Timestamp("2026-10-30")})
        finally:
            cockpit.STORE = old_store
        order = journal.get_order(oid)
        trade = journal.get_trade(order["trade_id"])
        self.assertEqual(order["status"], "FILLED")
        self.assertEqual(trade["status"], "CLOSED")
        self.assertEqual(trade["exit_reason"], "STOP")
        self.assertEqual(trade["exit_source"], "MODEL_COMPLETED_BAR_GAP")
        self.assertGreaterEqual(len(events), 2)


class SnapshotRetentionTest(unittest.TestCase):
    def test_failed_refresh_does_not_replace_last_successful_snapshot(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            old_snap, old_runtime = cockpit.SNAP, cockpit.RUNTIME
            old_status = dict(cockpit.STATUS)
            old_error_file = apimeter.ERROR_FILE
            old_error_events = list(apimeter._error_events)
            old_errors_loaded = apimeter._errors_loaded[0]
            cockpit.SNAP, cockpit.RUNTIME = root / "snapshot.json", root / "runtime.json"
            apimeter.ERROR_FILE = root / "api_error_log.json"
            apimeter._error_events = []
            apimeter._errors_loaded[0] = True
            cockpit.SNAP.write_text('{"sentinel":"last-success"}', encoding="utf-8")
            cockpit.STATUS.update(last_refresh_error=None, recent_errors=[], consecutive_failures=0, busy=None)
            try:
                with contextlib.redirect_stderr(io.StringIO()):
                    with mock.patch.object(cockpit, "poll", side_effect=RuntimeError("simulated outage")):
                        cockpit.job_poll(SimpleNamespace())
                self.assertEqual(json.loads(cockpit.SNAP.read_text())["sentinel"], "last-success")
                runtime = json.loads(cockpit.RUNTIME.read_text())
                self.assertIn("simulated outage", runtime["last_refresh_error"])
                self.assertEqual(runtime["consecutive_failures"], 1)
            finally:
                cockpit.SNAP, cockpit.RUNTIME = old_snap, old_runtime
                cockpit.STATUS.clear(); cockpit.STATUS.update(old_status)
                apimeter.ERROR_FILE = old_error_file
                apimeter._error_events = old_error_events
                apimeter._errors_loaded[0] = old_errors_loaded


class SafeguardRegressionTests(TempJournal):
    def _store(self, symbol_rows, spy_rows=None):
        store = self.root / "cache" / "store"
        (store / "px").mkdir(parents=True)
        def write(symbol, rows):
            d = pd.DataFrame(rows, columns=["date", "open", "high", "low", "close"])
            d["date"] = pd.to_datetime(d["date"])
            d["adjusted_close"] = d["close"]
            d["volume"] = 1000
            d.to_pickle(store / "px" / f"{symbol}.pkl")
        write("AAPL.US", symbol_rows)
        write("SPY.US", spy_rows or [(r[0], 700, 701, 699, 700) for r in symbol_rows])
        return store

    def _cfg(self, **kw):
        d = dict(account=10_000, risk=1, slippage_bps=0, commission_per_share=0, min_commission=0)
        d.update(kw)
        return SimpleNamespace(**d)

    def test_safeguard_1_next_open_stop_is_evaluated_on_entry_bar(self):
        journal.ensure_schema(journal.DB_PATH)
        store = self._store([
            ("2026-10-28", 99, 101, 98, 100),
            ("2026-10-29", 100, 102, 94, 96),
        ])
        oid = journal.plan_order({"symbol": "AAPL", "entry_price": 100, "shares": 2, "stop": 95,
                                   "order_type": "MARKET_NEXT_OPEN", "planned_date": "2026-10-28"}, {}, "MIXED",
                                  date(2026, 10, 29), "2026-10-28T15:00:00-04:00", None, 10_000,
                                  slippage_bps=0, commission_per_share=0, min_commission=0, risk_pct=1)
        old = cockpit.STORE; cockpit.STORE = store
        try:
            cockpit.process_paper_ledger(self._cfg(), {"asof": pd.Timestamp("2026-10-29")})
        finally:
            cockpit.STORE = old
        trade = journal.get_trade(journal.get_order(oid)["trade_id"])
        self.assertEqual(trade["entry_date"], "2026-10-29")
        self.assertEqual(trade["exit_date"], "2026-10-29")
        self.assertEqual(trade["entry_bar_stop_status"], "TRIGGERED_AND_MODELED")

    def test_safeguard_1_buy_stop_same_bar_is_ambiguous_and_not_modeled(self):
        journal.ensure_schema(journal.DB_PATH)
        store = self._store([
            ("2026-10-28", 99, 101, 90, 98),
            ("2026-10-29", 97, 98, 94, 95),
        ])
        oid = journal.plan_order({"symbol": "AAPL", "entry_price": 100, "shares": 2, "stop": 95,
                                   "order_type": "BUY_STOP", "planned_date": "2026-10-28"}, {}, "MIXED",
                                  date(2026, 10, 29), "2026-10-28T08:00:00-04:00", None, 10_000,
                                  slippage_bps=0, commission_per_share=0, min_commission=0, risk_pct=1)
        old = cockpit.STORE; cockpit.STORE = store
        try:
            cockpit.process_paper_ledger(self._cfg(), {"asof": pd.Timestamp("2026-10-28")})
            trade = journal.get_trade(journal.get_order(oid)["trade_id"])
            self.assertEqual(trade["status"], "OPEN")
            self.assertEqual(trade["entry_bar_stop_status"], "AMBIGUOUS_NOT_MODELED")
            cockpit.process_paper_ledger(self._cfg(), {"asof": pd.Timestamp("2026-10-29")})
        finally:
            cockpit.STORE = old
        trade = journal.get_trade(journal.get_order(oid)["trade_id"])
        self.assertEqual(trade["exit_date"], "2026-10-29")

    def test_safeguard_2_rejects_historical_plan_and_precreation_observation(self):
        journal.ensure_schema(journal.DB_PATH)
        with self.assertRaisesRegex(ValueError, "cannot precede order creation"):
            journal.plan_order({"symbol": "AAPL", "entry_price": 100, "shares": 2, "stop": 95,
                                "order_type": "BUY_STOP", "planned_date": "2026-10-29"}, {}, "MIXED",
                               date(2026, 10, 30), "2026-10-30T08:00:00-04:00", None, 10_000,
                               commission_per_share=0, min_commission=0, risk_pct=1)
        oid = journal.plan_order({"symbol": "AAPL", "entry_price": 100, "shares": 2, "stop": 95,
                                   "order_type": "BUY_STOP", "planned_date": "2026-10-30"}, {}, "MIXED",
                                  date(2026, 10, 30), "2026-10-30T08:00:00-04:00", None, 10_000,
                                  commission_per_share=0, min_commission=0, risk_pct=1)
        with self.assertRaisesRegex(ValueError, "precedes order creation"):
            journal.fill_order(oid, 101, "2026-10-30", "DELAYED_QUOTE_MANUAL",
                               "2026-10-30T07:59:00-04:00", 700, date(2026, 10, 30),
                               "2026-10-30T10:00:00-04:00", account=10_000, risk_pct=1)

    def test_safeguard_3_rechecks_gap_risk_and_cash_at_fill(self):
        journal.ensure_schema(journal.DB_PATH)
        oid = journal.plan_order({"symbol": "AAPL", "entry_price": 100, "shares": 10, "stop": 95,
                                   "order_type": "BUY_STOP"}, {}, "MIXED", date(2026, 10, 30),
                                  "2026-10-30T08:00:00-04:00", None, 10_000,
                                  slippage_bps=0, commission_per_share=0, min_commission=0, risk_pct=1)
        with self.assertRaisesRegex(ValueError, "fill-time initial risk"):
            journal.fill_order(oid, 106, "2026-10-30", "DELAYED_QUOTE_MANUAL",
                               "2026-10-30T10:00:00-04:00", 700, date(2026, 10, 30),
                               "2026-10-30T10:01:00-04:00", account=10_000, risk_pct=1)
        journal.cancel_order(oid, "2026-10-30T10:02:00-04:00")
        oid = journal.plan_order({"symbol": "AAPL", "entry_price": 100, "shares": 9, "stop": 99,
                                   "order_type": "BUY_STOP"}, {}, "MIXED", date(2026, 10, 30),
                                  "2026-10-30T08:00:00-04:00", None, 1_000,
                                  slippage_bps=0, commission_per_share=0, min_commission=0, risk_pct=100)
        with self.assertRaisesRegex(ValueError, "fill-time cash needed"):
            journal.fill_order(oid, 120, "2026-10-30", "DELAYED_QUOTE_MANUAL",
                               "2026-10-30T10:00:00-04:00", 700, date(2026, 10, 30),
                               "2026-10-30T10:01:00-04:00", account=1_000, risk_pct=100)

    def test_safeguard_4_zero_size_is_blocked_not_rounded_up(self):
        journal.ensure_schema(journal.DB_PATH)
        with self.assertRaisesRegex(ValueError, "shares must be > 0"):
            journal.plan_order({"symbol": "LLY", "entry_price": 1000, "shares": 0, "stop": 900}, {}, "MIXED",
                               date(2026, 10, 30), "2026-10-30T08:00:00-04:00", None, 100,
                               risk_pct=1)
        row = {"close": 1000, "atr_raw": 20, "tags": [], "low10_raw": 900,
               "sma20_raw": 950, "hi_raw": 1100}
        plan = cockpit.trade_plan(row, SimpleNamespace(account=100, risk=1, max_pos=25, stop="structural",
                                                        commission_per_share=0.005, min_commission=1))
        self.assertEqual(plan["shares"], 0)
        self.assertFalse(plan["sizeable"])
        self.assertEqual(plan["size_status"], "NOT_SIZEABLE_UNDER_CURRENT_SETTINGS")

    def test_safeguard_5_trade_keeps_cost_policy_and_paid_vs_estimated(self):
        journal.ensure_schema(journal.DB_PATH)
        tid = journal.open_trade({"symbol": "MSFT", "entry_price": 100, "shares": 10, "stop": 90}, {},
                                 700, "MIXED", date(2026, 10, 30), "2026-10-30T10:00:00-04:00",
                                 account=10_000, risk_pct=2, slippage_bps=7,
                                 commission_per_share=0.1, min_commission=0)
        opened = journal.get_trade(tid)
        m = journal.trade_metrics(opened, 105)
        self.assertAlmostEqual(m["paid_costs"], 1.0)
        self.assertAlmostEqual(m["estimated_costs"], 1.0)
        self.assertIn('"slippage_bps": 7.0', opened["cost_policy"])
        journal.close_trade(tid, 110, "TARGET", "2026-10-30", 705, date(2026, 10, 30),
                            "2026-10-30T15:00:00-04:00")
        closed = journal.get_trade(tid)
        self.assertAlmostEqual(closed["exit_commission"], 1.0)
        self.assertEqual(closed["exit_cost_status"], "MODELED_PAID")
        self.assertEqual(journal.trade_metrics(closed)["estimated_costs"], 0.0)


class FreshnessAndLabelTests(TempJournal):
    def test_per_symbol_quote_validity_rejects_wrong_session(self):
        now = datetime.fromisoformat("2026-10-30T15:00:00-04:00")
        quotes = {"SPY.US": {"timestamp": now.timestamp(), "close": 700},
                  "AAPL.US": {"timestamp": datetime.fromisoformat("2026-10-29T16:00:00-04:00").timestamp(), "close": 100}}
        fresh = reliability.quote_freshness(quotes, ["SPY.US", "AAPL.US", "MSFT.US"], now, cockpit.quote_time)
        meta = {x["symbol"]: x for x in fresh["symbols"]}
        self.assertTrue(meta["SPY.US"]["valid"])
        self.assertEqual(meta["MSFT.US"]["exclusion_reason"], "request_missing_from_response")
        daily = pd.DataFrame({"open": [99], "high": [101], "low": [98], "close": [100],
                              "raw_close": [100], "volume": [1000]}, index=pd.to_datetime(["2026-10-29"]))
        self.assertIsNone(cockpit.provisional(daily, quotes["AAPL.US"], pd.Timestamp("2026-10-30")))

    def test_live_close_is_provisional_and_daily_bar_is_confirmed(self):
        journal.ensure_schema(journal.DB_PATH)
        old_state, old_db = cockpit.STATE, cockpit.DB_PATH
        cockpit.STATE, cockpit.DB_PATH = self.root / "state.json", journal.DB_PATH
        cfg = SimpleNamespace(webhook=None, webhook_min="HIGH")
        rows = [{"symbol": "AAPL.US", "tags": ["BREAKOUT"], "priority": "HIGH", "close": 101,
                 "chg_1d": 0.02, "hi_raw": 100, "plan": {"entry": 101, "stop": 95, "rr": 2, "atr_objective": 113, "valid": True}}]
        try:
            live = cockpit.make_alerts(rows, [], {"label": "RISK-ON"},
                                       datetime.fromisoformat("2026-10-30T16:15:00-04:00"), True, True, cfg)
            self.assertTrue(any(a["type"] == "SESSION-END PROVISIONAL" for a in live))
            self.assertFalse(any(a["type"] == "CONFIRMED" for a in live))
            daily = cockpit.make_daily_reconciliation_alerts(rows, {"label": "RISK-ON"},
                                                               pd.Timestamp("2026-10-30"), cfg)
            self.assertTrue(any(a["type"] == "CONFIRMED DAILY" for a in daily))
        finally:
            cockpit.STATE, cockpit.DB_PATH = old_state, old_db

    def test_labels_reserve_near_high_and_mark_historical_exit(self):
        self.assertEqual(cockpit.REASON_TXT["dist_hi"], "high relative proximity rank")
        shown = cockpit.alert_for_display({"day": "2026-10-01", "time_et": "16:00", "priority": "EXIT",
                                           "type": "EXIT STOP", "symbol": "AAPL", "detail": "old"},
                                          "2026-10-30")
        self.assertEqual(shown["type"], "HISTORICAL STOP INDICATION")
        self.assertIn("not an execution instruction", shown["detail"])


if __name__ == "__main__":
    unittest.main()
