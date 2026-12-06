from __future__ import annotations

import json
import sqlite3
import sys
import tempfile
import unittest
from datetime import date, datetime
from html.parser import HTMLParser
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app"))
import journal
import reliability
import apimeter
import shared_logic
import swing_cockpit as cockpit
import swing_dashboard as daily


class IsolatedJournal(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.old_db = journal.DB_PATH
        journal.DB_PATH = self.root / "cockpit.db"
        journal._schema_ready.clear()
        journal.ensure_schema(journal.DB_PATH)

    def tearDown(self):
        journal.DB_PATH = self.old_db
        journal._schema_ready.clear()
        self.tmp.cleanup()


class CalculationSignOffTests(unittest.TestCase):
    def test_mqs_components_earnings_adjustment_and_final_score(self):
        source = pd.DataFrame({
            "symbol": ["A.US", "B.US", "C.US", "D.US"],
            "rs63": [0.4, 0.2, -0.1, 0.0],
            "r21": [0.1, -0.1, 0.2, 0.0],
            "dist_hi": [-0.01, -0.2, -0.05, -0.4],
            "rvol": [2.0, 0.5, 1.0, 1.5],
            "trend_atr": [3.0, -1.0, 1.0, 0.0],
            "above50": [True, False, True, False],
            "above200": [True, True, False, False],
            "earn_soon": [False, True, False, False],
        })
        scored = cockpit.score_mqs(source).set_index("symbol")
        self.assertAlmostEqual(scored.loc["A.US", "mqs_base"], 96.0526, places=4)
        self.assertEqual(scored.loc["A.US", "earnings_adjustment"], 0.0)
        self.assertEqual(scored.loc["A.US", "mqs"], 96.1)
        self.assertAlmostEqual(scored.loc["B.US", "mqs_base"], 48.6842, places=4)
        self.assertEqual(scored.loc["B.US", "earnings_adjustment"], -5.0)
        self.assertEqual(scored.loc["B.US", "mqs"], 43.7)
        for row in scored.to_dict("records"):
            self.assertAlmostEqual(sum(row[f"c_{k}"] for k in cockpit.MQS_WEIGHTS), row["mqs_base"], places=3)

    def test_nonfinite_required_mqs_input_has_explicit_exclusion(self):
        feature = {"rs63": 0.1, "r21": 0.2, "dist_hi": -0.1, "rvol": np.nan,
                   "trend_atr": np.inf, "above50": True, "above200": True, "earn_soon": False}
        self.assertEqual(cockpit.feature_exclusion_reason(feature),
                         "feature_missing_or_nonfinite:rvol,trend_atr")

    def test_trade_plan_uses_displayed_rounded_stop_for_risk_and_size(self):
        row = {"close": 100.0, "atr_raw": 20.0, "tags": [], "low10_raw": 94.994,
               "sma20_raw": 95.006, "hi_raw": 110.0}
        cfg = SimpleNamespace(account=10_000, risk=1.0, max_pos=25.0, stop="structural",
                              commission_per_share=0.005, min_commission=1.0)
        plan = cockpit.trade_plan(row, cfg)
        self.assertEqual(plan["entry"], 100.0)
        self.assertEqual(plan["stop"], 94.99)
        self.assertAlmostEqual(plan["risk_ps"], 5.01, places=8)
        self.assertEqual(plan["shares"], 19)
        self.assertAlmostEqual(plan["dollar_risk"], 95.19, places=8)
        self.assertAlmostEqual(plan["planned_risk_with_costs"], 97.19, places=8)
        self.assertAlmostEqual(plan["targets"][1], 110.02, places=8)

    def test_zero_size_plan_remains_zero(self):
        row = {"close": 1000.0, "atr_raw": 20.0, "tags": [], "low10_raw": 900.0,
               "sma20_raw": 950.0, "hi_raw": 1100.0}
        cfg = SimpleNamespace(account=100, risk=1, max_pos=25, stop="structural",
                              commission_per_share=0.005, min_commission=1)
        plan = cockpit.trade_plan(row, cfg)
        self.assertEqual(plan["shares"], 0)
        self.assertFalse(plan["sizeable"])
        self.assertEqual(plan["size_status"], "NOT_SIZEABLE_UNDER_CURRENT_SETTINGS")

    def test_price_provenance_reconciles_symbol_quote_and_completed_close(self):
        completed = pd.DataFrame({"raw_close": [105.0]}, index=pd.to_datetime(["2026-10-30"]))
        meta = {"timestamp": "2026-10-31T14:43:00-04:00", "session_date": "2026-10-31",
                "valid": True, "exclusion_reason": None}
        live = cockpit.valuation_provenance(completed, {"close": 106.5}, meta, True)
        self.assertEqual(live["price_basis"], "DELAYED_LIVE_QUOTE_PROVISIONAL")
        self.assertEqual(live["price_timestamp"], meta["timestamp"])
        self.assertEqual(live["delayed_quote_price"], 106.5)
        self.assertEqual(live["completed_close"], 105.0)
        self.assertEqual(live["completed_close_session"], "2026-10-30")
        closed = cockpit.valuation_provenance(completed, {"close": 106.5}, meta, False)
        self.assertEqual(closed["price_basis"], "COMPLETED_DAILY_CLOSE")
        self.assertIsNone(closed["price_timestamp"])
        self.assertEqual(closed["price_session_date"], "2026-10-30")

    def test_review_status_uses_session_low_and_preserves_missing_position(self):
        self.assertEqual(cockpit.position_review_status(94.0, 95.0, 2, True),
                         "PROVISIONAL STOP INDICATION")
        self.assertEqual(cockpit.position_review_status(94.0, 95.0, 2, False),
                         "HISTORICAL STOP INDICATION")
        self.assertEqual(cockpit.position_review_status(None, 95.0, 2, True, False), "DATA REVIEW")
        self.assertEqual(cockpit.position_review_status(100.0, 95.0, 20, False), "TIME REVIEW")

    def test_review_priority_downgrades_are_deterministic(self):
        base = {"tags": ["BREAKOUT", "VOL_SURGE"], "days_to_earnings": None}
        self.assertEqual(cockpit.priority(base, "RISK-ON")[0], "HIGH")
        near_earnings = {**base, "days_to_earnings": 3}
        priority, reasons = cockpit.priority(near_earnings, "RISK-OFF")
        self.assertEqual(priority, "LOW")
        self.assertEqual(len([r for r in reasons if r.startswith("downgraded:")]), 2)


class FreshnessAndFillEdgeTests(IsolatedJournal):
    def test_quote_freshness_rejects_missing_stale_and_future_timestamps(self):
        now = datetime.fromisoformat("2026-10-30T15:00:00-04:00")
        quotes = {
            "OK.US": {"ts": "2026-10-30T14:44:00-04:00"},
            "STALE.US": {"ts": "2026-10-30T13:00:00-04:00"},
            "FUTURE.US": {"ts": "2026-10-30T15:10:00-04:00"},
        }
        result = reliability.quote_freshness(
            quotes, ["OK.US", "STALE.US", "FUTURE.US", "MISSING.US"], now,
            lambda row: datetime.fromisoformat(row["ts"]))
        rows = {r["symbol"]: r for r in result["symbols"]}
        self.assertTrue(rows["OK.US"]["valid"])
        self.assertEqual(rows["STALE.US"]["exclusion_reason"], "stale_quote")
        self.assertEqual(rows["FUTURE.US"]["exclusion_reason"], "future_quote_timestamp")
        self.assertEqual(rows["MISSING.US"]["exclusion_reason"], "request_missing_from_response")
        self.assertEqual(rows["FUTURE.US"]["future_by_minutes"], 10.0)

    def test_future_manual_fill_evidence_is_rejected(self):
        oid = journal.plan_order(
            {"symbol": "AAPL", "entry_price": 100, "shares": 10, "stop": 95, "order_type": "BUY_STOP"},
            {}, "MIXED", date(2026, 10, 30), "2026-10-30T08:00:00-04:00", None, 10_000,
            slippage_bps=0, commission_per_share=0, min_commission=0, risk_pct=1)
        with self.assertRaisesRegex(ValueError, "after the fill recording time"):
            journal.fill_order(
                oid, 100, "2026-10-30", "DELAYED_QUOTE_MANUAL", "2026-10-30T10:05:00-04:00",
                700, date(2026, 10, 30), "2026-10-30T10:00:00-04:00",
                apply_slippage=False, account=10_000, risk_pct=1)

    def test_portfolio_cash_risk_costs_pnl_and_r_reconcile(self):
        journal.open_trade(
            {"symbol": "AAPL", "entry_price": 100, "shares": 10, "stop": 95,
             "fill_source": "MANUAL_EXPLICIT"}, {}, 700, "MIXED", date(2026, 10, 30),
            "2026-10-30T10:00:00-04:00", account=10_000, risk_pct=1,
            slippage_bps=0, commission_per_share=0, min_commission=1)
        journal.plan_order(
            {"symbol": "MSFT", "entry_price": 200, "shares": 5, "stop": 190,
             "order_type": "BUY_STOP"}, {}, "MIXED", date(2026, 10, 30),
            "2026-10-30T08:00:00-04:00", None, 10_000,
            slippage_bps=0, commission_per_share=0, min_commission=1, risk_pct=1)
        summary = journal.portfolio_summary(10_000, {"AAPL.US": 110})
        self.assertAlmostEqual(summary["available_cash"], 7_998.0, places=8)
        self.assertAlmostEqual(summary["committed_capital"], 2_002.0, places=8)
        self.assertAlmostEqual(summary["portfolio_risk"], 100.0, places=8)
        self.assertAlmostEqual(summary["portfolio_risk_with_costs"], 104.0, places=8)
        self.assertAlmostEqual(summary["unrealized_net_pnl"], 98.0, places=8)
        self.assertAlmostEqual(summary["equity_estimate"], 10_098.0, places=8)
        trade = journal.open_trades()[0]
        metrics = journal.trade_metrics(trade, 110)
        self.assertAlmostEqual(metrics["pnl"], 98.0, places=8)
        self.assertAlmostEqual(metrics["net_r_denominator"], 52.0, places=8)
        self.assertAlmostEqual(metrics["r"], 98.0 / 52.0, places=8)

    def test_completed_bar_gap_entry_and_stop_reconcile_in_isolated_database(self):
        store = self.root / "cache" / "store"
        (store / "px").mkdir(parents=True)
        dates = pd.to_datetime(["2026-10-28", "2026-10-29", "2026-10-30"])

        def write(symbol, opens, highs, lows, closes):
            pd.DataFrame({"date": dates, "open": opens, "high": highs, "low": lows,
                          "close": closes, "adjusted_close": closes,
                          "volume": [1000, 1000, 1000]}).to_pickle(store / "px" / f"{symbol}.pkl")

        write("AAPL.US", [99, 108, 90], [101, 112, 92], [98, 105, 88], [100, 110, 89])
        write("SPY.US", [700, 705, 690], [701, 707, 695], [699, 703, 688], [700, 706, 691])
        oid = journal.plan_order(
            {"symbol": "AAPL", "entry_price": 100, "shares": 2, "stop": 95,
             "order_type": "BUY_STOP", "planned_date": "2026-10-28"}, {}, "MIXED",
            date(2026, 10, 31), "2026-10-28T15:00:00-04:00", None, 10_000,
            slippage_bps=10, commission_per_share=0, min_commission=0, risk_pct=1)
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
        self.assertAlmostEqual(trade["entry_price"], 108.108, places=6)
        self.assertAlmostEqual(trade["exit_price"], 89.91, places=6)
        self.assertEqual(trade["exit_source"], "MODEL_COMPLETED_BAR_GAP")
        self.assertGreaterEqual(len(events), 2)


class BugFixRegressionTests(unittest.TestCase):
    @staticmethod
    def _regime_frames():
        dates = pd.date_range("2025-11-17", periods=250, freq="B")
        early = np.linspace(600.0, 700.0, 200)
        recent = np.linspace(740.0, 760.0, 50)
        spy_close = np.concatenate([early, recent])
        spy_close[-1] = 710.0  # above SMA200, below SMA50
        qqq_close = np.linspace(400.0, 520.0, 250)
        qqq_close[-1] = 450.0  # below SMA50
        spy = pd.DataFrame({"close": spy_close, "raw_close": spy_close}, index=dates)
        qqq = pd.DataFrame({"close": qqq_close, "raw_close": qqq_close}, index=dates)
        return spy, qqq

    def test_live_and_daily_regime_agree_for_same_completed_snapshot(self):
        spy, qqq = self._regime_frames()
        breadth = {"above50": 39.0, "above200": 43.0, "n": 99}
        live_result = cockpit.regime(spy, qqq, breadth)
        daily_result = daily.regime(spy, qqq, breadth)
        self.assertEqual(live_result, daily_result)
        self.assertEqual(live_result["label"], "RISK-OFF")
        self.assertEqual(live_result["score"], 1)
        self.assertEqual(len(live_result["checks"]), 5)

    def test_daily_and_live_use_identical_plan_and_position_size(self):
        row = {"close": 344.63, "atr_raw": 6.9, "tags": ["NEAR_HIGH"],
               "low10_raw": 338.70, "sma20_raw": 340.0, "hi_raw": 345.0}
        settings = {"account": 10_000, "risk": 1.0, "max_pos": 25.0,
                    "stop": "structural", "commission_per_share": 0.005,
                    "min_commission": 1.0}
        live_plan = cockpit.trade_plan(dict(row), SimpleNamespace(**settings))
        daily_row = daily.apply_trade_plans([dict(row)], settings)[0]
        self.assertEqual(daily_row["plan"], live_plan)
        self.assertEqual(live_plan["shares"], 7)
        self.assertLessEqual(live_plan["capital"], 2_500)
        self.assertLessEqual(live_plan["planned_risk_with_costs"], 100)

    def test_daily_html_renders_shared_checks_settings_sessions_and_na_surprise(self):
        spy, qqq = self._regime_frames()
        breadth = {"above50": 39.0, "above200": 43.0, "n": 99}
        reg = daily.regime(spy, qqq, breadth)
        reg.update({"spy_close": 710.0, "spy_sma200": 675.0, "spy_1d": -0.01,
                    "spy_21d": -0.02, "pct_above_50": 39.0, "pct_above_200": 43.0})
        row = {"symbol": "TEST.US", "name": "Test", "tags": [], "spark": [99.0, 100.0],
               "close": 100.0, "chg_1d": 0.01, "ret_21d": 0.02, "rs_63d": 0.03,
               "from_52w_high": -0.01, "rsi2": 40.0, "rvol": 1.0, "atr_pct": 0.02,
               "stop_10d_low": 95.0, "low10_raw": 95.0, "sma20_raw": 98.0,
               "atr_raw": 2.0, "hi_raw": 101.0, "risk_pct": 0.05,
               "next_earnings": "2026-11-02", "days_to_earnings": 1,
               "last_surprise": None, "last_surprise_status": "MISSING_ACTUAL",
               "last_actual": None, "last_estimate": 2.5,
               "above_50": False, "above_200": True}
        settings = {"account": 10_000, "risk": 1.0, "max_pos": 25.0,
                    "stop": "structural", "commission_per_share": 0.005,
                    "min_commission": 1.0}
        daily.apply_trade_plans([row], settings)
        page = daily.build_html(pd.Timestamp("2026-10-30"), reg, [row], [], settings)
        HTMLParser().feed(page)
        self.assertIn("RISK-OFF", page)
        self.assertIn("QQQ &gt; SMA50", page)
        self.assertIn("1 session", page)
        self.assertIn("missing actual", page)
        self.assertIn("max position 25%", page)

    def test_supplied_earnings_cache_formats_and_missing_actual(self):
        fixtures = Path(__file__).with_name("fixtures")
        abnb = json.loads((fixtures / "ABNB.US.json").read_text(encoding="utf-8"))
        abt = json.loads((fixtures / "ABT.US.json").read_text(encoding="utf-8"))
        missing = shared_logic.earnings_surprise(abnb[-1]["actual"], abnb[-1]["estimate"])
        self.assertEqual(missing["status"], "MISSING_ACTUAL")
        self.assertIsNone(missing["value"])
        explicit_zero_row = next(row for row in abnb if row["report_date"] == "2025-11-06")
        explicit_zero = shared_logic.earnings_surprise(explicit_zero_row["actual"], explicit_zero_row["estimate"])
        self.assertEqual(explicit_zero["status"], "EXPLICIT_ZERO_ACTUAL")
        self.assertEqual(explicit_zero["value"], -1.0)
        normal = shared_logic.earnings_surprise(abt[-1]["actual"], abt[-1]["estimate"])
        self.assertEqual(normal["status"], "CALCULATED")
        self.assertAlmostEqual(normal["value"], (1.42 - 1.43) / 1.43)
        synthetic_missing = shared_logic.earnings_surprise(None, "2.50")
        self.assertIsNone(synthetic_missing["value"])

    def test_legacy_completed_close_position_is_labeled_and_counted_consistently(self):
        snap = {"mode": "CLOSED", "daily_asof": "2026-10-30", "quote_time": None,
                "rows": [], "positions": [{"symbol": "LLY.US", "last": 1417.54,
                                               "valuation_basis": None, "status": "HOLD"}],
                "portfolio": {"unvalued_positions": 1}}
        normalized = cockpit.normalize_snapshot_valuation(snap)
        position = normalized["positions"][0]
        self.assertEqual(position["valuation_basis"], "COMPLETED_DAILY_CLOSE")
        self.assertEqual(position["valuation_session_date"], "2026-10-30")
        self.assertEqual(normalized["portfolio"]["unvalued_positions"], 0)

    def test_missing_position_valuation_is_data_review_with_specific_reason(self):
        snap = {"mode": "CLOSED", "daily_asof": "2026-10-30", "quote_time": None,
                "rows": [], "positions": [{"symbol": "BAD.US", "last": None,
                                               "valuation_basis": None, "status": "HOLD"}],
                "portfolio": {}}
        normalized = cockpit.normalize_snapshot_valuation(snap)
        position = normalized["positions"][0]
        self.assertEqual(position["status"], "DATA REVIEW")
        self.assertNotIn("unknown", position["valuation_exclusion_reason"])
        self.assertEqual(normalized["portfolio"]["unvalued_positions"], 1)

    def test_error_attempt_counter_separates_logged_and_unattributed(self):
        events = [{"at_utc": "2026-10-31T12:00:00+00:00", "source": "leeway_api",
                   "failed_attempts": 3}]
        result = apimeter.reconcile_attempt_errors(81, "2026-10-31", events)
        self.assertEqual(result["logged_error_operations_today"], 1)
        self.assertEqual(result["logged_failed_attempts_today"], 3)
        self.assertEqual(result["legacy_unattributed_attempt_errors_today"], 78)
        no_log = apimeter.reconcile_attempt_errors(81, "2026-10-31", [])
        self.assertEqual(no_log["legacy_unattributed_attempt_errors_today"], 81)

    def test_minor_session_and_closed_age_labels(self):
        self.assertEqual(shared_logic.session_count(1), "1 session")
        self.assertEqual(shared_logic.session_count(2), "2 sessions")
        freshness = {"symbols": [{"symbol": "A.US", "exclusion_reason": "stale_quote"}]}
        cockpit.contextualize_quote_exclusions(freshness, "EXPECTED_CLOSED_SESSION_AGE")
        self.assertEqual(freshness["symbols"][0]["exclusion_reason"], "expected_closed_session_age")
        self.assertEqual(freshness["symbols"][0]["raw_exclusion_reason"], "stale_quote")


class LabelAndPackageRegressionTests(IsolatedJournal):
    def test_dashboard_renders_price_sources_cost_risk_and_exclusions(self):
        plan = {"entry": 100.0, "entry_type": "At market (last price)", "valid": True,
                "stops": [{"key": "structural", "label": "10-day low", "stop": 95.0,
                           "risk_ps": 5.0, "risk_pct": 0.05, "shares": 19}],
                "stop": 95.0, "stop_label": "10-day low", "risk_ps": 5.0,
                "risk_pct": 0.05, "targets": [105.0, 110.0, 115.0], "atr_objective": 110.0,
                "rr": 2.0, "shares": 19, "capital": 1900.0, "cap_pct": 0.19,
                "dollar_risk": 95.0, "planned_risk_with_costs": 97.0,
                "planned_risk_pct_account": 0.0097, "max_risk_budget": 100.0,
                "max_risk_pct": 0.01, "sizeable": True, "size_status": "SIZEABLE"}
        row = {"symbol": "AAPL.US", "name": "Apple", "sector": "Technology", "etf": "XLK",
               "sector_chg": None, "in_top": True, "mqs": 80.0, "mqs_rank": 1,
               "mqs_base": 85.0, "earnings_adjustment": -5.0, "score_version": cockpit.MQS_SCORE_VERSION,
               "reason": "strong RS vs SPY", "comps": {}, "contributions": {}, "tags": ["BREAKOUT"],
               "priority": "MEDIUM", "prio_why": ["single strong setup"], "close": 100.0,
               "low_raw": 98.0, "high_raw": 101.0, "chg_1d": 0.01, "ret_21d": 0.1,
               "rs63": 0.05, "dist_hi": -0.01, "hi_raw": 101.0, "low10_raw": 95.0,
               "sma20_raw": 97.0, "atr_raw": 5.0, "rvol": 1.2, "rsi2": 50.0,
               "next_earnings": None, "days_to_earnings": None, "spark": [99.0, 100.0],
               "plan": plan, "price_basis": "COMPLETED_DAILY_CLOSE", "price_timestamp": None,
               "price_session_date": "2026-10-30", "price_exclusion_reason": None}
        snap = {"version": "V3.3.4.1", "score_version": cockpit.MQS_SCORE_VERSION,
                "built": "2026-10-31 12:00", "built_at": "2026-10-31T12:00:00-04:00",
                "mode": "CLOSED", "quote_time": None,
                "latest_delayed_quote_time": "2026-10-30T15:45:00-04:00",
                "daily_asof": "2026-10-30", "asof": "2026-10-30",
                "regime": {"label": "MIXED", "score": 3, "checks": [("test", True)]},
                "indexes": [], "breadth": {"above50": 50.0, "above200": 50.0, "n": 1},
                "sectors": [], "rows": [row], "positions": [], "error": None, "missing": [],
                "portfolio": {"available_cash": 8000.0, "committed_capital": 2000.0,
                              "portfolio_risk": 95.0, "portfolio_risk_with_costs": 97.0,
                              "planned_orders": 0, "unvalued_positions": 0},
                "freshness": {"is_stale": True, "staleness_context": "EXPECTED_CLOSED_SESSION_AGE",
                              "quotes": {"newest_quote_at": "2026-10-30T15:45:00-04:00",
                                         "newest_quote_age_min": 1215.0, "expected_delay_min": 15.0,
                                         "stale_after_min": 30.0, "received": 1, "requested": 2,
                                         "coverage_pct": 50.0, "valid_for_session": 0,
                                         "symbols": [{"symbol": "MSFT.US", "valid": False,
                                                      "timestamp": None,
                                                      "exclusion_reason": "request_missing_from_response"}]},
                              "coverage": {"files_loaded": 1, "universe_expected": 2,
                                           "current_daily_bar": 1, "reference_session": "2026-10-30",
                                           "daily_bar_oldest": "2026-10-30", "score_eligible": 1,
                                           "score_eligible_pct": 50.0,
                                           "exclusion_counts": {"load_error": 1}},
                              "symbols": [{"symbol": "MSFT.US", "session_date": None,
                                           "exclusion_reason": "load_error:HTTPError:503"}],
                              "analysis_exclusions": [{"symbol": "MSFT.US",
                                                       "exclusion_reason": "daily_price_unavailable"}]},
                "settings": {"account": 10_000.0, "risk": 1.0, "stop": "structural",
                             "max_pos": 25.0, "slippage_bps": 5.0,
                             "commission_per_share": 0.005, "min_commission": 1.0}}
        page = cockpit.render(snap, {}, [], {"runtime": {}, "version": "3.3.4.1", "next_poll": None})
        HTMLParser().feed(page)
        self.assertIn("Swing Cockpit V3.3.4.1", page)
        self.assertIn("Valuation price", page)
        self.assertIn("completed close 2026-10-30", page)
        self.assertIn("stop risk incl. commissions", page)
        self.assertIn("Per-symbol data exclusions (3)", page)
        self.assertIn("daily_price_unavailable", page)

    def test_historical_alert_label_is_not_an_execution_instruction(self):
        shown = cockpit.alert_for_display(
            {"day": "2026-10-01", "time_et": "16:00", "priority": "EXIT",
             "type": "EXIT STOP", "symbol": "AAPL", "detail": "old"},
            "2026-10-30")
        self.assertEqual(shown["type"], "HISTORICAL STOP INDICATION")
        self.assertIn("not an execution instruction", shown["detail"])

    def test_release_package_has_no_legacy_interpolation_or_v34_test_collision(self):
        package = Path(__file__).resolve().parents[2]
        deploy_path = package / "deploy-v3.3.4.1.ps1"
        if deploy_path.exists():  # present in the intact release; absent after payload-only overlay
            deploy = deploy_path.read_text(encoding="utf-8")
            self.assertNotIn("$id:", deploy)
            self.assertIn('Join-Path $PackageRoot "payload"', deploy)
            self.assertIn("PAYLOAD-SHA256SUMS.txt", deploy)
        banned = ["test_api.py", "test_research.py", "test_strategy.py", "test_trades.py", "conftest.py"]
        self.assertEqual([name for name in banned if (package / "payload" / "tests" / name).exists()], [])


if __name__ == "__main__":
    unittest.main()
