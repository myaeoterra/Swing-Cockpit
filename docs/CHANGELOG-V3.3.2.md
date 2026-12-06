# Swing Cockpit V3.3.2 — Safeguards, Freshness and Labelling

Architecture remains **standalone Python + SQLite + Docker V3.3**. No FastAPI, PostgreSQL, Laravel, React, or `app.*` V3.4 code is included.

## Safeguards

1. **Same-bar stop policy is explicit and persisted.** `MARKET_NEXT_OPEN` stops are active on the entry bar; `BUY_STOP` entry-bar stop ordering is marked `AMBIGUOUS_NOT_MODELED` and starts on the next observed session; long `LIMIT` entries may use the same completed bar when the modeled fill remains above the stop.
2. **No retrospective live fills.** Live plans cannot predate creation. Each order stores `created_at`, `first_eligible_session`, `intent_mode`, and `entry_bar_policy`. Manual fill evidence requires an ISO-8601 timestamp with timezone and cannot predate creation. Historical research remains outside the live ledger.
3. **Fill-time revalidation.** Cash and actual initial risk are rechecked atomically at the modeled fill price. Actual initial risk includes entry-to-stop price risk plus modeled entry and estimated exit commissions.
4. **Zero quantity stays zero.** Zero-size plans are labelled not sizeable and have no order form; the API also rejects non-positive shares.
5. **Per-trade cost policy.** Trades persist slippage, per-share commission, minimum commission, and policy version. UI separates paid costs from estimated exit costs. Net R denominator is documented and exposed.

## Freshness

6. Daily freshness now records per symbol: source, file-loaded state, session date, source timestamp, validity, current-bar status, score eligibility, and exclusion reason. Coverage separately reports files loaded, current daily bars, and score-eligible symbols.
7. Closed mode no longer forces freshness to false. It reports stale quote age and classifies it as expected closed-session age or unexpected regular-session staleness.
8. Every provisional frame validates its own quote timestamp/session; it no longer inherits SPY's date.
9. Delayed live end-of-session frames produce `SESSION-END PROVISIONAL`, never `CONFIRMED`. `CONFIRMED DAILY` is emitted only by completed-daily-bar reconciliation. Legacy stored `CONFIRMED` rows are display-labelled as unverified legacy provisional close labels.
10. API telemetry retains the latest 20 failed request endpoints/status/errors. The dashboard surfaces the latest failure and exposes details in the API status tooltip. The market clock explicitly states that US exchange holidays are not checked.

## Labelling

11. Trade plans show actual planned risk dollars/% separately from the maximum budget.
12. Zero-size opportunities show **Not sizeable under current settings**.
13. Stored legacy `EXIT`, `EXIT STOP`, and `STOP INDICATION` rows are display-labelled as historical/legacy indications with a recorded-fill reference when one exists; stored rows are unchanged.
14. `R:R` is renamed **Reward/risk to 2xATR objective**, and the objective price is displayed.
15. Closed mode distinguishes completed daily-close valuation from the latest delayed quote timestamp.
16. Earnings countdown is labelled in **sessions** with its reference date.
17. MQS percentile reason is **high relative proximity rank**; the `NEAR_HIGH` tag remains reserved for the absolute threshold.
18. HIGH/MEDIUM/LOW badges and columns are labelled **review priority — not a recommendation**.

## SQLite migration

Schema version is `332`. Changes are additive. Existing tables and records are retained. The migration creates an integrity-checked backup before altering an existing database. New audit/cost/timing fields are backfilled with explicit legacy labels rather than fabricated execution history.
