# Changelog — Swing Cockpit V3.3.4

Release date: 2026-10-31

## Corrected

- Reconciled each symbol's completed close, delayed quote and position valuation to its own source session/timestamp.
- Kept open positions visible when a quote/daily analysis input is missing; these rows are marked `DATA REVIEW` with the exclusion reason.
- Changed stop-review detection from last price/close to session low and separated `PROVISIONAL STOP INDICATION` from `HISTORICAL STOP INDICATION`.
- Excluded MQS rows with missing/non-finite required features and recorded exact exclusion keys.
- Recalculated stop risk, targets, sizing and planned risk from the same two-decimal stop displayed to the user.
- Added cost-inclusive portfolio stop-risk totals while retaining price-only totals for compatibility and audit comparison.
- Rejected quote timestamps more than two minutes in the future.
- Rejected manual fill evidence timestamped after the fill was recorded.
- Persisted per-symbol quote evidence when creating a live planned order instead of using SPY's timestamp.

## Added

- Expandable per-symbol data-exclusion table on the dashboard.
- Valuation source/date/timestamp under watchlist, opportunity and position prices.
- Count of unvalued open positions.
- 14 new V3.3.4 validation/regression tests; complete suite is 42 tests.
- Expected/actual/difference/evidence/pass-fail validation report and CSV.
- Explicit package regression for the historical `$id:` PowerShell interpolation defect and missing-payload script misuse.
- V3.3.4-specific `v334-roundtrip` backup and temporary-restore labels.

## Preserved

- SQLite schema version `332`; no schema migration.
- V3.3.2 safeguards and cost/fill policies.
- V3.3.3 dedicated error log, visible release metadata, clean test discovery and backup/restore verification.
- Existing data, cache, environment, dashboard routes, positions, watchlist, journal and history.

## Deferred

- Architecture rewrite.
- Additional indicators or MQS optimization.
- Broker execution.
- V3.3.5 decision audit trail.
- V3.3.6 forward research milestone.
