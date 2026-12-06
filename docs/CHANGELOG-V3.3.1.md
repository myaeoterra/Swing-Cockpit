# Swing Cockpit V3.3.1 Reliability Patch

## Preserved

- Standalone Python `ThreadingHTTPServer` on port 8050.
- SQLite/local JSON state.
- Existing `/live`, `/daily`, `/journal`, `/signals`, `/stock/TICKER`, reports, watchlists, alerts, paper history and daily dashboard.
- Existing MQS weights and final-score arithmetic.
- Existing priority rule that treats R:R as informational only.
- Host-mounted historical cache and runtime data.

## Added

### MQS auditability

- Names the core and earnings-adjustment score versions.
- Stores normalized core MQS, separate earnings adjustment, final MQS, version and component point contributions.
- Explains the existing formula: the nominal weights total 0.95, so V3.3 divides the weighted percentile sum by 0.95.
- Does not change the weights or final-score result.

### Freshness and failure retention

- Visible snapshot build time, daily-bar date, quote timestamp/age, expected delay, stale threshold, quote coverage, universe/daily/MQS coverage and analysis coverage.
- Atomic snapshot/runtime JSON writes.
- Active refresh errors and recent failures through `/api/status` and `/api/meta`.
- A failed live refresh does not overwrite the last successful snapshot with empty/closed-looking data.

### Paper ledger realism

- New `paper_orders` table separates `PLANNED` orders from filled `paper_trades`.
- Explicit fill event required before a position exists.
- `MARKET_NEXT_OPEN`, `BUY_STOP` and `LIMIT` completed-bar models.
- Gap-aware buy-stop and protective-stop fills.
- Delayed quote below a stop is a `STOP INDICATION`, not a fill.
- Configurable slippage and commissions.
- Planned R, net executed R and modeled costs shown separately.
- Cash, open/planned committed capital, open/planned stop risk and estimated equity exposed.
- Legacy/manual positions are preserved and are not retroactively auto-closed; completed-bar stop automation applies to positions originating from V3.3.1 planned orders.

### Operations

- Additive schema version 331.
- Automatic integrity-checked pre-migration backup.
- Backup/verify/restore CLI with SHA-256 confirmation and pre-restore safety backup.
- Versioned Docker image tag and localhost-only port binding.
- PowerShell deployment and rollback scripts.
- Nine regression tests plus documented production verification boundaries.
