# Changelog — Swing Cockpit V3.3.3

Release date: 2026-10-31

## Added

- Explicit `severity` on every retained error-log event: `ERROR`, `WARNING`, or `INFO`.
- Error-log table columns for timestamp, severity, outcome, request, symbol(s), and affected functionality.
- Severity filters on `/errors` and `/api/errors`; severity in CSV export and 24-hour summaries.
- In-memory normalization of prior error-log records that predate the severity field without changing their recorded outcome.
- `app/release.py` as the single release identifier source.
- Visible `V3.3.3` navigation label, release metadata in status/version APIs, and `X-Swing-Cockpit-Version` response header.
- `cockpit_ops.py roundtrip` for non-destructive backup/restore verification against an isolated restored copy.
- Logical SQLite SHA-256 verification in addition to physical SHA-256, integrity check, quick check, schema version, and table counts.
- V3.3-only unittest/pytest discovery and tests covering release identity, error severity, backup/restore, wrong-hash refusal, and the V3.4 boundary.
- Deployment and rollback scripts with explicit stop conditions and deployment state recording.

## Preserved

- Existing dashboard routes and rendering.
- V3.3.2 safeguards and freshness reporting.
- Journal, paper positions/orders, watchlist, alerts, MQS history, signal history, reports, and cache behavior.
- SQLite schema version `332`; V3.3.3 performs no production database migration.
- Standalone Python HTTP server, SQLite storage, and existing Docker Compose service model.

## Explicitly not included

- FastAPI, SQLAlchemy, Alembic, Postgres, V3.4 workers, V3.4 templates/static assets, or V3.4 tests.
- Any claim that deployment to `C:\docker\backtest` has already occurred.
