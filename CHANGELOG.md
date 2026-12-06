# Swing Cockpit V3.3.4.1 Fresh Package

This distribution changes packaging only. The application release remains **V3.3.4.1** with SQLite schema **332**.

## Added for a fresh installation

- Complete merged Python source instead of an upgrade overlay.
- Standalone V3.3 Dockerfile, Compose file, runtime and test dependencies.
- Credential-free `.env.example` and a current-year `data/universe.csv` starter input.
- Empty runtime directories for cache, reports and backups.
- Windows and POSIX fresh-install and verification scripts.
- Fresh-install guide, source lineage, package manifest and known-issues document.
- A test-only portability correction: the legacy-error seed test now uses the current test time instead of a fixed 2026-10-31 timestamp that falls outside the 30-day retention window.

## Deliberately excluded

- `.env` and every credential or webhook.
- Production `cockpit.db`, journal, positions, orders, watchlist and other user records.
- Historical cache, generated dashboards, saved snapshots, logs and error exports.
- V3.4 FastAPI, SQLAlchemy, Alembic and PostgreSQL code.

## Application behavior

No application logic was silently changed. The later SPY after-hours refresh failure and exception-string secret-redaction gap remain documented in `KNOWN-ISSUES.md`; fixing either requires a new application patch and regression tests.
