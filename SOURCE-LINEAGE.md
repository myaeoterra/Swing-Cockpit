# Source lineage

This fresh distribution was reconstructed from the supplied standalone V3.3 release materials rather than from the abandoned V3.4 rewrite.

## Application source

- From the V3.3.4.1 payload: `apimeter.py`, `cockpit_ops.py`, `journal.py`, `release.py`, `reliability.py`, `shared_logic.py`, `swing_cockpit.py`, `swing_dashboard.py`, the four V3.3 test modules and two test fixtures.
- From the cumulative V3.3.2 safeguards prerequisite: `stockpage.py`, which V3.3.4.1 imports but did not include in its overlay.
- Optional research/universe utility: `tools/cmr_screener.py` from the supplied standalone materials. It is not started by Docker Compose.

## Runtime prerequisites

- Dockerfile, Compose architecture and `.env` fields derive from the standalone V3.3.1 package and were updated only to use release/image tag 3.3.4.1 and include tests/tools.
- `requirements.txt` is the supplied standalone V3.3 dependency file: pandas 3.x, NumPy, requests and tzdata.
- `requirements-dev.txt` adds pytest for the packaged verification workflow.
- `data/universe.csv` is the latest-year (2026) 100-symbol slice of the supplied public universe input. Earlier universe years were omitted from this fresh runtime package.

## Exclusions

No `.env`, credentials, webhook, production SQLite database, historical cache, positions CSV, runtime JSON, generated reports, HTML snapshots, logs, prior deployment backups, `__pycache__` or V3.4 application code is included.

## Release identity

`app/release.py` remains the source of truth:

- Version: `3.3.4.1`
- Architecture: `standalone-python-sqlite-docker-v3.3`
- SQLite schema: `332`

The added installer and documentation do not claim to be an application patch. Known V3.3.4.1 defects are documented rather than silently changed. One test fixture was made time-relative so the 30-day-retention test remains valid after 2026-11-30; production application code was not changed.
