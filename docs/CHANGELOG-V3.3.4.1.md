# Changelog — V3.3.4.1

## Added

- `app/shared_logic.py`: side-effect-free shared regime, plan/sizing, session-label and earnings-surprise logic.
- Regression fixtures copied from the supplied `ABNB.US.json` and `ABT.US.json`.
- Eight bug-specific regressions, bringing clean V3.3 discovery from 42 to **50 tests**.
- V3.3.4.1 intact-package deployment and rollback scripts.

## Changed

- `app/swing_cockpit.py`: shared calculations, legacy snapshot valuation normalization, count consistency, closed-session age labels, singular/plural sessions, daily-setting forwarding and truthful error-counter UI.
- `app/swing_dashboard.py`: five-check shared regime, shared trade plans/sizing, shared settings, earnings missing-value handling and session labels.
- `app/apimeter.py`: attempt/log reconciliation metadata.
- `app/release.py`: visible release `3.3.4.1`.
- `app/cockpit_ops.py`: V3.3.4.1 backup/temporary-restore labels only; verification behavior is unchanged.
- Deployment scripts: `.env` is authoritative for `IMAGE_TAG`; a PowerShell session variable is temporarily removed around every Compose command and restored afterward.

## Preserved

- SQLite schema 332 and all existing persistent data locations.
- Standalone Python HTTP server + SQLite + Docker architecture.
- Clean `test_v33_*.py` discovery and V3.4 collision blocks.

## Deferred

V3.3.5 decision audit trail, V3.3.6 forward research, architecture changes, indicators, MQS optimization and broker execution.
