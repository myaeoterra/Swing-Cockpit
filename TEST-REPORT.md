# Fresh-package test report — Swing Cockpit V3.3.4.1

Report date: 2026-12-06

## Result

**Fresh package checks passed: 50/50 tests with both pytest and unittest discovery.** This does not claim Docker, PowerShell, Windows, live Leeway or current market-data validation.

## Executed in this build environment

```text
Python 3.12.16
Linux container
NumPy 1.26.4
pandas 2.2.2
requests 2.33.1
pytest 9.2.0
Docker/Compose: unavailable
PowerShell: unavailable
Leeway token/live API: not used
```

Commands and results:

```text
python -m pytest -c pytest.ini tests -q
50 passed in 8.04s

python -m unittest discover -s tests -p "test_v33_*.py" -q
Ran 50 tests in 4.473s — OK
```

Additional passed checks:

- Python compile/AST parse for application, tests and optional tool.
- Release identity `3.3.4.1` and SQLite schema `332`.
- Exactly 100 current-year starter-universe rows.
- No `.env`, SQLite database, pickle cache, log, saved runtime JSON, compiled `.pyc` or known exposed token in the package.
- Docker Compose YAML parses successfully.
- POSIX install/verification scripts pass `bash -n`.

## Test-only portability correction

The original legacy-error seed test used a fixed timestamp of 2026-10-31. After the application's 30-day retention window elapsed, the seed was correctly pruned and the test failed even though production logic had not regressed. The fresh package changed that test fixture to use the current test time. No production application code was changed.

## Dependency-install limitation

A new isolated virtual environment was created, but this build environment's package index returned no distribution for `pandas>=3.0,<4`, so a clean online dependency install could not be completed here. The supplied runtime requirements are the original standalone V3.3 requirements. The Docker build must therefore be verified on the target host.

## Explicitly unverified

- Docker image build and `docker compose config` on the target host.
- PowerShell parsing/runtime and Docker Desktop behavior on Windows.
- GET `/healthz` from the running container.
- First-run API authentication, credits, payloads, latency, cache creation and market values.
- Browser behavior and any external tunnel.
- The known after-hours SPY failure documented in `KNOWN-ISSUES.md` is not fixed.

The original V3.3.4.1 overlay test report is preserved at `docs/ORIGINAL-OVERLAY-TEST-REPORT-V3.3.4.1.md`.
