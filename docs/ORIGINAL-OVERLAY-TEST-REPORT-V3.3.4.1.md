# Test report — Swing Cockpit V3.3.4.1

Report date: 2026-10-31

## Result

**Executed local checks passed: 50/50.** This is not a claim of Windows deployment, Docker validation, live API behavior or independent market-price validation.

## Executed

```text
Python 3.12.15
Linux 6.1.158.2-microsoft-standard x86_64
Docker CLI: not installed
PowerShell/pwsh: not installed
Windows host C:\docker\backtest: not accessible
Leeway token/live API: not used
Independent market feed: not used
```

Commands:

```bash
python -m py_compile payload/app/*.py payload/tests/*.py
python -m unittest discover -s payload/tests -p "test_v33_*.py" -v
python -m pytest --collect-only -q
```

Results:

```text
Ran 50 tests in 4.831s
OK
50 tests collected in 2.54s
```

Additional executed static checks:

- no `$id:` PowerShell interpolation pattern;
- no V3.4 collision test/application files in the payload;
- deploy gate expects exactly 50 `test_v33_*.py` tests;
- package includes its sibling `payload/` and checksum manifest;
- session `IMAGE_TAG` is ignored around Compose calls so `.env` is authoritative;
- Python HTML parser accepted the synthetic `/live` and `/daily` outputs in tests;
- isolated SQLite backup/restore logical identity test passed.

## Bug-specific evidence

- Shared synthetic completed snapshot: `/live` and `/daily` both returned `RISK-OFF`, score 1, identical five checks.
- Shared AAPL-like plan: both paths returned 7 shares under $10,000, 1% risk, 25% max position and modeled commissions.
- Supplied earnings samples: ABNB future missing actual → `n/a`; ABNB explicit actual 0 / estimate 2.31 → `-100%`; ABT normal values calculate normally.
- Legacy LLY-like completed-close valuation gained `COMPLETED_DAILY_CLOSE` / `2026-10-30` and unvalued count 0.
- Missing valuation became `DATA REVIEW` with a non-generic reason and unvalued count 1.
- Attempt counter 81 with three attributable logged attempts reconciled as 3 logged / 78 legacy-unattributed; with no log, all 81 are labelled unattributed.
- Singular `1 session` and `expected_closed_session_age` regressions passed.

## Explicitly unverified

- PowerShell parsing/runtime on the user's Windows version.
- `docker compose config`, image build, container tests, service recreation and `/healthz` polling.
- Current production file hashes, V3.4-remnant state, `.env`, volumes, locks and row counts.
- Preservation of the real production database/cache during host deployment.
- Live Leeway authentication, payloads, prices, timestamps, retries, rate limits and latency.
- Independent validation of LLY, XOM, SPY, QQQ or any market price.
- Browser pixel/layout behavior, Cloudflare and production concurrency.
- US exchange-holiday correctness.

## Under-one-minute host verification

```powershell
cd C:\docker\backtest
docker compose ps
curl.exe -I http://127.0.0.1:8050/healthz
docker compose run --rm --no-deps tools python -m unittest discover -s /app/tests -p "test_v33_*.py" -q
docker compose run --rm --no-deps tools python /app/cockpit_ops.py verify --db /data/cockpit.db
Get-Content .\data\deployment-v3341.json -Raw
```

Expected: cockpit healthy; header `X-Swing-Cockpit-Version: 3.3.4.1`; 50 tests; SQLite integrity/quick checks `ok`; schema 332; deployment state `deployed`.
