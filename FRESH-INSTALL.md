# Fresh-install guide

## 1. Prerequisites

- Windows 10/11 with Docker Desktop and the Docker Compose v2 plugin, or a Linux/macOS host with Docker Engine and Compose v2.
- Internet access to build the Python image and reach the configured Leeway API.
- A valid Leeway token.
- Enough API allowance for the initial data load. The code's own estimate is roughly 1,000 units for a first load, but actual use depends on missing data and retries.

Check Docker:

```powershell
docker version
docker compose version
```

## 2. Extract into a new directory

Use a new folder. Do not place the package over an existing `C:\docker\backtest` installation.

Example:

```powershell
New-Item -ItemType Directory C:\docker\Swing-Cockpit-V3.3.4.1-Fresh
# Extract the ZIP there, then:
cd C:\docker\Swing-Cockpit-V3.3.4.1-Fresh
```

The folder containing this guide must also contain `Dockerfile`, `docker-compose.yml`, `app`, `tests`, `data` and `cache`.

## 3. Create configuration

```powershell
.\scripts\fresh-install.ps1 -InitializeOnly
notepad .env
```

Required edits:

```dotenv
DASH_PASS=use-a-unique-password-at-least-12-characters
LEEWAY_TOKEN=your-own-token
```

Optional values include account size, per-trade risk percentage, position cap, stop mode, paper slippage, paper commissions and webhook settings. Do not copy a production `.env` into screenshots, chats or tickets.

## 4. Build, test and start

```powershell
.\scripts\fresh-install.ps1
```

The script:

1. Refuses a missing token or placeholder dashboard password.
2. Validates Compose configuration.
3. Builds image `backtest-cockpit:3.3.4.1`.
4. Runs the V3.3 suite and requires 50 passing tests.
5. Starts only the `cockpit` service.
6. waits for a GET `/healthz` response carrying the V3.3.4.1 header.

If a step fails, stop and correct that failure. Do not delete `data` or weaken the checks.

## 5. First startup behavior

The image runs from `/data`. Host folders map as follows:

| Host | Container | Purpose |
|---|---|---|
| `./data` | `/data` | `universe.csv`, SQLite, runtime JSON/CSV, reports, backups |
| `./cache` | `/data/cache` | downloaded prices, earnings and sector metadata |

The package starts with no SQLite database or cache. The application creates schema 332 and downloads the data required by `data/universe.csv`, indexes and sector ETFs. This first poll can take several minutes.

View startup logs:

```powershell
docker compose logs -f cockpit
```

Stop following logs with `Ctrl+C`; this does not stop the container.

## 6. Verification

```powershell
.\scripts\verify.ps1
```

Manual equivalents:

```powershell
docker compose ps
curl.exe -i http://127.0.0.1:8050/healthz
docker compose run --rm --no-deps tools python -m pytest -c /app/pytest.ini /app/tests -q
docker compose run --rm --no-deps tools python /app/cockpit_ops.py verify --db /data/cockpit.db
```

Use GET (`curl.exe -i`), not `curl.exe -I`; the standalone server does not implement HEAD and can return 501 to `-I`.

## 7. Daily operation

```powershell
# Start
docker compose up -d cockpit

# Stop
docker compose down

# Logs
docker compose logs --tail 200 cockpit

# Restart
docker compose restart cockpit
```

Dashboard routes include `/live`, `/journal`, `/signals`, `/daily`, `/reports`, `/errors` and `/healthz`.

## 8. Backup

Stop the cockpit before a restore. A normal backup can be created while the app is quiescent:

```powershell
docker compose stop cockpit
docker compose run --rm --no-deps tools python /app/cockpit_ops.py backup --db /data/cockpit.db --out /data/backups
docker compose start cockpit
```

Keep backups outside the install folder as well. Never publish them: they contain user records.

## 9. Clean reset

A clean reset permanently removes local runtime history. Stop first, then archive or delete only your own `data` and `cache` contents. Keep `data/universe.csv`, then rerun the installer. Do not use this to hide a failing migration or test.

## 10. Known limitations

Read `KNOWN-ISSUES.md`. In particular, V3.3.4.1 can abort later after-hours polls when the SPY quote becomes stale even if a completed SPY daily bar is already cached. This package documents the defect; it does not silently change release logic.
