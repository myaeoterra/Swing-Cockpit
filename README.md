# Swing Cockpit V3.3.4.1 — Complete Fresh Installation

This is a **complete standalone package**, not an upgrade overlay. It merges the V3.3.4.1 application with the earlier standalone V3.3 files required to build and run it: Python source, SQLite operations, Docker/Compose configuration, dependency files, tests and a starter universe.

Architecture: **standalone Python HTTP server + SQLite + Docker Compose**. It does not contain the abandoned V3.4 FastAPI/PostgreSQL application.

## Start here (Windows)

1. Extract the ZIP into a **new empty folder**, for example `C:\docker\Swing-Cockpit-V3.3.4.1-Fresh`. Do not merge it into an old installation.
2. Open PowerShell in the extracted folder.
3. Initialize configuration:

```powershell
.\scripts\fresh-install.ps1 -InitializeOnly
```

4. Edit `.env` and set:
   - `DASH_PASS` to a unique password of at least 12 characters.
   - `LEEWAY_TOKEN` to your own Leeway token.
5. Build, test and start:

```powershell
.\scripts\fresh-install.ps1
```

6. Open `http://127.0.0.1:8050/live` and sign in with the configured dashboard credentials.

The first online start creates a **new** SQLite database and fills a **new** cache. It can take several minutes and use substantial API credits because the starter universe has 100 symbols plus indexes and sector ETFs.

## Verify

```powershell
.\scripts\verify.ps1
```

Expected gates:

- HTTP 200 from `/healthz` using GET.
- `X-Swing-Cockpit-Version: 3.3.4.1`.
- **50 tests pass**.
- SQLite `integrity_check` and `quick_check` are `ok`.
- SQLite schema version is **332**.

## Important boundaries

- The package contains no `.env`, API token, webhook, production database, historical cache, generated dashboard, snapshot or error log.
- It includes only a starter public universe input. Change it only after the clean install is healthy.
- Leeway live quotes are delayed; provisional tags are not completed-close confirmations.
- Read `KNOWN-ISSUES.md` before relying on after-hours refreshes or sharing error exports.

Full instructions: `FRESH-INSTALL.md`.
