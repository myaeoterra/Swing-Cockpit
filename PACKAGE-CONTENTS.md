# Package contents

| Path | Purpose |
|---|---|
| `app/` | Complete V3.3.4.1 standalone Python application source plus cumulative `stockpage.py` prerequisite |
| `tests/` | 50-test V3.3 suite and fixtures |
| `tools/cmr_screener.py` | Optional universe/research utility; not started automatically |
| `data/universe.csv` | Fresh public starter universe input |
| `cache/` | Empty cache mount; populated after online startup |
| `Dockerfile` | Python 3.13 application/tools image |
| `docker-compose.yml` | `cockpit` and one-off `tools` services |
| `requirements*.txt` | Runtime and test dependencies |
| `.env.example` | Credential-free configuration template |
| `scripts/fresh-install.*` | Build, test, start and health-check workflow |
| `scripts/verify.*` | Repeatable health, test and SQLite verification |
| `docs/` | Release changelogs and original V3.3.4.1 validation material |
| `KNOWN-ISSUES.md` | Unfixed after-hours SPY failure and security limitation |
| `MANIFEST-SHA256.txt` | Per-file package checksums |

Runtime-created files are excluded from the ZIP and ignored by `.gitignore`.
