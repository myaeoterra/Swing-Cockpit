# Validation report — Swing Cockpit V3.3.4.1

## Local gate

PASS for the executed deterministic set: Python compilation, **50/50** clean V3.3 tests, exact pytest collection, HTML parsing, isolated SQLite calculations/fills/backup-restore, package-boundary scans and bug-specific regressions.

## Requirement trace

| Requirement | Implementation | Executed evidence |
|---|---|---|
| Shared regime | `shared_logic.market_regime` called by both pages | Same synthetic snapshot → identical RISK-OFF 1/5 and checks |
| Valuation labels/count | `normalize_snapshot_valuation` | Legacy completed close → labelled/date/count 0; missing → DATA REVIEW/count 1 |
| Shared sizing/settings | `shared_logic.trade_plan` + daily CLI forwarding | Same row/settings → identical plan, 7 shares, cap/risk respected |
| Earnings missing values | `shared_logic.earnings_surprise` | Supplied ABNB/ABT plus synthetic missing case |
| Error consistency | `apimeter.reconcile_attempt_errors` | 81 attempts partitioned into logged and legacy/unattributed |
| Minor labels | `session_count`, contextualized quote age | Singular/plural and closed-age regressions |
| Packaging safeguards | deploy/rollback/checksums | Static checks; host execution still required |

## Interpretation of the suspicious -100% values

The code defect was possible only when a missing value was coerced to zero. V3.3.4.1 no longer does that: missing/null/blank/non-numeric actual or estimate returns `n/a`.

However, an explicit numeric zero remains valid evidence. The supplied ABNB sample has a 2025-11-06 actual of `0` and estimate `2.31`, mathematically producing `(0 - 2.31) / 2.31 = -100%`. The page keeps that value and adds `actual 0; estimate 2.31; explicit cache values`. The package does not claim the five named symbols were independently validated because their cache files were not supplied.

## Unverified release gates

Windows PowerShell, Docker/Compose, production hashes/data, live Leeway behavior, real market prices and browser behavior must be accepted on the host. See `DEPLOYMENT-AND-ROLLBACK.md`.
