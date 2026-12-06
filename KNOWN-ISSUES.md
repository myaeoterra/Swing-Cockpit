# Known issues in application release V3.3.4.1

## 1. SPY later-after-hours refresh can abort the entire poll — not fixed

**Status:** applicable to the supplied V3.3.4.1 source.

Observed sequence:

1. During the session, delayed SPY quotes build a valid provisional frame.
2. A completed SPY daily bar can later be downloaded into `cache/store/px/SPY.US.pkl`.
3. The same-day SPY quote eventually exceeds the configured stale threshold.
4. V3.3.4.1 still classifies the run as live when the SPY quote date equals the current date.
5. Quote freshness marks SPY invalid, `frame("SPY.US")` returns `None`, and `_poll()` raises `RuntimeError("SPY frame unavailable")`.
6. The whole poll aborts and retains the previous snapshot instead of falling back to the valid completed SPY daily bar.
7. `cockpit_state.json` can remain `session_end_provisional=true` with an older `daily_confirmed_date` even though the newer completed bar exists in cache.

This is the later issue found after V3.3.4.1 was built. V3.3.4.1 fixed regime consistency, labels, sizing, missing earnings-surprise display and error-counter attribution; it did **not** implement completed-bar promotion or SPY after-hours fallback.

**Operational workaround:** after the completed daily bar has arrived, avoid treating repeated after-hours refresh failures as evidence that no new daily data was downloaded. Check the SPY cache date and `data/cockpit_state.json`. Restarting may not correct the state transition. The proper fix belongs in a new patch with tests for stale-after-close quotes, completed-bar promotion, missing live SPY and missing daily SPY.

## 2. Exception text can expose a token in persisted error output

The logger removes secret query parameters from its normal request description, but V3.3.4.1 stores exception text with `str(error)`. A `requests` HTTP error can include the full URL, including `apitoken`.

**Required practice:** never publish raw `api_error_log.json`, `/errors.csv` or copied exception output without checking it. Rotate any token that appeared in a shared log. A future patch should redact secret keys from exception strings before saving JSON, CSV or SQLite/error-page data.

## 3. Exchange holidays are not validated

Expected-session logic uses business weekdays and does not maintain a US exchange holiday calendar. Around holidays, freshness and refresh timing can be misleading.

## 4. Live-market and production behavior remain host acceptance work

The included tests cover application logic and SQLite operations without proving live API correctness, current market prices, Docker Desktop behavior or trading profitability. Review priorities and tags are descriptive, not recommendations.
