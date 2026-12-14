# Failure scenarios

`adtech scenarios` runs ten scenarios against the synthetic world and checks each one's guarantee;
`tests/test_failure_scenarios.py` runs the same functions in CI. Every scenario starts from a primed
warehouse (a week of clean runs), injects one fault through `FaultInjector` or a patched step, and
compares the result with the warehouse a clean run produces. All of it is local: DuckDB and fake
APIs, no credentials. Code: [`adtech/scenarios.py`](../adtech/scenarios.py).

| # | Scenario | Guarantee | How the fault is made | What is checked | Runbook |
|---|---|---|---|---|---|
| 1 | One advertising account fails | A failed account keeps its rows; nothing else waits for it | Every call for one Meta account returns error 190 (auth) | The account's rows are unchanged; every other Meta account was rewritten; no other collector failed; the run log says `auth` in both runs; an auth error is not retried; the watchdog names the stale account | [API authentication failure](operations.md#api-authentication-failure) |
| 2 | Duplicated records | Bronze never holds a record twice; two versions of one record are refused | One Google Ads account returns exact copies of rows; another returns a second copy of a row with different impressions | No key twice in bronze; exact copies dropped and counted (`duplicates_dropped = 3`); conflicting copies fail that account as `contract`, and it keeps its rows | [Schema change](operations.md#schema-change-or-contract-violation) |
| 3 | Response schema changes | A renamed field fails loudly instead of loading zeros; an added field is reported | TikTok renames `metrics.spend` to `cost`; Meta adds a `quality_ranking` field | The rename fails the account as `contract` and names the field; spend was not overwritten with zeros; the added field loads and is recorded as drift | [Schema change](operations.md#schema-change-or-contract-violation) |
| 4 | An ingestion retry fails | Retries back off with jitter inside a time budget; the account keeps its rows and is reported stale | One Google Ads account returns 503 on every call; then a 429 with `Retry-After: 900` | Three attempts in both runs, class `transient`; waits grow and stay within the jitter bounds; the account keeps its rows; the watchdog reports it stale; a `Retry-After` beyond the budget fails at once | [Rate limits](operations.md#rate-limits-and-transient-errors) |
| 5 | A historical correction arrives late | A backfill applies it without duplicates, and incremental silver follows | Meta restates one account's spend by +10% on a day 8 days back; the backfill covers days 10 to 4 back | The daily run does not reach it; the backfill applies it with the same row count; nothing outside the account and dates changed; the incremental build reaches back to the backfilled window; silver equals a full rebuild | [Backfill recovery](operations.md#backfill-recovery) |
| 6 | A source returns an empty result | An empty success over existing rows is held; only an operator can clear them | One Meta account returns no rows | Held as `suspicious_empty` with its rows unchanged; a rerun with `--accept-empty` clears the window and records it; rows before the window survive; every account empty fails the run and leaves the table | [Unexpected empty responses](operations.md#unexpected-empty-responses) |
| 7 | A transformation fails validation | The previous table stays published; downstream builds on it; the watchdog alerts | The EUR FX rates are deleted, so spend cannot convert to USD | `silver_media_daily` fails its check; the published table is unchanged; gold still builds on the previous silver; the watchdog raises `build_failed` | [Invalid transformation](operations.md#invalid-warehouse-transformation) |
| 8 | A reconciliation mismatch during migration | Every injected defect is found and blocks the cut-over; a clean pair set is ready | The legacy warehouse gets the defects listed in [migration.md](migration.md#the-seeded-defects-and-what-the-demo-finds) | Not ready; the lost key, the double load and the stale value are found; float noise passes and is counted; a non-critical difference only warns; without defects the cut-over is ready | [migration.md](migration.md) |
| 9 | A rerun after partial completion | Every write is atomic and idempotent: rerunning ends where one clean run ends | The Meta table's insert crashes after its delete, inside the transaction | The interrupted write rolled back; after the rerun every bronze table equals a clean run's | [Failed deployment](operations.md#failed-deployment) |
| 10 | A scheduled execution is missed | Two independent signals fire; the next run reaches back over the gap and restores an uninterrupted history | A whole day of runs is skipped | The watchdog reports every missed run; freshness fires independently of the run log; the next run fills every date; it starts one day earlier than its window; every delivery table then equals an uninterrupted history without a backfill; CM360 differs at most on the one date it read a day later | [Freshness incident](operations.md#data-freshness-incident) |

## What scenario 10 shows about rolling windows

Each run rewrites the last 3 days; a day's final restatement arrives on its third day. When the
run of day D is missed, the date D-3 would never get that last rewrite: by D+1 it has left the
window, and it would keep its 97% number. So a scheduled run reads, per account, the last run day
that wrote it (`ops_run_log`, normal and retry runs only) and starts its window early enough to
cover every date whose last rewrite fell on a missed day. The scenario checks that the run after
the gap starts one day early and that the delivery tables then equal an uninterrupted history.

The reach-back is capped at 14 days beyond the window (`max_catch_up_days`). A longer gap is an
incident: the run covers the 14 days, logs `catch_up_exceeded` at ERROR with the exact
`adtech backfill` command for the rest, and the log-based alert fires. The same rule heals an
account that failed for a whole day while the others were written.

## Running one scenario

```python
from adtech.scenarios import SCENARIOS

result = SCENARIOS[4]()  # scenario 5
print(result.passed, [(c, ok) for c, ok in result.checks])
```
