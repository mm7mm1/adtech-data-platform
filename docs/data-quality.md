# Data quality

Quality is enforced at four points. At each one a failed check stops the write it guards and
leaves the previous data in place; nothing is "loaded with a warning".

## 1. At ingestion, per account

| Check | Where | On failure |
|---|---|---|
| Required fields present; unknown fields in strict objects | `collectors/contract.py` `Contract`, one per API | Account skipped as `contract`; an added optional field is loaded and logged as drift |
| Required report columns present (DV360, CM360) | `check_header` | Account skipped as `contract`; extra columns logged as drift |
| Pagination ends | `PageGuard`: a repeated cursor or more than 1,000 pages | Account skipped as `contract` |
| The whole report arrived | TikTok: no page repeats an earlier one and the rows match the report's total; CM360: the `Grand Total:` line is present; DV360: the footer is present and no row is short | Account skipped as `contract` |
| No key twice | `AccountCollector` dedupe on the natural key | Exact copies dropped and counted; different copies: account skipped as `contract` |
| Every row inside the window being rewritten | `check_window` | Account skipped as `contract` |
| Not empty over existing rows | `check_window` against `Warehouse.key_dates` | Account held as `suspicious_empty` until an operator accepts it |
| Numbers parse exactly | Parsers produce `Decimal`; media plan rows are validated whole, and a plan number must be written like `24000.00` or `24,000.00` (a space may group thousands): `24 000,00` or `24.000` could mean another amount | Account skipped; the media plan fails whole with every bad row listed |

## 2. At transformation, per model

| Check | Where | On failure |
|---|---|---|
| Unique key | `Model.unique_key`, checked on the staged table and, before a `MERGE`, on the slice of the published table it goes into | Model fails; the previous table stays |
| Model-specific checks | `Model.checks`: queries that must return no rows (USD conversion, registry membership, no negative delivery, a rate every day from a currency's first one on, a known pacing status) | Model fails; the previous table stays |
| Not empty | Every model except `gold_unmapped_spend` | Model fails; the previous table stays |
| Same columns as the published table | Incremental `MERGE` | Model fails; a full refresh is needed for a schema change |
| Every dollar accounted for | `gold_unmapped_spend`; a test checks planned + unmapped = total, exactly | Test failure in CI |

The list of models with their keys and checks is in [architecture.md](architecture.md#silver-and-gold-models).

## 3. After the fact, by the watchdog

`adtech health` (12:00 in the reference schedule) reads the warehouse and the run log:

| Alert | Severity | Rule |
|---|---|---|
| `freshness` | ERROR | A bronze table's newest data date is more than 1 day behind (FX: 3, because there is no weekend fixing), or that of `silver_media_daily`, `silver_conversions_daily` or `gold_plan_line_daily` more than 2 (they end a day earlier until the day's first build) |
| `stale_accounts` | ERROR | An active account was not rewritten today, after the retry run: its window rows are older than today, or the run log's latest outcome for it today is skipped or held |
| `missed_run` | ERROR | A scheduled run (12 a day: 7 normal, 5 retry) has no run-log row, counted from the first day the log has; a run of today counts 30 minutes (the job timeout) after its slot |
| `missed_build` | ERROR | A model has no build of any outcome today, from 30 minutes after the 08:25 slot on |
| `build_failed` | ERROR | A model's latest build failed |
| `silent_accounts` | WARNING | An active account has rows in the 14 days before its window and none in it: an empty answer that outlived the hold, or a paused account |
| `volume` | WARNING | Yesterday's rows are below half the median of the 14 days before |

Freshness is measured on the data date, not the load time: a table loaded every day with the same
old dates is stale.

## 4. Before a cut-over, by reconciliation

Counts per date, duplicate keys, missing and extra keys, per-key measures with tolerances
`max(abs_tolerance, rel_tolerance * |legacy|)`, and daily drift; see [migration.md](migration.md).

## Summaries

```bash
adtech status --db adtech.duckdb          # today's run log: runs, and accounts not written
adtech status --db adtech.duckdb --all    # every account, including the written ones
adtech report --db adtech.duckdb          # pacing and unmapped spend by reason
adtech freshness --db adtech.duckdb       # tables behind their allowed lag
```

`sql/bigquery/monitoring/freshness_and_volume.sql` is the BigQuery form of the freshness and
volume rules for bronze.

## What is not checked

- Cross-source consistency (for example, platform spend against invoices or CM360 against the ad
  platforms). The data does not exist here.
- Statistical anomalies beyond the volume rule (spend spikes, CPA outliers).
- Referential integrity of the media plan beyond plan-line ids: unmapped spend is reported, not
  blocked, because blocking it would hide spend.
