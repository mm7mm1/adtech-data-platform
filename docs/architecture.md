# Architecture

## What is implemented, simulated, documented or missing

| Component | Implemented here | Simulated | Documented only | Missing |
|---|---|---|---|---|
| Collectors (5 ad platforms, sheet, FX) | Run loop, retries, contracts, dedupe, empty-answer hold, per-account isolation, pagination guards | APIs: `sources/fake_apis.py` serves a deterministic world in the real response shapes, with scripted faults | | Real API clients, OAuth, quota handling against live APIs |
| Bronze write contract | Windowed rewrite in one transaction, scoped by account; backfill in chunks; additive schema evolution; on DuckDB and on BigQuery (`adtech/bigquery.py`: load job into a load table of its own, then one transaction, retried where a rerun cannot write twice) | BigQuery: a recording fake client checks the jobs and SQL; a DuckDB-backed emulator of the client runs them, and the contract tests hold both engines to the same results | BigQuery form in `sql/bigquery/bronze_replace_window.sql` | A run against BigQuery (`tests/integration/test_bigquery_live.py` exists, skipped, not run) |
| Silver and gold | Incremental MERGE, full rebuild, unique keys, checks, atomic swap, on either warehouse | BigQuery SQL is translated from the DuckDB models by sqlglot, checked against the fake client and executed by the emulator | `sql/bigquery/silver_media_daily_merge.sql`, `publish_gold_pacing.sql` | A run against BigQuery |
| Observability | Run log, build log, JSON logs in Cloud Logging's shape, watchdog with seven alert kinds | Alerts go to a log sink or memory | Log-based metric and alert policy in Terraform; monitoring SQL | Alert delivery (chat bot, paging) |
| Migration | Reconciliation engine, cut-over criteria, JSON report | The legacy warehouse is built from the new one with seeded defects | Case study in `migration.md` | The original legacy schemas |
| Infrastructure | The jobs select BigQuery through `ADTECH_WAREHOUSE`; the CLI refuses DuckDB on Cloud Run and checks the datasets before writing | | Terraform for datasets, tables, bucket, IAM, seven Cloud Run collector jobs and the build job, Scheduler, secrets, monitoring; validations that refuse unsupported configurations | Never applied; no image is published |
| CI/CD | Lint, types, tests, scenarios, migration demo, Terraform validate, secret scan, deploy plan | | | Deployment (nothing deploys from this repository) |

## Two execution paths

The same package runs both paths; only the warehouse behind `BaseWarehouse` changes.

```mermaid
flowchart LR
    subgraph local["Local: adtech demo, scenarios, any step with --db"]
        FA1["sources/fake_apis.py<br/>synthetic world"] --> C1["collectors"]
        C1 --> D[("DuckDB file<br/>Warehouse")]
        D --> T1["transform/runner.py<br/>silver, gold, checks"]
        T1 --> D
        D --> W1["watchdog, report"]
    end
    subgraph cloud["Cloud (Terraform reference, not applied)"]
        S["Cloud Scheduler"] --> J["Cloud Run jobs<br/>ADTECH_WAREHOUSE=bigquery"]
        FA2["sources/fake_apis.py<br/>(no real API clients yet)"] --> J
        J --> A["adtech/bigquery.py<br/>BigQueryWarehouse"]
        A -- "load, copy and query jobs<br/>labels step, model; bytes cap" --> B[("BigQuery<br/>config, bronze, silver, gold, ops")]
        B --> T2["build-models job<br/>silver, gold, checks"]
        T2 --> B
        B --> W2["health job<br/>alerts to Cloud Logging"]
    end
```

| | Local DuckDB | BigQuery cloud execution |
|---|---|---|
| Selected by | default; `--db <file>` | `--warehouse bigquery --project <id>` or `ADTECH_WAREHOUSE=bigquery`, `ADTECH_BQ_PROJECT` (set by Terraform) |
| Storage | one file; tables named `<layer>_<table>` | one dataset per layer, optionally prefixed (`ADTECH_BQ_DATASET_PREFIX`) for an isolated copy |
| Commands | all, including `demo`, `scenarios`, `migration-demo` | `collect`, `backfill`, `build`, `health`, `status`, `freshness`, `report`, `seed-registry`, `init-warehouse` |
| Refused | on Cloud Run (`CLOUD_RUN_JOB` / `K_SERVICE` set): the file would vanish with the execution | replays and the migration demo (thousands of jobs; a DuckDB-only legacy schema); a missing dataset or one in another location |
| Evidence | tests, scenarios and demo run it | offline only: fake-client unit tests and emulator contract tests; never run on BigQuery |

## Layers

| Layer | What it holds | How it is written |
|---|---|---|
| `config_*` | Account registry: platform, account id, advertiser, report id, active flag | By analysts, `INSERT`/`UPDATE` |
| `bronze_*` | What each source returned, in an explicit schema: ids as text, dates as `DATE`, money as `DECIMAL`, `_loaded_at` on every row | Collectors: a rolling window is rewritten in one transaction, everything older is kept |
| `silver_*` | All platforms in one shape: spend in USD, advertiser from the registry, plan line from the campaign name | SQL models: an incremental `MERGE` over a lookback, or a full rebuild into a staging table and a swap |
| `gold_*` | What dashboards read: delivery per plan line and day, pacing, unmapped spend | Full rebuild, staged and swapped |
| `ops_*` | `ops_run_log`: one row per collector run and one per account it tried, with the account's status; `ops_build_log`: one row per model build | Appended by the pipeline |

### Bronze tables

| Table | Source | Window | Natural key |
|---|---|---|---|
| `bronze_google_ads_campaign_daily` | Google Ads search, paged | 3 days | date, account, campaign |
| `bronze_meta_campaign_daily` | Meta async insights job, cursor pages | 3 days | date, account, campaign |
| `bronze_tiktok_campaign_daily` | TikTok integrated report, page numbers | 3 days | date, account, campaign |
| `bronze_dv360_io_daily` | DV360 offline report: run, poll, download CSV | 3 days | date, advertiser, insertion order |
| `bronze_cm360_conversions_daily` | CM360 report file: run, poll, download CSV | 7 days | date, advertiser, campaign, activity |
| `bronze_sheets_media_plan` | Spreadsheet values | snapshot | plan line |
| `bronze_fx_rates_daily` | Public FX API, one call per day | 7 days | date, currency |

### Silver and gold models

Run in registry order (`transform/runner.py`, `MODELS`); `validate_registry()` checks that each
model comes after everything it reads and that every incremental model has a unique key.

| Model | Unique key | Build | Checks besides the unique key |
|---|---|---|---|
| `silver_fx_rates` | date, currency | full | a rate on every calendar day from the currency's first one, weekends carried forward |
| `silver_media_plan` | plan line | full | |
| `silver_media_daily` | date, platform, account, campaign | incremental, 7-day lookback | spend converts to USD; every account is in the registry; no negative delivery |
| `silver_conversions_daily` | date, account, campaign | incremental, 7-day lookback | every advertiser is in the registry |
| `gold_plan_line_daily` | plan line, date | full | |
| `gold_pacing` | plan line | full | pacing status is known |
| `gold_unmapped_spend` | | full, may be empty | |

### Incremental builds

An incremental model rebuilds only from `since`: the earlier of `as_of - lookback` and the
earliest `window_start` that any run of its source collectors wrote since the model's last
successful build (read from `ops_run_log` and `ops_build_log`). A backfill of last month therefore
pulls silver back to last month without anyone passing a date. The result is staged, checked and
merged in one transaction; `WHEN NOT MATCHED BY SOURCE` deletes only rows on or after `since`. A run
is stamped when it ends and a build when it starts, so a run that ends during a build counts for the
next one.

With no build log or no target table the model is built in full, and also when its `config_*` inputs
(the account registry) changed since the last build: a registry edit rewrites rows of any age, which
no collector window describes. The build log keeps a fingerprint of those inputs for that.
`adtech build --full-refresh` forces a full build. A test checks that an incremental build equals
a full rebuild.

## A day of runs

| Time | Run | Writes |
|---|---|---|
| 07:00 | every collector, normal mode | each its own window |
| 08:25 | silver and gold | incremental silver, full gold |
| 10:30 | account collectors, retry mode | only the accounts not rewritten at 07:00 |
| 11:25 | silver and gold, again | from the earliest window the retry wrote |
| 12:00 | watchdog | alerts only |
| on demand | backfill | a date range of one collector, in 7-day chunks, each its own transaction |

`pipeline.run_day()` is that day as one function; `pipeline.simulate()` replays it over a range of
days against the synthetic world.

## Failure semantics

| Situation | Class | Behaviour |
|---|---|---|
| 429 or a platform's rate-limit code | `rate_limit` | Retried: waits of about 5 s then 20 s, each scaled by a random factor in [0.5, 1], never shorter than `Retry-After`, at most 3 attempts and 300 s of waiting per call |
| 5xx, timeout, failed async job | `transient` | Retried the same way |
| 401/403 or an auth error code | `auth` | Not retried; the account is skipped |
| 400 or another permanent error | `config` / `unknown` | Not retried; the account is skipped |
| A required field or report column is missing, or an unknown field appears in a strict object | `contract` | The account is skipped; an added optional field is loaded and logged as drift |
| The same key twice with identical values | | One copy is kept; `duplicates_dropped` in the run log |
| The same key twice with different values | `contract` | The account is skipped |
| Pages that repeat, or fewer rows than the report's total; a CSV report cut before its totals line or footer | `contract` | The account is skipped: a partial answer would delete the missing campaigns in the window rewrite |
| A row outside the window being rewritten | `contract` | Refused: it would survive the next delete and double up |
| An empty answer for dates the table holds rows for | `suspicious_empty` | Held: the rows stay until a run with `--accept-empty <account>` confirms the emptiness |
| Some accounts fail | | The rest are written. Each skipped account keeps its rows; one ERROR line lists them; each gets a run-log row with its class |
| Every account fails, no accounts are configured, or a normal run finds no rows | | `CollectorFailed` (a `RuntimeError`); the table is untouched; the run log says `failed` |
| The media plan has a bad row | | `PlanError` listing every bad row by sheet row number; the plan is untouched |
| A write fails midway, or the process dies | | The transaction rolls back; a rerun ends where one clean run ends |
| A model fails, comes out empty, duplicates a key or breaks a check | | The previous table stays published; independent models still build; `ops_build_log` says `failed` |
| A source has no load today | | Models build on what is there; the watchdog reports the lag |

## DuckDB and BigQuery

The pipeline writes against `BaseWarehouse` (`adtech/warehouse.py`). `Warehouse` is DuckDB: tests,
demos, scenarios and the migration demo. `BigQueryWarehouse` (`adtech/bigquery.py`) is selected
with `--warehouse bigquery --project <id>` or `ADTECH_WAREHOUSE=bigquery` and `ADTECH_BQ_PROJECT`,
which the Terraform jobs set; it serves `collect`, `backfill`, `build`, `health`, `status`,
`freshness`, `report` and `seed-registry`. SQL is written once, in DuckDB's dialect with `?`
placeholders and local names (`bronze_meta_campaign_daily`); the adapter translates it with sqlglot
into GoogleSQL with named parameters and one dataset per layer (`` `project`.bronze.meta_campaign_daily ``).
What cannot be written portably is a method with one implementation per engine: `max_date`
(freshness), `fingerprint` (the config inputs of an incremental model), `create_table_as`
(partitioning), `swap`, `transaction`. The client library's errors become `PlatformError("bigquery")`
with a failure class, so the run log and the alerts classify a warehouse failure like a platform's.

| | Here (DuckDB) | BigQuery |
|---|---|---|
| Window rewrite | `DELETE` + `INSERT` in one transaction | A load job into `ops.load_<table>_<token>` (this write's own, expiring after a day), then an `ASSERT` on its row count and `DELETE` + `INSERT ... SELECT` in one multi-statement transaction; the `DELETE` filters `date` with parameters so it prunes partitions |
| Concurrent writers | One writing process per file | Two mutating transactions on one table: one aborts and is rolled back. One Cloud Run task per collector avoids it; when it happens anyway the adapter reruns the aborted script, and fails the run loudly if the retries run out |
| Retries | none inside the warehouse | Idempotent jobs on any transient error; appends, `transaction()` and DML only when BigQuery refused them (rate limit, concurrent-update abort); a timed-out job is cancelled first. The client library's own job retry is off (`job_retry=None`), so this is the only policy |
| Schema evolution | A writer's new column: `ALTER TABLE ... ADD COLUMN`; a dropped or retyped one: refused | A writer's new column: a `NULLABLE` field appended through the tables API; a dropped or retyped one: refused. Both point at docs/operations.md, "Changing a bronze schema" |
| Datasets | the file | Created by Terraform (or `adtech init-warehouse` in a dev project); each command checks the ones it uses exist in `ADTECH_BQ_LOCATION` before writing |
| Incremental MERGE | `MERGE ... WHEN NOT MATCHED BY SOURCE AND t.date >= since THEN DELETE` | Same syntax; without the constant date filter the `BY SOURCE` branch scans the whole target |
| Publication | `CREATE OR REPLACE` inside a transaction | DDL is not allowed in a transaction on permanent tables; the build's own staging table is built by `CREATE OR REPLACE TABLE ... AS` with a one-day expiry, the expiry is cleared after the checks, then it is published with a `WRITE_TRUNCATE` copy job, which is atomic |
| Log tables | `INSERT` in a transaction | One `WRITE_APPEND` load job, with the table's own fields and modes |
| Money | `DECIMAL(18,6)` | `NUMERIC` (precision 38, scale 9) |
| Checks | Queries that must return zero rows | The same queries on the staging table, before anything is published (`sql/bigquery/` shows the `ASSERT` form) |
| Cost guard | none | Bronze tables require a partition filter, so every bronze read in the models filters `date`; `maximum_bytes_billed` on every query job (`--max-bytes-billed`, 10 GiB by default); labels `step` and `model` for `monitoring/cost_by_step.sql` |

[`sql/bigquery/README.md`](../sql/bigquery/README.md) has the statements and the rules the tests
check on them.

## The synthetic world

`sources/synthetic.py` derives everything from a stable hash of `(seed, entity, date)`, so the same
world can be observed on any day and gives the same answer every time. It reproduces the traits the
pipeline exists for:

- Delivery for a day is reported at 82% the next morning, 97% the day after and in full from day 3.
  Conversions take a week to mature.
- Campaigns link to plan lines only through their names, e.g. `NWR_2026Q4_Reach_PL0005`. Some test
  campaigns have no plan id, some names carry a plan id that does not exist, and about a quarter of
  flighted campaigns run a few days past their end date.
- Each advertiser's accounts report in its own currency (USD, EUR, PLN). The FX fixing skips
  weekends.

`sources/fake_apis.py` serves that world in the response shapes of the real APIs and scripts faults:
`FaultInjector({("meta", account): [error, error, error]})` fails the next three calls for that
account, and its mutations duplicate, rename, add, empty or restate records in a response.

## Production scale, for context

The original system had 40k+ lines of Python and SQL and 80+ test modules, built over several
months (600+ commits, 100+ merged pull requests). These rounded figures describe that codebase, not
this one.
