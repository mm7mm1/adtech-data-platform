# Known limitations

What this repository does not do, or does not prove. Most of these are deliberate: the repository
is a public, synthetic reconstruction and must not touch real APIs or create billable resources.

## Not implemented

- **No real API clients.** Collectors talk to `sources/fake_apis.py`, which reproduces response
  shapes, paging, async report jobs, error codes and faults, but not OAuth, quotas, API versions or
  the platforms' real latency.
- **Raw responses are not archived.** Terraform defines the raw bucket and passes `RAW_BUCKET` to
  the jobs; the collectors do not write to it.
- **Alerts are not delivered.** `AlertSink` has a log sink and an in-memory sink; delivery to chat or
  paging is the two alert policies in Terraform, which have not been applied.
- **The Terraform stack is not ready to apply.** The jobs write to BigQuery
  (`ADTECH_WAREHOUSE=bigquery`, enforced by a module validation and by the CLI, which refuses DuckDB
  on Cloud Run), so data outlives an execution, and all seven collectors are deployed. But they would
  load synthetic data from the fake APIs (September to December 2026, nothing after), and the account registry has to be seeded once by someone
  allowed to write the `config` dataset (`adtech seed-registry`), which the collectors may only read.
- **Migration reconciliation runs on DuckDB only.** It attaches the derived legacy schema next to
  the new one inside DuckDB; `migration-demo` refuses `--warehouse bigquery` (exit 2).
- **No orchestration beyond the schedule.** The build runs at fixed times after the collectors;
  it does not wait for them. A late collector is picked up by the 11:25 build or the next day's,
  because a run is stamped when it ends and a build when it starts.

## Simulated, with known gaps

- **The legacy warehouse is derived from the new one.** It tests the reconciliation engine against
  known defects; it does not reproduce a real legacy schema or its quirks.
- **Concurrency is designed for, and emulated, not observed.** One Cloud Run task per collector
  keeps one writer per table. When a second writer does collide on BigQuery (a backfill started by
  hand, say), each write stages its rows in a load table of its own, and the transaction that loses
  is rolled back by BigQuery and retried by the adapter; when the retries run out the run fails and
  the table keeps what the other writer committed. The contract tests reproduce this with the
  emulator, which aborts a script midway and lets a rival commit first; BigQuery's own conflict
  detection is not exercised. DuckDB allows one writing process per file.
- **The BigQuery emulator is an approximation.** `tests/bigquery_emulator.py` executes the adapter's
  jobs on DuckDB after translating the SQL back with sqlglot. Its partition-filter check looks for
  the partition column in the reading statement's own `WHERE`, not whether BigQuery could prune
  with it; it answers `INFORMATION_SCHEMA.PARTITIONS` only for the adapter's freshness query; it
  does not bill, enforce quotas, or model BigQuery's numeric rounding beyond `NUMERIC` as
  `DECIMAL(38, 9)`.
- **Time is simulated.** Retries use an injected clock and sleep; the time budget and jitter are
  tested as arithmetic, not against wall-clock behaviour of real APIs.
- **The BigQuery SQL is translated, not hand-written.** The models, checks and monitoring queries
  are written once in DuckDB's dialect; `adtech/bigquery.py` translates them with sqlglot (pinned)
  and fails on a construct sqlglot reports it cannot translate. A translation sqlglot gets wrong
  without saying so would surface only on BigQuery; the tests pin the known cases (dates series,
  `FILTER`, `NUMERIC` casts, placeholders) but not BigQuery's answers.

## Behaviour to be aware of

- **Catch-up after missed runs is capped at 14 days.** Beyond that a backfill is needed
  (`catch_up_exceeded` names it). A date read one day later than scheduled can be more mature than
  an uninterrupted history would have it (CM360 in scenario 10); it is never less mature. The window
  is shared by a collector's accounts, so one account failing for weeks widens it for all of them.
- **Incremental builds trust the run log.** The rebuild window comes from `ops_run_log`; a lost
  run-log row narrows it. A change to a model's SQL or columns needs `--full-refresh`.
- **The run log is best-effort for scheduled runs.** A failure to write it is logged and does not
  fail the run, so the data is never held hostage to the log; the watchdog then may report a missed
  run that happened, and the next run reaches back as if it had been missed. Backfills fail instead,
  because incremental silver finds their window only through the log.
- **Unmapped error codes are `unknown`** and not retried until someone maps them. The BigQuery
  client's exceptions (google-api-core, google-auth, requests) are translated into `PlatformError` at
  the warehouse boundary; the platform API clients do not exist yet, so nothing maps theirs. The
  adapter retries a failed job only where a rerun cannot write twice: idempotent jobs (reads,
  `CREATE OR REPLACE`, `WRITE_TRUNCATE` loads and copies, the window script) on any transient error;
  appends, `transaction()` scripts and DML on a rate limit or a concurrent-update abort only. Past
  that the collector run fails as a whole, the table untouched, and the retry run rewrites the
  window.
- **Only additive bronze schema changes apply themselves.** A writer's new column is added to the
  table as nullable, on DuckDB (`ALTER TABLE ... ADD COLUMN`) and on BigQuery (a `NULLABLE` field
  appended through the tables API), and logged as `schema_evolved`; older rows read `NULL`. A
  dropped or retyped column is refused before anything is written, naming the migration in
  docs/operations.md, "Changing a bronze schema". Types are compared, not modes: the Terraform tables
  declare some columns `REQUIRED`, those the adapter creates none. An append is loaded with the
  table's own modes, because BigQuery refuses a load that relaxes one. FX and media-plan money was
  `DOUBLE` up to v1.0.0 and is `DECIMAL` since, so a warehouse built with that version needs the
  migration.
- **On BigQuery a few reads scan a whole column.** `last_loaded` reads `_loaded_at` across every
  partition of a bronze table or a log (8 bytes a row, capped by `maximum_bytes_billed`); freshness reads
  partition metadata instead. Silver tables the adapter creates do not require a partition filter,
  because gold reads all of silver; `sql/bigquery/ddl.sql` declares one on `silver.media_daily`,
  which the gold models would fail against.
- **Pipeline stamps are naive wall-clock times.** They are local time in the zone of `TZ`, which the
  jobs set; a command started by hand needs the same `TZ`. A run-log row is never stamped at or
  before an earlier one, so a shell in another zone cannot reorder outcomes, but bronze `_loaded_at`
  then shows that shell's time. Simulated days (`demo`, `scenarios`, any DuckDB run without
  `ADTECH_CLOCK=system`) carry the hours of the schedule instead. BigQuery stores `_loaded_at` as a `TIMESTAMP` of
  that value read as UTC, and the adapter strips the zone when reading it back; ad-hoc queries in
  BigQuery see the scheduler's local time labelled UTC.
- **The retry budget is per call.** A report that polls for long counts as one call; the job timeout
  is what bounds a whole run.
- **The empty-answer hold needs a person.** An account whose reported days the platform stops
  returning alerts until it is set inactive, or its rows are accepted as wrong. After its held dates leave the window the ERROR stops and a `silent_accounts`
  WARNING remains for two weeks.

## Not verified

- **The BigQuery adapter has not run against BigQuery.** Two offline layers test it, without
  credentials or network: a recording fake client checks the SQL (parsed with sqlglot's BigQuery
  dialect and held to the partition-filter and transaction rules), the job configurations and the
  load payloads; the DuckDB-backed emulator runs the whole pipeline through the adapter and the
  contract tests compare its tables with DuckDB's. Neither is evidence that BigQuery accepts every
  statement, prunes partitions as intended, or what the jobs bill.
  `tests/integration/test_bigquery_live.py` would show it on throwaway datasets in a dev project; it
  is skipped unless `ADTECH_BQ_LIVE=1` and has not been run.
- **Terraform has not been applied.** `validate` checks it against the provider schema; it does not
  prove the IAM is sufficient or that the jobs start. One apply in a sandbox project would.
- **The Docker image is built and run, not deployed.** CI and a local run prove it starts and passes
  the scenarios; no registry push, no Cloud Run execution.
- **Costs are list-price arithmetic** (December 2026), not bills. Cloud Monitoring alerting pricing
  was not verified and is not in the estimate.
- **Production figures** in the README describe the original system; nothing here measures them.
