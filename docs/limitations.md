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
- **The Terraform stack is not ready to apply.** The jobs now write to BigQuery
  (`ADTECH_WAREHOUSE=bigquery`), so data outlives an execution, but they would load synthetic data
  from the fake APIs, the default collector map deploys two of the seven collectors (the watchdog
  would report the other five as missed runs every day), and the account registry has to be seeded
  once by someone allowed to write the `config` dataset (`adtech seed-registry`), which the
  collectors may only read.
- **No orchestration beyond the schedule.** The build runs at fixed times after the collectors;
  it does not wait for them. A late collector is picked up by the 11:25 build or the next day's.

## Simulated, with known gaps

- **The legacy warehouse is derived from the new one.** It tests the reconciliation engine against
  known defects; it does not reproduce a real legacy schema or its quirks.
- **One process writes.** DuckDB has no concurrent writers here; BigQuery's behaviour (a second
  mutating transaction on the same table aborts) is documented and avoided by design (one Cloud Run
  task per collector), not tested.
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
  an uninterrupted history would have it (CM360 in scenario 10); it is never less mature.
- **Incremental builds trust the run log.** The rebuild window comes from `ops_run_log`; a lost
  run-log row narrows it. A change to a model's SQL or columns needs `--full-refresh`.
- **The run log is best-effort for scheduled runs.** A failure to write it is logged and does not
  fail the run, so the data is never held hostage to the log; the watchdog then may report a missed
  run that happened, and the next run reaches back as if it had been missed. Backfills fail instead,
  because incremental silver finds their window only through the log.
- **Unmapped error codes are `unknown`** and not retried until someone maps them. The BigQuery
  client's exceptions (google-api-core, google-auth, requests) are translated into `PlatformError` at
  the warehouse boundary; the platform API clients do not exist yet, so nothing maps theirs. A failed
  warehouse write is not retried in the run (the client library retries its own API calls): the
  collector run fails as a whole and the retry run rewrites the window.
- **Bronze schema changes need a manual migration.** A write refuses a table whose columns differ
  from the code's schema, on DuckDB and on BigQuery (where column types are compared, not modes, so
  the `REQUIRED` columns of the Terraform tables match); this branch changed FX and media-plan money
  from `DOUBLE` to `DECIMAL`, so a warehouse built before it needs `ALTER TABLE` or a rebuild from
  the APIs.
- **On BigQuery a few reads scan a whole column.** `last_loaded` reads `_loaded_at` across every
  partition of a bronze table (8 bytes a row, capped by `maximum_bytes_billed`); freshness reads
  partition metadata instead. Silver tables the adapter creates do not require a partition filter,
  because gold reads all of silver; `sql/bigquery/ddl.sql` declares one on `silver.media_daily`,
  which the gold models would fail against.
- **Pipeline stamps are naive wall-clock times.** BigQuery stores `_loaded_at` as a `TIMESTAMP` of
  that value read as UTC, and the adapter strips the zone when reading it back; ad-hoc queries in
  BigQuery see the scheduler's local time labelled UTC.
- **The retry budget is per call.** A report that polls for long counts as one call; the job timeout
  is what bounds a whole run.
- **The empty-answer hold needs a person.** A genuinely paused account alerts until it is accepted
  and set inactive. After its held dates leave the window the ERROR stops and a `silent_accounts`
  WARNING remains for two weeks.

## Not verified

- **The BigQuery adapter has not run against BigQuery.** Its tests replace the client and check the
  SQL (parsed with sqlglot's BigQuery dialect and held to the partition-filter and transaction rules),
  the job configurations and the load payloads, without credentials or network. Whether BigQuery
  accepts every statement, prunes partitions as intended, and what the jobs bill is not known; one
  run in a sandbox project with `bq query --dry_run` on the logged statements would show it.
- **Terraform has not been applied.** `validate` checks it against the provider schema; it does not
  prove the IAM is sufficient or that the jobs start. One apply in a sandbox project would.
- **The Docker image is built and run, not deployed.** CI and a local run prove it starts and passes
  the scenarios; no registry push, no Cloud Run execution.
- **Costs are list-price arithmetic** (December 2026), not bills. Cloud Monitoring alerting pricing
  was not verified and is not in the estimate.
- **Production figures** in the README describe the original system; nothing here measures them.
