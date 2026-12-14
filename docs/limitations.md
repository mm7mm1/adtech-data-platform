# Known limitations

What this repository does not do, or does not prove. Most of these are deliberate: the repository
is a public, synthetic reconstruction and must not touch real APIs or create billable resources.

## Not implemented

- **No real API clients.** Collectors talk to `sources/fake_apis.py`, which reproduces response
  shapes, paging, async report jobs, error codes and faults, but not OAuth, quotas, API versions or
  the platforms' real latency.
- **No BigQuery adapter.** The warehouse is DuckDB. `sql/bigquery/` holds the BigQuery form of each
  operation; the tests parse it with sqlglot and check rules on it (constant partition filters,
  transactions closed, no DDL inside them, `NUMERIC` money), but no statement has run on BigQuery.
  Partition pruning, slot usage and bytes billed are therefore not measured.
- **Raw responses are not archived.** Terraform defines the raw bucket and passes `RAW_BUCKET` to
  the jobs; the collectors do not write to it.
- **Alerts are not delivered.** `AlertSink` has a log sink and an in-memory sink; delivery to chat or
  paging is the two alert policies in Terraform, which have not been applied.
- **The Terraform stack would not work if applied as it is.** Each Cloud Run execution would start on
  an empty DuckDB file in the container and lose it on exit, so builds would fail and the watchdog
  would alert daily. The default collector map deploys two of the seven collectors.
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
- **Unmapped error codes are `unknown`** and not retried until someone maps them. Exceptions of
  real client libraries (requests, google-api-core) are not mapped either: they would need to be
  translated into `PlatformError` at the client boundary to be retried.
- **Bronze schema changes need a manual migration.** A write refuses a table whose columns differ
  from the code's schema; this branch changed FX and media-plan money from `DOUBLE` to `DECIMAL`, so
  a warehouse built before it needs `ALTER TABLE` or a rebuild from the APIs.
- **The retry budget is per call.** A report that polls for long counts as one call; the job timeout
  is what bounds a whole run.
- **The empty-answer hold needs a person.** A genuinely paused account alerts until it is accepted
  and set inactive. After its held dates leave the window the ERROR stops and a `silent_accounts`
  WARNING remains for two weeks.

## Not verified

- **Terraform has not been applied.** `validate` checks it against the provider schema; it does not
  prove the IAM is sufficient or that the jobs start. One apply in a sandbox project would.
- **The Docker image is built and run, not deployed.** CI and a local run prove it starts and passes
  the scenarios; no registry push, no Cloud Run execution.
- **Costs are list-price arithmetic** (December 2026), not bills. Cloud Monitoring alerting pricing
  was not verified and is not in the estimate.
- **Production figures** in the README describe the original system; nothing here measures them.
