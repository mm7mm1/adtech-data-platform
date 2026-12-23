# Decisions

Short records of the choices that shape the pipeline: the context, the decision, and its cost.

## 1. Rewrite a rolling window, never append

**Context.** Ad platforms keep updating the last days: late impressions, fraud filtering,
conversions attributed days after the click. An append-only load keeps the first, lowest number
for good.

**Decision.** Each run deletes and reinserts a window of the most recent complete days in one
transaction. The window is 3 days for delivery, 7 for conversions and FX. Older rows are never
touched, so history accumulates.

**Cost.** Each run refetches days it already has. That is cheap next to a dashboard that is
quietly 18% short on yesterday.

## 2. Skip a failed account; do not clear it

**Context.** One account losing access, or one rate-limited call, used to fail the whole run.
Worse, a run that wrote the window without that account deleted its rows.

**Decision.** An account that fails after its retries is left out of both the pool and the write
scope, so it keeps its previous rows. The run writes the rest and logs one ERROR line naming
every skipped account with its status code.

**Cost.** The skipped account's numbers stay a day old until the retry run. Dashboards show a
slightly stale number instead of a hole.

## 3. A retry run that works out its own scope

**Context.** Whatever the morning skipped should be filled in before people read the
dashboards, without a second full run and without a queue to maintain.

**Decision.** The retry run computes its scope from two places: the table (accounts with rows in the
window whose `_loaded_at` is not today) and the run log (accounts whose latest scheduled outcome
today was not a write, which covers an account with no rows in the window at all). It refetches only
those and writes only those.

**Cost.** The run log is best-effort: when its row is lost, an account without rows in the window
waits for the next morning's run, which pulls its whole window anyway.

## 4. Fail loudly when there is nothing trustworthy to write

**Context.** A platform outage can look like an empty answer. Writing it would delete the
window, and the dashboards would show zero spend without any alert.

**Decision.** The run raises and writes nothing when the registry is empty, when every account
failed, or when a normal run got no rows from any account. A media plan with any bad row fails
whole, with every bad row listed.

**Cost.** A genuinely quiet day with no delivery on any account needs a manual run. In the
production system that did not happen.

## 5. Stage, check and swap every model

**Context.** A model that fails halfway, or one that builds without error but wrong, replaces a
good table with a broken one.

**Decision.** Each model is built into a staging table of that build alone (`_stg_<table>_<token>`).
It must be non-empty unless empty is a valid result, and it must pass its checks. Only then does it
replace the table, in one statement. Two builds that overlap (the schedule and one started by hand)
therefore never check, merge or drop each other's staging table. The one that finishes last
publishes last, and the next incremental build reads again what it may have missed (decision 13).

**Cost.** Checks are SQL conditions written per model. A check that is too weak lets a bad build
through. A build that dies leaves its staging table behind: on BigQuery it expires after a day, on
DuckDB the next build drops it.

## 6. Build on stale sources; alert on lag separately

**Context.** If every silver build waited for all of its sources, one late platform would freeze
every dashboard.

**Decision.** Silver and gold are built on whatever bronze holds, and the late sources are named
in the summary as a WARNING. A separate watchdog compares each table's newest *data* date with
its allowed lag and alerts when it falls behind.

**Cost.** For a while a dashboard can mix today's numbers from one platform with yesterday's from
another. The watchdog bounds how long that lasts.

## 7. Configuration in the warehouse

**Context.** Account lists in code meant a deploy for every new client account, and the people
who knew about the change were not the people who could deploy.

**Decision.** The account registry is a table. Collectors read it at the start of each run.

**Cost.** Changes to the registry bypass code review. Warehouse time travel and the `_loaded_at`
column are the audit trail.

## 8. Tests without credentials or network

**Context.** Tests that needed real API credentials did not run in CI, and so did not run at all.

**Decision.** The parsers, the write contract, the failure semantics and the SQL models are
tested against an in-memory warehouse and a deterministic world with scripted faults. The whole
suite runs in seconds.

**Cost.** A change in a real API's shape is caught by the production run, not by the tests. The
parsers fail on a missing column instead of loading wrong data, so the run that catches it does
not write anything bad.

## 9. Classify every failure, and retry only what a retry can fix

**Context.** A single `transient` flag could not tell an expired token from a renamed field, so
both produced the same alert and the same runbook guess.

**Decision.** Every failure gets one class: `auth`, `rate_limit`, `transient`, `contract`,
`suspicious_empty`, `config` or `unknown` (`errors.py`). Only rate limits and transient errors are
retried: exponential backoff with jitter, a `Retry-After` floor and a 300 s budget per call. The
class is in the log line, in `ops_run_log` and in the runbook index.

**Cost.** Each platform's error codes have to be mapped by hand, and an unmapped code is
`unknown` until someone maps it. A wait that would exceed the budget is not taken, so a long
`Retry-After` defers the account to the retry run instead of holding the job.

## 10. Response contracts, and refuse conflicting duplicates

**Context.** A renamed field parsed with `.get(name, 0)` loads zeros that look like a quiet day.
Two copies of a record with different numbers leave no way to know which one is right.

**Decision.** Each API has a contract: required fields are read directly, so a missing one raises;
strict objects (metrics) report unknown fields as drift; report headers must contain their
required columns. Exact duplicates are dropped and counted; a key that arrives twice with different
values fails that account as a contract error.

**Cost.** A harmless rename upstream stops one source until the parser is updated. That is the
intended trade: a stopped source alerts, a source loading zeros does not.

## 11. Hold an empty answer over existing rows

**Context.** A successful response with no rows, for days the table already holds, is either a
paused account or a broken integration (a revoked permission that returns 200 and nothing). The
window rewrite would delete the window's rows in both cases.

**Decision.** The account is `held` with class `suspicious_empty` and keeps its rows; the message says
how many rows and how much spend are at stake. An account that merely stopped did deliver on those
days, so it is set inactive in the registry and its rows stay. Only when the platform confirms that
the earlier numbers were wrong does an operator rerun with `--accept-empty <account>`, which deletes
them from the window and records `accepted_empty`. Rows before the window are never touched.

**Cost.** An account the platform stops answering for raises an alert until someone acts on it.

## 12. Money is DECIMAL from the parser to gold

**Context.** Float spend summed over months drifts in the last cents, and reconciliation against
invoices or a legacy system then needs tolerances that hide real differences.

**Decision.** Parsers produce `Decimal` (Google Ads micros are divided exactly); bronze and silver
store `DECIMAL(18,6)`, FX rates `DECIMAL(18,8)`, the plan budget `DECIMAL(18,2)`. BigQuery's form is
`NUMERIC`. A test checks that planned plus unmapped spend equals total spend exactly.

**Cost.** Slightly larger storage and slower arithmetic than `FLOAT64`; neither matters at this
volume.

## 13. Incremental silver from the run log, not from a fixed lookback alone

**Context.** A fixed lookback misses backfills: a corrected month lands in bronze and silver never
looks that far back.

**Decision.** An incremental model rebuilds from the earlier of its lookback and the earliest window
any source collector wrote since its last successful build, read from `ops_run_log` and
`ops_build_log`. "Since" compares two clock readings: a build is stamped when it starts and a run
when its log row is written, so a run that finishes while a build is reading is found by the next
one; runs logged up to 30 minutes before the last build, the longest a job may run, are read again
as well. The slice is merged
in one transaction with a windowed `NOT MATCHED BY SOURCE` delete. A change to its `config_*` inputs,
fingerprinted in the build log, forces a full rebuild.

**Cost.** The run log becomes part of the build's correctness, not only its observability: a
lost run-log row means a narrower rebuild. A full refresh is the recovery, and a test checks that
both produce the same table.

## 14. A run log in the warehouse

**Context.** Logs answer "what happened in this run"; they are poor at "which accounts have been
skipped three days in a row" or "did the 10:30 run happen at all".

**Decision.** Every collector run appends one row for the run and one per account it tried, with
the account's status (`written`, `skipped`, `held`, `accepted_empty`, `not_written`), class,
attempts, rows, dropped duplicates and drift. Every model build appends to `ops_build_log`. The
watchdog reads both: missed runs, stale accounts, failed builds, volume drops. The retry run reads
it too, so an account that failed before its first row reached the window is still retried.
Writing the run log never fails a run.

**Cost.** One more table to retain (400 days in the Terraform reference) and a second source of
truth next to Cloud Logging.

## 15. Reference infrastructure, validated but not applied

**Context.** The original system ran on GCP; this repository has no project and should not create
billable resources on its own.

**Decision.** `infra/terraform` describes the datasets, representative tables, bucket, service
accounts with dataset- and job-level grants, Cloud Run jobs, Scheduler entries, secret containers
and an alert policy. CI runs `fmt`, `init -backend=false` and `validate`. Secret values never pass
through Terraform.

**Cost.** Validation proves the configuration is well-formed against the provider schema, not that
it deploys or that the IAM is sufficient. That needs one apply in a sandbox project.

## 16. The privacy demos live apart from the pipeline

**Context.** Mailbox and document redaction demos sat inside the `adtech` package, with their own
heavy NLP dependencies, and had nothing to do with paid-media reporting.

**Decision.** They moved first to `privacy-toolkit/`, a separate installable project inside this
repository, and then, with their history, to a repository of their own (private for now). The
extraction ran in an isolated clone; this repository's history was not rewritten, so older commits
here still contain the toolkit.

**Cost.** A reader of this repository's history meets code that no longer lives here; the commit
that removed it says where it went.

## 17. A scheduled run reaches back over missed runs

**Context.** A date gets its final restatement from the last run whose window covers it. When runs
are missed, or one account fails for a whole day, the dates whose last rewrite fell in the gap keep
an early number, and the next run's window has already moved past them. Leaving that to a manual
backfill after every missed run means it is forgotten.

**Decision.** A scheduled run reads, per account, the last run day that wrote it from
`ops_run_log` and starts its window `window_days - 1` days before it, if that is earlier than the
usual start. FX has no accounts, so it takes the last day the whole run succeeded: a rate missing for
a week would otherwise leave that week's spend converted at an older fixing. The reach-back is
capped at 14 days beyond the window; past that the run logs `catch_up_exceeded` with the backfill
command, which the log-based alert picks up. Backfills do not count as written runs, and an explicit
`window` (a backfill) never reaches back.

**Cost.** The first run after a gap reads more days from each platform. The run log becomes an
input of the window, so a lost run-log row makes the next run reach back further than needed: more
reads, not wrong data. The window is one per collector, so it follows the account that was written
longest ago: one account left failing or held for weeks makes every account of that platform reread
up to 14 extra days a day, and raises `catch_up_exceeded` daily, until it is fixed, accepted or set
inactive.

## 18. One pipeline, two warehouses

**Context.** The jobs in `infra/terraform` started with an empty DuckDB file that vanished with the
container: no history, no run log, nothing for the retry run or the incremental build to read. The
demo, on the other hand, has to run without credentials.

**Decision.** `BaseWarehouse` is the contract the collectors, the builds and the watchdog use.
`Warehouse` implements it on DuckDB and `BigQueryWarehouse` on BigQuery, chosen explicitly with
`--warehouse` or `ADTECH_WAREHOUSE`. On Cloud Run the CLI refuses DuckDB. The models stay written
once, in DuckDB's dialect, and sqlglot translates them. Both implementations are held to the same
contract tests, BigQuery through an emulator of its client.

**Cost.** The translation is a dependency to distrust: it silently dropped the scale of
`DECIMAL(18,6)`, which the emulator caught and an explicit `ROUND` in `silver_media_daily` now
covers. Another such difference could still surface only on BigQuery, where nothing has run yet
([limitations](limitations.md#not-verified)).
