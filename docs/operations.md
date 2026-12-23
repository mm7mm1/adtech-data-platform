# Operations

How the platform reports on itself, and what to do when it reports a problem. Local commands run
against the DuckDB file; with `--warehouse bigquery --project <id>` (or `ADTECH_WAREHOUSE` and
`ADTECH_BQ_PROJECT`) the same `status`, `health`, `freshness`, `build` and `backfill` commands run
against BigQuery. The production equivalents assume the Terraform reference names (`ops.run_log`,
job `collect-<source>`, region `us-central1`) and are written down, not tested against a live
project.

On BigQuery a command runs for the real date and stamps its rows with the time it runs, in the time
zone of the shell. The jobs run in `var.time_zone`, so set the same zone before typing one:
`export TZ=Europe/Warsaw`. Locally, without `ADTECH_CLOCK=system`, commands run for the demo's date.

## What a run leaves behind

| Signal | Where | Content |
|---|---|---|
| Run id | Every log line and run-log row | `20261115T0700-normal-3fa9c1`: start, mode, random suffix |
| Structured log | stdout as JSON with `--json-logs` | `severity`, `message`, `logging.googleapis.com/labels` {`run_id`, `collector`}, and `account_id`, `failure_class`, `event`, `attempt`, `model` when set. Cloud Logging turns the labels into entry labels and the rest into `jsonPayload` |
| Run log | `ops_run_log` | One row per collector run (`succeeded`, `partial`, `noop`, `failed`) and one per account it tried (`written`, `skipped`, `held`, `accepted_empty`, or `not_written` when the run failed as a whole), with class, attempts, rows, dropped duplicates, drift, window |
| Build log | `ops_build_log` | One row per model build: `built` or `failed`, rows, the failure reason |
| Alerts | `AlertSink` (`monitoring/health.py`) | `freshness`, `stale_accounts`, `missed_run`, `missed_build`, `build_failed` (ERROR), `silent_accounts`, `volume` (WARNING). `LogSink` writes each as an ERROR or WARNING line with `event=alert`; in GCP the log-based alert policy in `infra/terraform/monitoring.tf` turns ERROR lines from the jobs into notifications, and a second policy fires on any failed Cloud Run execution, which covers crashes that log nothing |
| Retries | Log lines with `event=retry` | `meta 9266... failed (2, transient), retrying in 3.4 s (attempt 2 of 3)`; the run log keeps the attempt count |
| Cost | `sql/bigquery/monitoring/cost_by_step.sql` | Bytes billed and list-price cost per pipeline step from `INFORMATION_SCHEMA.JOBS`, by job label |

```bash
adtech status --db adtech.duckdb        # today's runs and every account not plainly written
adtech health --db adtech.duckdb        # the watchdog; exit code 1 on any ERROR alert
```

```
at     mode    collector   account          status     class      tries  rows
07:00  normal  meta        (run)            partial                        33
07:00  normal  meta        926655215752976  skipped    transient  3         0
10:30  retry   meta        (run)            succeeded                       3
```

Production equivalents:

```bash
bq query --use_legacy_sql=false 'SELECT * FROM ops.run_log WHERE run_date = CURRENT_DATE() AND status NOT IN ("succeeded", "noop") ORDER BY _loaded_at'
gcloud logging read 'resource.type="cloud_run_job" AND severity>=ERROR' --freshness=1d --limit=50
gcloud logging read 'labels.run_id="<run id>"' --limit=200
```

## Triage by failure class

| Class | Meaning | Retried | Runbook |
|---|---|---|---|
| `auth` | The token or the permission is gone | No | [API authentication failure](#api-authentication-failure) |
| `rate_limit` | The platform asked to slow down | Yes | [Rate limits](#rate-limits-and-transient-errors) |
| `transient` | 5xx, timeout, failed async job | Yes | [Rate limits](#rate-limits-and-transient-errors) |
| `contract` | The response does not have the agreed shape | No | [Schema change](#schema-change-or-contract-violation) |
| `suspicious_empty` | An empty success where rows existed | No | [Unexpected empty responses](#unexpected-empty-responses) |
| `config` | A 400 or a bad setting (window, report id) | No | [Partial account failures](#partial-account-failures) |
| `unknown` | An unmapped error code | No | Read the error, then map the code in the collector |

Each runbook below names the failure scenario that reproduces it locally (`adtech scenarios`,
[failure-scenarios.md](failure-scenarios.md)).

---

## API authentication failure

**Signal.** `stale_accounts` alert; run log rows with class `auth` in both the 07:00 and the 10:30
run. Reproduced by scenario 1.

1. Find the accounts: `adtech status --db adtech.duckdb` (production: the run-log query above,
   `WHERE failure_class = "auth"`).
2. One account: its access was revoked or its user lost the role on the platform side. All accounts
   of one platform: the token expired or was rotated.
3. Fix the token: add a new secret version
   (`printf '%s' "$TOKEN" | gcloud secrets versions add meta-access-token --data-file=-`); the job
   reads `latest` at its next start. Fix a revoked account on the platform side, or set it inactive
   in the registry.
4. Rerun only the stale accounts: `adtech collect --only meta --mode retry` (production:
   `gcloud run jobs execute collect-meta --region us-central1 --args=collect,--only,meta,--mode,retry,--json-logs --wait`).

**Verify.** The run log shows the account `written`; `adtech health` has no `stale_accounts` for it.
The account kept its previous rows the whole time, so no backfill is needed unless the outage
lasted longer than the window (3 days; CM360 7): then see [backfill recovery](#backfill-recovery).

## Rate limits and transient errors

**Signal.** `event=retry` WARNING lines; accounts `skipped` with class `rate_limit` or `transient`
after three attempts. Reproduced by scenario 4.

1. Count them: if a few accounts, the 10:30 retry run normally heals them; do nothing yet.
2. If the retry run fails them too, check the platform status page and the quota usage in its
   console. A `Retry-After` longer than the 300 s budget fails the call immediately by design.
3. For a sustained quota problem, spread the load: move part of the accounts to a later schedule,
   or lower the page size; do not raise the retry budget past the job timeout.
4. Rerun the stale accounts once the platform recovers (as in step 4 above).

**Verify.** `stale_accounts` clears after the rerun.

## Missing historical data

**Signal.** A dashboard gap or a reconciliation `missing` count for dates outside the daily window;
`volume` WARNING for a day. A backfill is the fix; the cause decides whether it is enough.

1. Locate the hole: `SELECT date, COUNT(*) FROM bronze_meta_campaign_daily WHERE date BETWEEN ... GROUP BY date ORDER BY date`.
2. Check the run log for those dates: a `failed` run, a `held` account, or no run at all (`missed_run`).
3. Backfill the range for the affected collector and accounts (see [backfill recovery](#backfill-recovery)).
   On a new warehouse the FX rates come first: spend from before the first rate cannot convert.
4. If the platform itself no longer serves the data (retention limits), record the gap; do not fill
   it with estimates.

## Unexpected empty responses

**Signal.** Account `held` with class `suspicious_empty`; the message names the rows, the dates and
the spend the table holds and the platform no longer returns. Reproduced by scenario 6.

An account that stops delivering still returns its past days, so a hold is not proof that it
stopped: the platform has withdrawn delivery it had reported.

1. Check the integration first: a permission that still returns 200, a report id pointing at the
   wrong advertiser. Fix it as an auth or config problem. The rows stayed.
2. If the account is closed or no longer ours, set it inactive in the registry. The alert stops and
   the rows stay: that spend was real.
3. Only if the platform confirms that the numbers it had reported were wrong, delete them:
   `adtech collect --only meta --mode retry --accept-empty <account>`. This removes the rows named in
   the message from bronze, and the next build removes them from silver and gold; the run repeats
   what it deletes in an `accepted_empty` WARNING. Rows before the window are kept.
4. If every account of a collector comes back empty, the run fails and writes nothing: treat it as
   an outage of that integration.
5. FX rates follow the same rule: an answer that no longer has a currency the table holds for that
   day, or answers a stored day with an older fixing, fails `fx_rates` with `suspicious_empty` and
   leaves the rates in place. Once the provider confirms it, rerun with `--accept-empty fx_rates`,
   which deletes the rates it names.

## Schema change or contract violation

**Signal.** Accounts skipped with class `contract`; the error names the missing field, the
repeated cursor or the conflicting key. Drift (added fields) is a WARNING only. Reproduced by
scenarios 2 and 3.

1. Read the error: a missing field means the parser must change; a conflicting duplicate means the
   platform returned two versions of one record.
2. Capture a sample response in a test (`tests/test_parsers.py` holds one per quirk) and change the
   parser and its `Contract`.
3. For a new column the business needs, add it to the bronze schema: the next write adds it to
   the table as nullable on either engine and logs `schema_evolved`. Removing or retyping a column
   is not applied by a write; follow [changing a bronze schema](#changing-a-bronze-schema). Models
   that should read the new column need one `--full-refresh` build, because an incremental `MERGE`
   refuses a changed column set.
4. Deploy (see [failed deployment](#failed-deployment)), then rerun the stale accounts and backfill
   the days the account missed.

## Partial account failures

**Signal.** Run status `partial`; one ERROR line `skipped accounts keep their previous rows until the
retry run; skipped: <account>: <code>`.

1. This is the designed behaviour: the other accounts are written, the skipped ones keep yesterday's
   numbers, and the 10:30 run retries them.
2. Act only if the retry run fails them too: route by the class in the run log to the runbook above.
3. A `config` class (HTTP 400, a bad report id) is fixed in the account registry; no deploy.

## Media plan with bad rows

**Signal.** `media_plan` fails with `PlanError`, one line per bad sheet row; the previous plan stays.

`'24 000,00' is not a number like 24000.00 or 24,000.00` means the sheet shows numbers in a
decimal-comma locale. Change the sheet's locale (File, Settings) or the column's number format, not
single cells, and rerun `adtech collect --only media_plan`.

## Invalid warehouse transformation

**Signal.** `build_failed` alert; `ops_build_log` row with status `failed` and the check that broke
(`spend converts to USD`, `duplicate key ...`). Reproduced by scenario 7.

1. The previous table is still published and downstream models built on it; dashboards show
   yesterday's model, not a broken one.
2. Read the reason in the build log, or rebuild: `adtech build --tables silver_media_daily`. The
   staging table is dropped after a failed build, so run the check's query on the model's SQL.
3. Fix the source (a missing FX rate: [backfill](#backfill-recovery) `fx_rates` over those days), or
   the SQL (deploy). `the published table repeats N keys` needs `adtech build --full-refresh`: a
   `MERGE` does not remove a repeated row.
4. Rebuild: `adtech build`. After a SQL change that alters columns: `adtech build --full-refresh`.

**Verify.** The build log row for the model is `built`; `adtech health` has no `build_failed`.

## Data freshness incident

**Signal.** `freshness` ERROR, often with `missed_run` or `missed_build` when the scheduler did not
start a job. Reproduced by scenario 10.

1. `missed_run` present: the job did not start. Check `gcloud scheduler jobs list --location us-central1`
   (paused? failing auth to Cloud Run?) and `gcloud run jobs executions list --job collect-meta --region us-central1 --limit 5`.
2. `missed_run` absent: the job ran but wrote nothing new; read its run-log row and route by class.
3. Start the missed run by hand: `gcloud scheduler jobs run <job> --location us-central1`, or the
   `gcloud run jobs execute` command above.
4. The next run reaches back over the gap by itself (a `catch_up` WARNING names the start date;
   see [failure-scenarios.md](failure-scenarios.md#what-scenario-10-shows-about-rolling-windows)).
   Only a gap longer than 14 days needs a backfill: the `catch_up_exceeded` ERROR prints the command.
5. `missed_build`, or `freshness` for a silver or gold table while bronze is fresh: the build did not
   run. Check the `build-models` entries the same way and start it by hand (`adtech build`); it
   covers everything loaded since the last one.

## Changing a bronze schema

**Signal.** A collector run fails with `SchemaMismatch` naming the table, the columns the writer
drops and the columns it retypes (`... migrate it by hand (docs/operations.md, 'Changing a bronze
schema')`). Nothing was written: the check runs before the write.

Adding a column needs nothing (above). Dropping or retyping one changes what history means, so a
person does it, with the collector's schedule paused and the code that needs the new schema ready
to deploy:

1. Pause the collector's two scheduler entries (`gcloud scheduler jobs pause collect-meta-normal
   --location us-central1`, and `-retry`), or stop running it locally.
2. Migrate the table. DuckDB:
   `ALTER TABLE bronze_meta_campaign_daily ALTER COLUMN spend SET DATA TYPE DECIMAL(18,6)`, or
   `... DROP COLUMN purchases`. BigQuery, for a widening change it allows in place (`INT64` to
   `NUMERIC` or `FLOAT64`, `NUMERIC` to `BIGNUMERIC`):
   `ALTER TABLE bronze.meta_campaign_daily ALTER COLUMN clicks SET DATA TYPE NUMERIC`; to drop:
   `ALTER TABLE bronze.meta_campaign_daily DROP COLUMN purchases`. For any other change, rebuild
   beside it and swap:
   ```sql
   CREATE TABLE bronze.meta_campaign_daily_new
   PARTITION BY date CLUSTER BY account_id OPTIONS (require_partition_filter = TRUE) AS
   SELECT * REPLACE (CAST(spend AS NUMERIC) AS spend)
   FROM bronze.meta_campaign_daily WHERE date >= '2000-01-01';
   -- compare row counts and day totals, then:
   ALTER TABLE bronze.meta_campaign_daily RENAME TO meta_campaign_daily_old;
   ALTER TABLE bronze.meta_campaign_daily_new RENAME TO meta_campaign_daily;
   ```
   Keep `_old` until the next build has passed, then drop it. If the source still serves the
   history, a [backfill](#backfill-recovery) after the deploy is the alternative to converting it.
3. For the two tables Terraform declares, change their schema in `infra/terraform/bigquery.tf`
   too; Terraform ignores schema changes on them (so it never undoes an added column), so the edit
   keeps the declaration honest and applies only to a new environment.
4. Deploy the code, resume the schedule, run the collector once by hand, then
   `adtech build --full-refresh` so silver and gold are rebuilt with the new column set.

## Failed deployment

**Signal.** CI is red, or after a deploy the "Cloud Run job execution failed" alert fires (a crash,
an out-of-memory kill or a timeout writes no pipeline log line), or a job fails on every account
(often `unknown` or a Python traceback), or a model fails its checks. Reproduced in its data effect by scenario 9: a write that
crashes midway rolls back, and the rerun ends where a clean run ends.

1. Nothing is half-written: every bronze write and every model publication is one transaction.
2. Roll the job back to the previous image:
   `gcloud run jobs update collect-meta --image <previous image digest> --region us-central1`.
3. Rerun the affected units (the CI `deploy-plan` job lists which units a change reached).
4. Fix forward on a branch; CI runs tests, scenarios and the migration demo before merge.

## Backfill recovery

**When.** A platform restated data older than the window (scenario 5), an incident lasted longer
than the 14-day catch-up (`catch_up_exceeded`), or data was lost before the window.

```bash
adtech backfill --db adtech.duckdb --collector meta --start 2026-11-01 --end 2026-11-10 --accounts 926655215752976
adtech build --db adtech.duckdb
```

Every collector but the media plan (a snapshot) can be backfilled. `--collector fx_rates` takes no
`--accounts`, and also stores the fixing before the first day, for a range that starts on a weekend.
A media backfill that starts before the first stored rate is refused, with the FX backfill to run
first: its spend could not convert to USD, and every later build of silver would fail.

1. The range must end before today; it is rewritten in 7-day chunks, each its own transaction, so
   a failure midway leaves whole chunks either old or new, never mixed, and the command can simply
   be rerun.
2. `--accounts` limits the write scope; other accounts' rows are untouched.
3. The next build reads the backfill's window from the run log and rebuilds silver from there; no
   date needs to be passed. For that reason a backfill, unlike a scheduled run, fails when its
   run-log row cannot be written: rerun it, or run `adtech build --full-refresh`.
4. Verify: `adtech status` shows the `backfill` runs; compare the day totals before and after.
