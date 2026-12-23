# BigQuery reference SQL

The pipeline runs on DuckDB locally and on BigQuery through `adtech/bigquery.py`
(`--warehouse bigquery`). These files are the reviewable form of the statements that adapter sends.
They are **not executed in CI**: CI parses every file with sqlglot's BigQuery dialect and checks the
rules below (tests/test_bigquery_sql.py); tests/test_bigquery_warehouse.py holds the SQL the adapter
generates to the same rules, against a recording fake client, and tests/test_backend_contract.py
executes it through tests/bigquery_emulator.py, which translates it back to DuckDB. Nothing here or
there has run on BigQuery, so no file claims a cost or speed.

| Operation | What `adtech/bigquery.py` does | File |
|---|---|---|
| `replace_window` / `replace_table` | load job to `ops.load_<table>_<token>`, this write's own (WRITE_TRUNCATE, expires after a day, dropped after the write); one script: ASSERT the load table's row count, then a transaction that DELETEs the window for the refetched accounts (`IN UNNEST(@scope)`; `WHERE TRUE` for a snapshot) and INSERTs from the load table. The rows' window and scope are checked in Python before the load (the file's first ASSERT does it in SQL) | `bronze_replace_window.sql` |
| `runner.merge_sql` (incremental silver) | the DuckDB MERGE translated by sqlglot, with constant date filters on the staged rows, in ON and in `WHEN NOT MATCHED BY SOURCE`, sent between BEGIN and COMMIT TRANSACTION; before it, a query refuses a target slice that repeats a key; the staging table is dropped after the commit | `silver_media_daily_merge.sql` |
| `swap` (full models) | the model's SQL translated into `CREATE OR REPLACE TABLE <layer>._stg_<table>_<token> [PARTITION BY ...] OPTIONS (expiration_timestamp ...) AS`, this build's own; the checks as queries; the expiry cleared (`update_table`), then a copy job with `WRITE_TRUNCATE` | `publish_gold_pacing.sql` |
| `append` (run log, build log) | one load job, `WRITE_APPEND`, with the table's own fields and modes | |
| `max_date` (freshness) | `INFORMATION_SCHEMA.PARTITIONS` for a day-partitioned column | `monitoring/freshness_and_volume.sql` |
| every query job | `maximum_bytes_billed`, the labels `step`, `model`, and `job_retry=None`: the client library never resubmits a failed job by itself | `monitoring/cost_by_step.sql` |
| `migration/reconcile.py` | not ported: the reconciliation runs on DuckDB only. The file is a simplified form across two projects: keys, legacy duplicates, measures with an absolute tolerance (no relative tolerance or daily drift) | `reconcile_pair.sql` |
| `runner.incremental_since` | the same two queries as DuckDB, translated; the file is the single-query form | `incremental_since.sql` |

Naming: a local table `bronze_meta_campaign_daily` is `bronze.meta_campaign_daily` here, one
dataset per layer, so IAM can be granted per layer (infra/terraform/iam.tf).

Rules the tests enforce:

- every DELETE, UPDATE and MERGE on a partitioned table compares its partitioning column with
  constants or parameters in a top-level `AND` term (qualified with the MERGE target's alias), so
  the statement can prune partitions; a filter under `OR`, in a subquery or on the MERGE source
  does not count, and a mutation sqlglot cannot parse (inside `IF` or `BEGIN ... END`) fails the
  check;
- the money columns the tests list are `NUMERIC`, never `FLOAT64`; the bronze and silver
  partitioned tables declare `require_partition_filter` (`ops.run_log` does not, so ad-hoc
  operator queries stay easy);
- every `BEGIN TRANSACTION` has its `COMMIT TRANSACTION`, and no DDL sits between them
  (BigQuery does not allow DDL on permanent tables inside a transaction).

What the checks do not cover: sqlglot parses `ASSERT` as a function call and accepts some
syntax BigQuery would reject, so a parse is not a dry run. Only a dry run in a project
(`bq query --dry_run`) validates the statements against BigQuery.

Semantics that differ from DuckDB, from the BigQuery documentation:

- A DML transaction that touches a table aborts if another one mutates the same table
  concurrently ("Transaction is aborted due to concurrent update"). Collectors of one table must
  not run in parallel; the scheduler runs one job per table, and a retry run starts after the
  morning run has finished.
- A failing `ASSERT` raises an error; inside a transaction without an exception handler the
  transaction rolls back.
- The documentation does not state that `CREATE OR REPLACE TABLE` is atomic for readers. Gold
  models are therefore published by a job with `WRITE_TRUNCATE`, whose write the job reference
  describes as applied atomically when the job completes.
- MERGE prunes target partitions only from constant filters on the partitioning column; an
  unfiltered `WHEN NOT MATCHED BY SOURCE` scans the whole target. Check the bytes with a dry run
  before relying on pruning.
