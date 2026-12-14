# BigQuery reference SQL

The local pipeline runs on DuckDB. These files are the BigQuery statements the same operations
map to. They are **not executed in CI**: CI parses every file with sqlglot's BigQuery dialect and
checks the rules below (tests/test_bigquery_sql.py). Running them needs a project and the tables
from infra/terraform; nothing here has been measured on BigQuery, so no file claims a cost or speed.

| Local (DuckDB) | BigQuery | File |
|---|---|---|
| `Warehouse.replace_window` | multi-statement transaction: DELETE the window for the refetched accounts, INSERT from a load table, ASSERT | `bronze_replace_window.sql` |
| `runner.merge_sql` (incremental silver) | MERGE with a constant date filter in ON and in `WHEN NOT MATCHED BY SOURCE` | `silver_media_daily_merge.sql` |
| `Warehouse.swap` (full models) | build a staging table, ASSERT, publish with a copy or query job using `WRITE_TRUNCATE` | `publish_gold_pacing.sql` |
| `migration/reconcile.py` | a simplified form across two projects: keys, legacy duplicates, measures with an absolute tolerance (no relative tolerance or daily drift) | `reconcile_pair.sql` |
| `runner.incremental_since` | the recompute range from `ops.run_log` | `incremental_since.sql` |
| `monitoring/health.py` | freshness and volume from partition metadata; cost per pipeline step | `monitoring/*.sql` |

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
