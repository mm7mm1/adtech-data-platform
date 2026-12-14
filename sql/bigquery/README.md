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
| `migration/reconcile.py` | the same comparison across two projects | `reconcile_pair.sql` |
| `runner.incremental_since` | the recompute range from `ops.run_log` | `incremental_since.sql` |
| `monitoring/health.py` | freshness and volume from partition metadata; cost per pipeline step | `monitoring/*.sql` |

Naming: a local table `bronze_meta_campaign_daily` is `bronze.meta_campaign_daily` here, one
dataset per layer, so IAM can be granted per layer (infra/terraform/iam.tf).

Rules the tests enforce:

- every DELETE, UPDATE and MERGE on a partitioned table filters its partitioning column, so the
  statement prunes partitions instead of scanning the table;
- money is `NUMERIC`, never `FLOAT64`; partitioned tables declare `require_partition_filter`;
- every `BEGIN TRANSACTION` has its `COMMIT TRANSACTION`, and no DDL sits between them
  (BigQuery does not allow DDL on permanent tables inside a transaction).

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
