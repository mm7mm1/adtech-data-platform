# adtech-data-platform

A bronze / silver / gold reporting pipeline for paid media: collectors for Google Ads, Meta,
TikTok, DV360 and CM360, a media plan read from a spreadsheet, daily FX rates, SQL models for
pacing and data quality, a run log and a watchdog. Everything runs locally in seconds on a
synthetic ad-tech world, with no credentials and no network.

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e '.[dev]'
adtech demo             # replays 90 days of scheduled runs, one failing account included
adtech scenarios        # ten failure scenarios, each checked against its guarantee
adtech migration-demo   # reconciles a simulated legacy warehouse; exits 3: cut-over not ready
pytest                  # hermetic: in-memory DuckDB, no network, no credentials
ruff check . && ruff format --check . && mypy
```

## The production system behind it

I designed and built the reporting data platform of a media agency and migrated it off a legacy
GCP project while the client dashboards kept running. That code belongs to the agency. This
repository is a from-scratch reimplementation of the architecture: it contains no production code,
data or identifiers, and every advertiser, account and number in it is synthetic.

The figures below describe the original system and are rounded down on purpose. Nothing in this
repository measures or reproduces them.

| | Production |
|---|---|
| Deployable units | 50+ Cloud Functions (Gen2) and Cloud Run jobs, run by 70+ Cloud Scheduler jobs |
| Sources | Google Ads, DV360, CM360, Meta, TikTok, a regional ad network, Google Sheets, public APIs |
| Warehouse | BigQuery: 100+ bronze tables, 25+ silver and gold, 50+ SQL models |
| Data volume | 2+ billion rows and 500+ GiB across the layers, the largest table 300+ million rows |
| Delivery | CI runs the tests and a secret scan, and deploys only the packages a change reaches |
| Migration | Old and new pipelines ran side by side, with a table-by-table reconciliation of 80+ bronze pairs before the cut-over |
| Consumers | Looker Studio dashboards for clients and planners, Google Sheets, a chat alert bot |

I was responsible for the architecture, every collector, the silver and gold models, CI/CD,
monitoring and the migration. [docs/migration.md](docs/migration.md) separates what is known about
that migration from what this repository reconstructs.

## What runs here

```mermaid
flowchart LR
    subgraph sources[Synthetic sources]
        apis[Google Ads, Meta, TikTok,<br/>DV360, CM360 APIs]
        sheet[Media plan sheet]
        fx[FX API]
    end
    subgraph bronze[Bronze]
        b1[(one table per source,<br/>rolling window rewritten)]
    end
    subgraph silver[Silver]
        s1[(media_daily, conversions_daily,<br/>media_plan, fx_rates)]
    end
    subgraph gold[Gold]
        g1[(plan_line_daily, pacing,<br/>unmapped_spend)]
    end
    subgraph ops[Ops]
        rl[(run_log, build_log)]
        wd[Watchdog]
    end
    sources -->|collectors 07:00, retry 10:30| bronze
    bronze -->|incremental MERGE or<br/>stage, check, swap| silver --> gold
    bronze -. every account outcome .-> rl
    silver -. every model build .-> rl
    rl --> wd
    wd -->|alerts| sink[Log sink]
    legacy[(Simulated legacy<br/>warehouse)] -->|reconciliation| bronze
```

| Area | State | Where |
|---|---|---|
| Collectors with retries, contracts, duplicate and empty-answer handling | Implemented, against synthetic APIs | [`adtech/collectors/`](adtech/collectors), [`adtech/errors.py`](adtech/errors.py) |
| Bronze write contract: windowed rewrite in one transaction, scoped by account; additive schema evolution | Implemented on DuckDB and through the BigQuery adapter; the adapter is tested offline (fake client, DuckDB-backed emulator), never run on BigQuery | [`adtech/warehouse.py`](adtech/warehouse.py), [`adtech/bigquery.py`](adtech/bigquery.py) |
| Silver and gold: incremental MERGE, unique keys, checks, atomic publication | Implemented on DuckDB; through the adapter on the emulator, with the same results; never run on BigQuery | [`adtech/transform/`](adtech/transform) |
| Run log, build log, structured logging, watchdog | Implemented | [`adtech/monitoring/`](adtech/monitoring), [`adtech/logging_setup.py`](adtech/logging_setup.py) |
| Migration reconciliation and cut-over criteria | Implemented on a simulated legacy warehouse | [`adtech/migration/`](adtech/migration) |
| BigQuery SQL for the same operations | Reference, parsed and rule-checked, never run against BigQuery | [`sql/bigquery/`](sql/bigquery) |
| GCP infrastructure | Reference Terraform for the BigQuery path, validated, with checks that refuse unsupported configurations; never planned against a project or applied | [`infra/terraform/`](infra/terraform) |
| Real API clients | Not implemented | [docs/limitations.md](docs/limitations.md) |

The guarantees the code keeps, each tested:

- A failed account keeps yesterday's rows; the rest of the run is written, and the 10:30 retry run refetches only the accounts not rewritten today.
- A failure is loud and leaves the table untouched: every write is one transaction, and a model that fails a check leaves the previous table published.
- Errors are classified (auth, rate limit, transient, contract, suspicious empty, config); only rate limits and transient errors are retried, with exponential backoff, jitter and a time budget.
- A response that breaks its contract (a renamed field, a conflicting duplicate, rows outside the window) fails that account instead of loading zeros.
- An empty answer (accounts or FX rates) over rows the table already holds is held, not written, until an operator confirms it.
- After missed runs, an FX outage, or an account that failed all day, the next scheduled run reaches back over the gap (up to 14 days), so no date keeps a half-restated number.
- Reruns and backfills are idempotent: rerunning after a crash ends where one clean run ends.
- Money is `DECIMAL` from the parser to gold; a test checks that planned plus unmapped spend equals total spend to the cent.

## What is verified, and how

| | What it is | Evidence in this repository |
|---|---|---|
| Original production | The agency's system the figures above describe | None: it is described, not reproduced or measured |
| Public reconstruction | Everything here: synthetic world, from-scratch code | The code itself |
| Local DuckDB execution | The whole pipeline, the ten scenarios, the migration demo | `adtech demo`, `adtech scenarios`, `pytest`, all run in CI |
| BigQuery adapter, offline | The jobs and GoogleSQL the adapter sends; the pipeline run through the adapter on an emulator of the BigQuery client backed by DuckDB, ending with the same tables as DuckDB | `tests/test_bigquery_warehouse.py`, `tests/test_backend_contract.py` (run in CI). Evidence about the adapter's logic, not about BigQuery |
| BigQuery cloud execution | The same jobs on real BigQuery | **Not verified.** `tests/integration/test_bigquery_live.py` would check it on throwaway datasets in a dev project; it bills that project, is skipped unless `ADTECH_BQ_LIVE=1`, and has not been run |
| Cloud Run, Scheduler, IAM | The Terraform reference | `terraform validate` and its variable validations in CI; never planned against a project or applied |

To try the BigQuery path in a dev project of your own (it creates datasets and bills queries;
nothing in this repository has done it):

```bash
pip install -e '.[bigquery]'
export ADTECH_WAREHOUSE=bigquery ADTECH_BQ_PROJECT=<dev project> ADTECH_BQ_LOCATION=EU ADTECH_BQ_DATASET_PREFIX=dev_
adtech init-warehouse && adtech seed-registry
day=2026-12-01
adtech collect --today $day && adtech build --today $day && adtech health --today $day
```

On BigQuery the default day is the real date; the synthetic sources have data for September to
December 2026 only, hence `--today`.

[infra/terraform/README.md](infra/terraform/README.md) describes the scheduled deployment.

## Documentation

| | |
|---|---|
| [Architecture](docs/architecture.md) | Layers, tables, a day of runs, failure semantics, local vs BigQuery |
| [Decisions](docs/decisions.md) | Short records of each design choice and its cost |
| [Migration](docs/migration.md) | The migration case study and the reconciliation demo |
| [Failure scenarios](docs/failure-scenarios.md) | Ten scenarios, what each guarantees and how it is checked |
| [Data quality](docs/data-quality.md) | Contracts, checks, unique keys, reconciliation tolerances |
| [Operations](docs/operations.md) | Run log, alerts, and runbooks for eleven incident types |
| [Infrastructure](docs/infrastructure.md) | Terraform, CI, deployment safety, cost |
| [Known limitations](docs/limitations.md) | What this repository does not do or prove |
| [BigQuery SQL](sql/bigquery/README.md) | The BigQuery form of each warehouse operation |

## Layout

```
adtech/
  collectors/      one module per source; base.py holds the run loop and failure semantics
  sources/         synthetic.py: the deterministic world; fake_apis.py: APIs with their quirks and faults
  transform/       runner.py and sql/<model>.sql, one file per silver or gold table
  monitoring/      run log, watchdog, freshness
  migration/       legacy simulation, table pairs (pairs.toml), reconciliation, cut-over readiness
  devtools/        affected.py: which deployable units a change reaches
  warehouse.py     the warehouse contract and its DuckDB implementation
  bigquery.py      the same contract on BigQuery, for the deployed jobs
  pipeline.py      the daily schedule, backfills; cli.py on top of it
  scenarios.py     the ten failure scenarios
sql/bigquery/      BigQuery DDL, MERGE, publication, reconciliation and monitoring SQL
infra/terraform/   reference infrastructure, not applied
tests/             hermetic tests; bigquery_emulator.py runs the BigQuery adapter's jobs on DuckDB
  integration/     the live BigQuery suite: skipped by default, bills a dev project, never run so far
```
