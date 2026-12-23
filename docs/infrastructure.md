# Infrastructure

## Reference Terraform

[`infra/terraform/`](../infra/terraform) describes how the platform maps onto Google Cloud:
datasets per layer, two representative tables (partitioned, clustered, partition filter required),
the raw-response bucket, Secret Manager containers, three service accounts with dataset- and
job-level grants, one Cloud Run job per collector (all seven) plus the build job, Cloud Scheduler
entries, a log-based alert and an optional budget. It is validated (`fmt`, `init -backend=false`,
`validate`) in CI and has **never been applied**. The jobs write to its BigQuery datasets through
`adtech/bigquery.py`, but would load synthetic data, and the stack is not ready to apply (its README
says why). Variable validations, a module validation and two preconditions refuse configurations
that cannot work: a job without `ADTECH_WAREHOUSE=bigquery`, datasets in another geography than the
jobs, a referenced secret that is not created, a bytes cap below BigQuery's minimum; the CLI
refuses DuckDB on Cloud Run and checks the datasets before writing. Its
[README](../infra/terraform/README.md) has the IAM table, the full list of checks, the deploy steps,
a list-price cost estimate (about $1.20 a month for the dev stack, almost all of it Cloud
Scheduler) and cleanup.

Target shape, not a running system:

```mermaid
flowchart LR
    sch[Cloud Scheduler<br/>07:00, 08:25, 10:30, 11:25, 12:00] -->|OAuth token,<br/>jobs:run with overrides| run[Cloud Run jobs<br/>collect-*, build-models]
    run -->|secretKeyRef, latest| sm[Secret Manager]
    run -->|DML in transactions| bq[(BigQuery<br/>config, bronze, silver, gold, ops)]
    run -.->|raw responses,<br/>not written yet| gcs[(GCS raw bucket,<br/>lifecycle delete)]
    run -->|JSON logs| log[Cloud Logging]
    log -->|log-based alert| mon[Cloud Monitoring<br/>email channel]
```

Choices worth knowing:

- **One task per job.** A collector loops over its accounts in one task, so only one transaction
  writes a table at a time; two concurrent mutating transactions on one BigQuery table abort one of
  them. If a second writer does run (a hand-started backfill), the adapter reruns the aborted
  transaction, and fails the run loudly when the retries run out.
- **Scheduler calls the Cloud Run Admin API** (`jobs:run`) with an OAuth token and argument
  overrides, so one job serves both the 07:00 and the 10:30 mode. That needs
  `run.jobs.runWithOverrides`, granted per job through `roles/run.jobsExecutorWithOverrides`.
- **Secrets never enter state.** Terraform creates the containers and the accessor grants; versions
  are added with `gcloud secrets versions add`. Jobs read `latest` at start, so a rotation needs no
  deploy.
- **Deletion protection follows the environment**: on for `prod`, off elsewhere so a sandbox can be
  destroyed.
- **Two alerts.** A log-based alert on the pipeline's ERROR events, and one on Cloud Run's count of
  failed executions, which fires when a job crashes, is killed for memory or times out without
  writing a pipeline log line.
- **The real date.** The jobs set `ADTECH_CLOCK=system` and `TZ`. On BigQuery the CLI uses the real
  date and time even without the variable, so a command typed in a shell matches the jobs; on
  DuckDB without it the CLI runs on the synthetic calendar, so local demos stay reproducible.

## CI

`.github/workflows/ci.yml`, on every pull request and on `main`:

| Job | What it proves |
|---|---|
| `lint` | `ruff check`, `ruff format --check` with the version pinned in `pyproject.toml` |
| `typecheck` | `mypy` against the installed dependencies |
| `test` (3.11, 3.12) | `pytest`; `adtech demo`; `adtech scenarios`; the migration demo is ready on clean data (exit 0) and blocked by the seeded defects (exit 3) |
| `image` | The Docker image builds for `linux/amd64`, runs as uid 10001, and passes the scenarios and the demo read-only; nothing is pushed |
| `terraform` | `fmt -check`, `init -backend=false`, `validate`: no credentials, no plan |
| `secret-scan` | gitleaks over the full history |
| `deploy-plan` | Which deployable units the pull request reaches (`python -m adtech.devtools.affected`), written to the job summary |

The workflow token is read-only (`permissions: contents: read`), checkout does not persist
credentials, and every action is pinned to a commit SHA with its version in a comment. Nothing
deploys from this repository.

## Dependency-aware deployment

Production redeployed only the units a change reached. `adtech/devtools/affected.py` reconstructs
that rule from the import graph, parsed from source without importing anything:

```bash
python -m adtech.devtools.affected adtech/collectors/meta.py     # collect-meta
python -m adtech.devtools.affected adtech/collectors/base.py     # every unit
python -m adtech.devtools.affected adtech/transform/sql/gold_pacing.sql   # build-models
```

A unit's closure is what its entry module and the shared run path (`cli`, `pipeline`, and
`bigquery`, which the CLI imports only when it is selected) import at module level, minus the other units' entry modules. A change to `pyproject.toml` or the
`Dockerfile` reaches every unit, because they share one image.

## Deployment safety, as it would apply

- Every write is a transaction and every model publication is atomic, so a failed or interrupted
  deploy leaves data either old or new.
- Roll back a job by pointing it at the previous image digest. The deploy path migrates nothing
  but one thing: a writer adds its new source columns to bronze as nullable. The image before it
  does not know that column and refuses the table (a dropped column, to its eyes), so rolling back
  past a release that added a column means dropping the column first (docs/operations.md,
  "Changing a bronze schema") or fixing forward. Any other column difference is refused.
- Run a changed collector once by hand in `retry` mode before the next schedule picks it up.

## Container image

The root `Dockerfile` builds one image for every unit (`python:3.11-slim`, non-root user,
`ENTRYPOINT ["adtech"]`); the job's arguments select the collector or the build. CI builds it for
`linux/amd64` and runs the scenarios and the demo in it, read-only with a `/tmp` tmpfs; it was also
built and run locally (arm64 and amd64, Docker 29 on Colima). It is not pushed to any registry.
