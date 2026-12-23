# Terraform reference

A minimal, validated description of how this platform maps onto Google Cloud.
It has **not been applied**: no resource in this directory has been created by
this repository, and the costs below are list-price arithmetic, not a bill.

**Not ready to apply.** The jobs now write to the BigQuery datasets below
(`ADTECH_WAREHOUSE=bigquery`, `adtech/bigquery.py`), so what a run writes
outlives the container. What still stands in the way:

- the collectors call the synthetic APIs, so the datasets would fill with
  synthetic data (there are no real API clients yet);
- the account registry (`config.platform_accounts`) must be seeded once by
  someone who may write the `config` dataset (`adtech seed-registry --warehouse
  bigquery --project <id>`); the collectors may only read it, and `collect`
  never writes it on BigQuery;
- the adapter has not run against BigQuery. Its tests use a recording fake
  client and a DuckDB-backed emulator of the client; the suite that would run
  it on BigQuery (`tests/integration/test_bigquery_live.py`) exists but has not
  been run.

## Configurations it refuses

A deployment that cannot work fails at `terraform plan`, or at the start of a
job, instead of running half a pipeline:

| Check | Where | Refuses |
|---|---|---|
| `region` | variable validation | a zone or a multi-region |
| `bigquery_location` | variable validation | anything but `US`, `EU` or a region |
| location holds region | `terraform_data.deployment_checks` precondition | datasets in another geography than the jobs (`EU` with `us-central1`, say) |
| secrets exist | same precondition | a collector that references a secret `var.secrets` does not create |
| `max_bytes_billed` | variable validation | below 10 MiB (every query would fail) or above 1 TiB |
| `collector_image` | variable validation | an image without a tag or digest |
| `collectors` | variable validation | a name the CLI does not know |
| job `env` | `modules/collector_job` variable validation | a job without `ADTECH_WAREHOUSE=bigquery`, a project and a location |
| DuckDB on Cloud Run | the CLI (`adtech/cli.py`) | any command with the DuckDB warehouse when `CLOUD_RUN_JOB` or `K_SERVICE` is set (exit 2) |
| datasets | the CLI, before the first write | a missing dataset, or one in another location than `ADTECH_BQ_LOCATION` (exit 2) |

The last two run in the container, so they also catch a job created by hand.

## What it describes

| File | Resources |
|---|---|
| `bigquery.tf` | One dataset per layer (`config`, `bronze`, `silver`, `gold`, `ops`); two representative tables: `bronze.meta_campaign_daily` (day-partitioned on `date`, clustered on `account_id, campaign_id`, partition filter required) and `ops.run_log` (partitioned on `run_date`, clustered on `collector, status`, 400-day partition expiration). Both ignore later schema changes: the writer adds new source columns as nullable, and an apply must not drop them. The other tables are created by the jobs on first write with the same layout rules |
| `storage.tf` | The raw-response bucket: uniform access, public access prevented, objects deleted after `raw_file_retention_days` |
| `secrets.tf` | Secret Manager containers only; versions (the tokens) are added outside Terraform so they never enter state |
| `iam.tf` | Three service accounts and their grants (below) |
| `main.tf`, `modules/collector_job` | One Cloud Run job per collector (all seven by default) plus `build-models`; Cloud Scheduler entries that start them with argument overrides; the cross-variable checks |
| `monitoring.tf` | A log-based metric and alert policy on the pipeline's ERROR events, an alert on failed Cloud Run executions (crashes, OOM kills and timeouts write no pipeline log line), an optional email channel and an optional billing budget |

Schedules follow `adtech/context.py` and `adtech/pipeline.py`: collectors at
07:00 and their retry run at 10:30 (not for `media_plan` and `fx_rates`, which
have no retry run), the build at 08:25 and 11:25, the watchdog (`adtech
health`) at 12:00, all in `var.time_zone`.

## Least privilege

| Principal | Grant | Scope |
|---|---|---|
| `adtech-collector` | `roles/bigquery.dataEditor` | `bronze` and `ops` datasets only |
| | `roles/bigquery.dataViewer` | `config` dataset |
| | `roles/bigquery.jobUser` | project (needed to run any query) |
| | `roles/secretmanager.secretAccessor` | each secret it uses, not the project |
| | `roles/storage.objectCreator` | the raw bucket: write once, no overwrite or delete |
| `adtech-transform` | `roles/bigquery.dataViewer` | `config`, `bronze` |
| | `roles/bigquery.dataEditor` | `silver`, `gold`, `ops` |
| | `roles/bigquery.jobUser` | project |
| `adtech-scheduler` | `roles/run.jobsExecutorWithOverrides` | each Cloud Run job, not the project |
| collector, transform | `roles/logging.logWriter` | project |

The scheduler sends argument overrides (`--mode retry`, `--only meta`), which
`roles/run.invoker` does not allow (it has `run.jobs.run` but not
`run.jobs.runWithOverrides`); `roles/run.jobsExecutorWithOverrides` is the
narrowest predefined role that has it, and it is granted per job. Dataset
grants use `google_bigquery_dataset_iam_member`, which must not be mixed with
`access` blocks on the same dataset.

## Validate (no credentials, nothing created)

```bash
cd infra/terraform
terraform fmt -check -recursive
terraform init -backend=false
terraform validate
```

CI runs the same three commands. Provider: `hashicorp/google ~> 8.12`
(lock file committed); Terraform `>= 1.6`.

## Deploy (requires a sandbox project and explicit approval)

Not run by this repository. In order:

1. Build and push the image (`Dockerfile` at the repository root) to Artifact Registry; set `collector_image`.
2. `cp environments/dev.tfvars.example environments/dev.tfvars` and fill it in (`*.tfvars` is git-ignored).
3. Configure a remote state backend (a GCS bucket with versioning) before anyone else applies.
4. `terraform plan -var-file=environments/dev.tfvars -out=dev.tfplan` and read the plan.
5. `terraform apply dev.tfplan`.
6. Add secret versions outside Terraform, for example:
   `printf '%s' "$TOKEN" | gcloud secrets versions add meta-access-token --data-file=-`
7. Seed the account registry once, as a person allowed to write `config`
   (Terraform has created the datasets; `adtech init-warehouse` is only for a
   dev project without this stack):
   `adtech seed-registry --warehouse bigquery --project <id>`
8. Run one job by hand before trusting the schedule:
   `gcloud run jobs execute collect-meta --region us-central1 --args=collect,--only,meta,--mode,retry,--json-logs`

`deletion_protection` is on for Cloud Run jobs and BigQuery tables when
`environment = "prod"` and off elsewhere, so a sandbox can be destroyed.

## What the image does today

The image runs the CLI in this repository with the `bigquery` extra installed.
Every job gets `ADTECH_WAREHOUSE=bigquery`, `ADTECH_BQ_PROJECT`,
`ADTECH_BQ_LOCATION` (`var.bigquery_location`) and `ADTECH_BQ_MAX_BYTES_BILLED`
(`var.max_bytes_billed`, 10 GiB by default, the cap per query job), plus
`ADTECH_CLOCK=system` and `TZ` so they run for the real date. The client uses
the job's service account through Application Default Credentials.

What the jobs do in BigQuery, and the grants it relies on:

| Job | Writes | Reads |
|---|---|---|
| `collect-*` | `bronze.<table>` (created on first write: day-partitioned on `date`, clustered on the account, partition filter required); `ops.load_bronze_<table>_<token>`, a load table of that write alone, dropped after it and set to expire after a day in case the job dies first; `ops.run_log` (load jobs, `WRITE_APPEND`) | `config.platform_accounts`, `ops.run_log` |
| `build-models` (`build`) | `silver.*`, `gold.*` and their `_stg_<table>_<token>` staging tables, one set per build, set to expire after a day in case the job dies first (CTAS, table updates, copy jobs, MERGE); `ops.build_log` | `config`, `bronze`, `silver`, `ops` |
| `build-models` (`health`) | nothing | `bronze`, `silver` and `gold` (table metadata, `INFORMATION_SCHEMA.PARTITIONS`, the newest date of a table that is not partitioned), `config`, `ops` |

These fit the grants below: the collector edits `bronze` and `ops` and reads
`config`; the transform account reads `config` and `bronze` and edits `silver`,
`gold` and `ops`; both run jobs with `roles/bigquery.jobUser`. Every job is
labelled `step` (`collector`, `build`, `watchdog`) and `model` (the collector or
model), which `sql/bigquery/monitoring/cost_by_step.sql` groups by. Before
writing, each command reads the metadata of the datasets it uses
(`bigquery.datasets.get`, part of both dataset roles). The
collectors still do not read `META_ACCESS_TOKEN` or `RAW_BUCKET`, so the secret
and the bucket are unused.

## Estimated monthly cost of the dev stack

List prices verified in December 2026 (us-central1 / US multi-region); free
tiers are per billing account or project as Google defines them.

| Item | Usage assumption | Estimate |
|---|---|---|
| Cloud Scheduler | 15 jobs (5 collectors x 2 schedules, 2 collectors x 1, 3 build/health); 3 free per billing account; $0.10 per job per 31 days | about $1.20 |
| Cloud Run jobs | 15 executions a day, each up to 5 min at 1 vCPU / 0.5 GiB: about 135,000 vCPU-s and 68,000 GiB-s a month, under the 240,000 vCPU-s and 450,000 GiB-s free tier | $0 |
| BigQuery | synthetic volumes stay inside 10 GiB storage and 1 TiB queried a month (free tier); on-demand list price beyond that is $6.25 per TiB | $0 |
| Secret Manager | 1-2 active versions, a few hundred accesses (6 versions and 10,000 accesses free) | $0 |
| Cloud Storage | raw files deleted after 30 days, well under 1 GiB at about $0.020 per GiB-month | under $0.05 |
| Cloud Logging | well under the 50 GiB per project free ingestion | $0 |
| Cloud Monitoring | two alert policies and one log-based metric; alerting pricing was not verified for this estimate | not estimated |

`monthly_budget_usd` (default 50) creates a billing budget with 50/90/100%
threshold emails when `billing_account` is set. The Billing Budgets API is
enabled by `main.tf`; when Terraform runs with user credentials, the provider
needs `user_project_override = true` and a `billing_project`.

## Cleanup

```bash
terraform destroy -var-file=environments/dev.tfvars
```

- Outside `prod`, deletion protection is off, so jobs and tables are destroyed with their data.
- APIs stay enabled (`disable_on_destroy = false`) because turning an API off can break other workloads in a shared project; disable them by hand if the project is dedicated.
- The image in Artifact Registry and the remote state bucket are not managed here; delete them by hand.
