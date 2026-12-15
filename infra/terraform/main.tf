locals {
  protected = var.environment == "prod"
  layers    = ["config", "bronze", "silver", "gold", "ops"]
  # Run on the real date in the scheduler's time zone (without it the CLI uses the demo calendar),
  # against the BigQuery datasets below instead of a DuckDB file that dies with the container.
  job_env = {
    ADTECH_CLOCK               = "system"
    TZ                         = var.time_zone
    ADTECH_WAREHOUSE           = "bigquery"
    ADTECH_BQ_PROJECT          = var.project_id
    ADTECH_BQ_LOCATION         = var.bigquery_location
    ADTECH_BQ_MAX_BYTES_BILLED = tostring(var.max_bytes_billed)
  }

  # The scheduler starts every collector at 07:00 and its retry run at 10:30 (adtech/context.py).
  schedules = {
    normal = { cron = "0 7 * * *", args = ["collect", "--mode", "normal"] }
    retry  = { cron = "30 10 * * *", args = ["collect", "--mode", "retry"] }
  }

  # The multi-region that holds a region, for the location check below.
  region_geography = startswith(var.region, "us-") ? "US" : startswith(var.region, "europe-") ? "EU" : var.region
  missing_secrets  = setsubtract(toset(flatten([for c in var.collectors : values(c.secrets)])), var.secrets)
}

# Checks that span variables, evaluated at plan time before anything is created.
resource "terraform_data" "deployment_checks" {
  input = {
    region   = var.region
    location = var.bigquery_location
  }

  lifecycle {
    precondition {
      # The jobs query the datasets from var.region; keeping both in one geography keeps the data
      # where it is meant to reside and the CLI's location check (check_datasets) consistent.
      condition     = var.bigquery_location == local.region_geography || var.bigquery_location == var.region
      error_message = "bigquery_location ${var.bigquery_location} does not hold region ${var.region}: use ${local.region_geography} or ${var.region}."
    }
    precondition {
      condition     = length(local.missing_secrets) == 0
      error_message = "collectors reference secrets that var.secrets does not create: ${join(", ", local.missing_secrets)}."
    }
  }
}

resource "google_project_service" "apis" {
  for_each = toset([
    "bigquery.googleapis.com",
    "run.googleapis.com",
    "cloudscheduler.googleapis.com",
    "secretmanager.googleapis.com",
    "monitoring.googleapis.com",
    "logging.googleapis.com",
    "iam.googleapis.com",
    "storage.googleapis.com",
    "billingbudgets.googleapis.com",
  ])
  service = each.value
  # Turning an API off on destroy could break other things in a shared project.
  disable_on_destroy = false
}

module "collector" {
  source   = "./modules/collector_job"
  for_each = var.collectors

  name                  = "collect-${replace(each.key, "_", "-")}"
  collector             = each.key
  project_id            = var.project_id
  region                = var.region
  image                 = var.collector_image
  service_account_email = google_service_account.collector.email
  invoker_email         = google_service_account.scheduler.email
  secrets               = { for env, id in each.value.secrets : env => google_secret_manager_secret.platform[id].secret_id }
  timeout               = each.value.timeout
  max_retries           = each.value.max_retries
  schedules             = each.value.retry ? local.schedules : { normal = local.schedules.normal }
  time_zone             = var.time_zone
  deletion_protection   = local.protected
  env = merge(local.job_env, {
    RAW_BUCKET = google_storage_bucket.raw.name
  })

  depends_on = [
    google_project_service.apis,
    google_secret_manager_secret_iam_member.collector,
    google_bigquery_dataset_iam_member.grant,
    terraform_data.deployment_checks,
  ]
}

# Silver and gold after the morning run and after the retry run; the watchdog after both.
module "transform" {
  source = "./modules/collector_job"

  name                  = "build-models"
  collector             = "transform"
  project_id            = var.project_id
  region                = var.region
  image                 = var.collector_image
  service_account_email = google_service_account.transform.email
  invoker_email         = google_service_account.scheduler.email
  timeout               = "1800s"
  max_retries           = 0
  time_zone             = var.time_zone
  deletion_protection   = local.protected
  env                   = local.job_env
  schedules = {
    morning = { cron = "25 8 * * *", args = ["build"] }
    retry   = { cron = "25 11 * * *", args = ["build"] }
    health  = { cron = "0 12 * * *", args = ["health"] }
  }

  depends_on = [google_project_service.apis, google_bigquery_dataset_iam_member.grant, terraform_data.deployment_checks]
}
