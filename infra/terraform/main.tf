locals {
  protected = var.environment == "prod"
  layers    = ["config", "bronze", "silver", "gold", "ops"]
  # Run on the real date in the scheduler's time zone; without it the CLI uses the demo calendar.
  clock_env = { ADTECH_CLOCK = "system", TZ = var.time_zone }

  # The scheduler starts every collector at 07:00 and its retry run at 10:30 (adtech/context.py).
  schedules = {
    normal = { cron = "0 7 * * *", args = ["collect", "--mode", "normal"] }
    retry  = { cron = "30 10 * * *", args = ["collect", "--mode", "retry"] }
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
  schedules             = local.schedules
  time_zone             = var.time_zone
  deletion_protection   = local.protected
  env = merge(local.clock_env, {
    RAW_BUCKET = google_storage_bucket.raw.name
  })

  depends_on = [google_project_service.apis, google_secret_manager_secret_iam_member.collector]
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
  env                   = local.clock_env
  schedules = {
    morning = { cron = "25 8 * * *", args = ["build"] }
    retry   = { cron = "25 11 * * *", args = ["build"] }
    health  = { cron = "0 12 * * *", args = ["health"] }
  }

  depends_on = [google_project_service.apis]
}
