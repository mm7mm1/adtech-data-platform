# Three identities, each with the least it needs. No service account keys are created: jobs run
# as their service account. Nothing here deploys from CI; a deploy pipeline would authenticate
# through Workload Identity Federation rather than a key.

resource "google_service_account" "collector" {
  account_id   = "adtech-collector"
  display_name = "adtech collectors: read platform APIs, write bronze and the run log"
}

resource "google_service_account" "transform" {
  account_id   = "adtech-transform"
  display_name = "adtech models: read bronze, write silver and gold"
}

resource "google_service_account" "scheduler" {
  account_id   = "adtech-scheduler"
  display_name = "Cloud Scheduler: starts the jobs, nothing else"
}

# Running queries is a project-level permission; what a query may read or write is decided per
# dataset below.
resource "google_project_iam_member" "job_user" {
  for_each = {
    collector = google_service_account.collector.email
    transform = google_service_account.transform.email
  }
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${each.value}"
}

locals {
  dataset_grants = {
    "collector-config-viewer" = { sa = google_service_account.collector.email, dataset = "config", role = "roles/bigquery.dataViewer" }
    "collector-bronze-editor" = { sa = google_service_account.collector.email, dataset = "bronze", role = "roles/bigquery.dataEditor" }
    "collector-ops-editor"    = { sa = google_service_account.collector.email, dataset = "ops", role = "roles/bigquery.dataEditor" }
    "transform-config-viewer" = { sa = google_service_account.transform.email, dataset = "config", role = "roles/bigquery.dataViewer" }
    "transform-bronze-viewer" = { sa = google_service_account.transform.email, dataset = "bronze", role = "roles/bigquery.dataViewer" }
    "transform-silver-editor" = { sa = google_service_account.transform.email, dataset = "silver", role = "roles/bigquery.dataEditor" }
    "transform-gold-editor"   = { sa = google_service_account.transform.email, dataset = "gold", role = "roles/bigquery.dataEditor" }
    "transform-ops-editor"    = { sa = google_service_account.transform.email, dataset = "ops", role = "roles/bigquery.dataEditor" }
  }
}

resource "google_bigquery_dataset_iam_member" "grant" {
  for_each   = local.dataset_grants
  dataset_id = google_bigquery_dataset.layer[each.value.dataset].dataset_id
  role       = each.value.role
  member     = "serviceAccount:${each.value.sa}"
}

# Each collector reads only its own secrets; granted per secret, not on the project.
resource "google_secret_manager_secret_iam_member" "collector" {
  for_each  = toset(flatten([for c in var.collectors : values(c.secrets)]))
  secret_id = google_secret_manager_secret.platform[each.value].secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.collector.email}"
}

# Raw responses are meant to be written once under a run-specific name (the collectors do not
# archive them yet): create is enough, and a collector cannot overwrite or delete an archived file.
resource "google_storage_bucket_iam_member" "collector_raw" {
  bucket = google_storage_bucket.raw.name
  role   = "roles/storage.objectCreator"
  member = "serviceAccount:${google_service_account.collector.email}"
}

# Writing log entries and metrics is what every Cloud Run job needs to be observable.
resource "google_project_iam_member" "log_writer" {
  for_each = {
    collector = google_service_account.collector.email
    transform = google_service_account.transform.email
  }
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${each.value}"
}
