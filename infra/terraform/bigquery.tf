resource "google_bigquery_dataset" "layer" {
  for_each = toset(local.layers)

  dataset_id    = each.value
  location      = var.bigquery_location
  description   = "adtech-data-platform ${each.value} layer"
  friendly_name = each.value
  # Access is granted per dataset in iam.tf with google_bigquery_dataset_iam_member, never with
  # `access` blocks here: the two fight over the same policy.
  delete_contents_on_destroy = !local.protected

  depends_on = [google_project_service.apis]
}

# One representative bronze table; the others follow it (sql/bigquery/ddl.sql).
resource "google_bigquery_table" "meta_campaign_daily" {
  dataset_id          = google_bigquery_dataset.layer["bronze"].dataset_id
  table_id            = "meta_campaign_daily"
  description         = "Meta campaign delivery per day; the last 3 days are rewritten every run."
  deletion_protection = local.protected

  time_partitioning {
    type  = "DAY"
    field = "date"
  }
  require_partition_filter = true
  clustering               = ["account_id", "campaign_id"]

  # The writer adds a source's new columns as NULLABLE (adtech/warehouse.py added_columns); an
  # apply must not undo them. Other schema changes go through docs/operations.md, "Changing a
  # bronze schema".
  lifecycle {
    ignore_changes = [schema]
  }

  schema = jsonencode([
    { name = "date", type = "DATE", mode = "REQUIRED" },
    { name = "account_id", type = "STRING", mode = "REQUIRED" },
    { name = "campaign_id", type = "STRING", mode = "REQUIRED" },
    { name = "campaign_name", type = "STRING", mode = "NULLABLE" },
    { name = "currency", type = "STRING", mode = "REQUIRED" },
    { name = "impressions", type = "INTEGER", mode = "NULLABLE" },
    { name = "clicks", type = "INTEGER", mode = "NULLABLE" },
    { name = "spend", type = "NUMERIC", mode = "NULLABLE" },
    { name = "purchases", type = "INTEGER", mode = "NULLABLE" },
    { name = "_loaded_at", type = "TIMESTAMP", mode = "REQUIRED" },
  ])
}

resource "google_bigquery_table" "run_log" {
  dataset_id          = google_bigquery_dataset.layer["ops"].dataset_id
  table_id            = "run_log"
  description         = "One row per collector run and per account it touched (adtech/monitoring/runlog.py)."
  deletion_protection = local.protected

  time_partitioning {
    type          = "DAY"
    field         = "run_date"
    expiration_ms = 400 * 24 * 60 * 60 * 1000
  }
  clustering = ["collector", "status"]

  lifecycle {
    ignore_changes = [schema]
  }

  schema = jsonencode([
    { name = "run_id", type = "STRING", mode = "REQUIRED" },
    { name = "run_date", type = "DATE", mode = "REQUIRED" },
    { name = "collector", type = "STRING", mode = "REQUIRED" },
    { name = "mode", type = "STRING", mode = "REQUIRED" },
    { name = "account_id", type = "STRING", mode = "NULLABLE" },
    { name = "status", type = "STRING", mode = "REQUIRED" },
    { name = "failure_class", type = "STRING", mode = "NULLABLE" },
    { name = "error", type = "STRING", mode = "NULLABLE" },
    { name = "attempts", type = "INTEGER", mode = "NULLABLE" },
    { name = "rows", type = "INTEGER", mode = "NULLABLE" },
    { name = "duplicates_dropped", type = "INTEGER", mode = "NULLABLE" },
    { name = "drift", type = "STRING", mode = "NULLABLE" },
    { name = "window_start", type = "DATE", mode = "NULLABLE" },
    { name = "window_end", type = "DATE", mode = "NULLABLE" },
    { name = "_loaded_at", type = "TIMESTAMP", mode = "REQUIRED" },
  ])
}
