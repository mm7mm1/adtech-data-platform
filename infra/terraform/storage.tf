# Report files as downloaded (DV360 and CM360 CSVs), kept for a month for debugging a parser.
resource "google_storage_bucket" "raw" {
  name                        = "${var.project_id}-adtech-raw-${var.environment}"
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = !local.protected

  lifecycle_rule {
    condition {
      age = var.raw_file_retention_days
    }
    action {
      type = "Delete"
    }
  }

  depends_on = [google_project_service.apis]
}
