# One Cloud Run job and the Cloud Scheduler entries that start it with different arguments.
resource "google_cloud_run_v2_job" "this" {
  name                = var.name
  location            = var.region
  deletion_protection = var.deletion_protection

  template {
    # One task: the collector loops over accounts itself, so a single execution owns the table's
    # write and no two transactions on the same table can collide.
    task_count = 1

    template {
      service_account = var.service_account_email
      timeout         = var.timeout
      max_retries     = var.max_retries

      containers {
        image = var.image
        # The default a manual `gcloud run jobs execute` runs; the scheduler overrides it per entry.
        args = var.collector == "transform" ? ["build", "--json-logs"] : ["collect", "--only", var.collector, "--json-logs"]

        resources {
          limits = {
            cpu    = "1"
            memory = "512Mi"
          }
        }

        dynamic "env" {
          for_each = var.env
          content {
            name  = env.key
            value = env.value
          }
        }

        dynamic "env" {
          for_each = var.secrets
          content {
            name = env.key
            value_source {
              secret_key_ref {
                secret  = env.value
                version = "latest"
              }
            }
          }
        }
      }
    }
  }
}

# The Admin API's jobs.run with container overrides needs run.jobs.runWithOverrides; the
# narrowest predefined role that has it is Jobs Executor With Overrides, granted on this job only.
resource "google_cloud_run_v2_job_iam_member" "scheduler" {
  name     = google_cloud_run_v2_job.this.name
  location = var.region
  role     = "roles/run.jobsExecutorWithOverrides"
  member   = "serviceAccount:${var.invoker_email}"
}

resource "google_cloud_scheduler_job" "run" {
  for_each = var.schedules

  name        = "${var.name}-${each.key}"
  region      = var.region
  schedule    = each.value.cron
  time_zone   = var.time_zone
  description = "Starts ${var.name} (${each.key})"
  # A failed start is retried by the scheduler; a failed run is not: the pipeline's own retry
  # run and the watchdog's missed-run check cover that.
  retry_config {
    retry_count = 1
  }

  http_target {
    http_method = "POST"
    uri         = "https://run.googleapis.com/v2/projects/${var.project_id}/locations/${var.region}/jobs/${google_cloud_run_v2_job.this.name}:run"
    body = base64encode(jsonencode({
      overrides = {
        containerOverrides = [{
          args = var.collector == "transform" ? concat(each.value.args, ["--json-logs"]) : concat(each.value.args, ["--only", var.collector, "--json-logs"])
        }]
      }
    }))
    headers = {
      "Content-Type" = "application/json"
    }

    # A Google API endpoint takes an OAuth token; OIDC tokens are for Cloud Run services.
    oauth_token {
      service_account_email = var.invoker_email
    }
  }

  depends_on = [google_cloud_run_v2_job_iam_member.scheduler]
}
