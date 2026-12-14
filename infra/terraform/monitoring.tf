# The pipeline never sends notifications itself. It writes structured ERROR lines with an `event`
# field (adtech/logging_setup.py); Cloud Logging turns them into a metric and an alert.

locals {
  alert_events = ["collector_failed", "accounts_skipped", "model_failed", "alert", "run_log_failed", "catch_up_exceeded"]
  alert_filter = join(" ", [
    "resource.type=\"cloud_run_job\"",
    "severity>=ERROR",
    "jsonPayload.event=(${join(" OR ", [for e in local.alert_events : "\"${e}\""])})",
  ])
}

resource "google_logging_metric" "pipeline_errors" {
  name   = "adtech/pipeline_errors"
  filter = local.alert_filter

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    labels {
      key        = "event"
      value_type = "STRING"
    }
    labels {
      key        = "failure_class"
      value_type = "STRING"
    }
  }

  label_extractors = {
    event         = "EXTRACT(jsonPayload.event)"
    failure_class = "EXTRACT(jsonPayload.failure_class)"
  }

  depends_on = [google_project_service.apis]
}

resource "google_monitoring_notification_channel" "email" {
  count        = var.alert_email == "" ? 0 : 1
  display_name = "adtech alerts"
  type         = "email"
  labels = {
    email_address = var.alert_email
  }
}

# One notification per matching log line, at most one per 5 minutes per policy.
resource "google_monitoring_alert_policy" "pipeline_errors" {
  display_name = "adtech: pipeline error"
  combiner     = "OR"

  conditions {
    display_name = "collector, model or watchdog ERROR"
    condition_matched_log {
      filter = local.alert_filter
      label_extractors = {
        event         = "EXTRACT(jsonPayload.event)"
        failure_class = "EXTRACT(jsonPayload.failure_class)"
        collector     = "EXTRACT(labels.collector)"
      }
    }
  }

  alert_strategy {
    notification_rate_limit {
      period = "300s"
    }
    auto_close = "86400s"
  }

  documentation {
    mime_type = "text/markdown"
    content   = "Runbooks by failure class: docs/operations.md in the adtech-data-platform repository."
  }

  notification_channels = [for c in google_monitoring_notification_channel.email : c.id]

  depends_on = [google_project_service.apis]
}

# The log alert sees only lines the pipeline wrote. A crash before logging starts, an
# out-of-memory kill, a timeout or an image that does not start writes none of them, and a
# broken image would silence the watchdog too. Cloud Run's own count of failed executions
# fires in all of those cases.
resource "google_monitoring_alert_policy" "failed_executions" {
  display_name = "adtech: Cloud Run job execution failed"
  combiner     = "OR"

  conditions {
    display_name = "a job execution ended as failed"
    condition_threshold {
      filter          = "resource.type = \"cloud_run_job\" AND metric.type = \"run.googleapis.com/job/completed_execution_count\" AND metric.labels.result = \"failed\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"
      aggregations {
        alignment_period     = "300s"
        per_series_aligner   = "ALIGN_DELTA"
        cross_series_reducer = "REDUCE_SUM"
        group_by_fields      = ["resource.label.job_name"]
      }
    }
  }

  alert_strategy {
    auto_close = "86400s"
  }

  documentation {
    mime_type = "text/markdown"
    content   = "Failed deployment and freshness runbooks: docs/operations.md in the adtech-data-platform repository."
  }

  notification_channels = [for c in google_monitoring_notification_channel.email : c.id]

  depends_on = [google_project_service.apis]
}

# Cost guard rail. Needs Billing Account Administrator or Costs Manager on the billing account.
data "google_project" "this" {
  project_id = var.project_id
}

resource "google_billing_budget" "monthly" {
  count           = var.billing_account == "" ? 0 : 1
  billing_account = var.billing_account
  display_name    = "adtech-data-platform ${var.environment}"

  budget_filter {
    projects = ["projects/${data.google_project.this.number}"]
  }

  amount {
    specified_amount {
      currency_code = "USD"
      units         = tostring(var.monthly_budget_usd)
    }
  }

  dynamic "threshold_rules" {
    for_each = [0.5, 0.9, 1.0]
    content {
      threshold_percent = threshold_rules.value
    }
  }
}
