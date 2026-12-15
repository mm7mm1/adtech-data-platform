variable "name" {
  description = "Cloud Run job name."
  type        = string
}

variable "collector" {
  description = "What the job runs: a collector name passed as --only, or transform."
  type        = string
}

variable "project_id" {
  type = string
}

variable "region" {
  type = string
}

variable "image" {
  type = string
}

variable "service_account_email" {
  description = "Identity the job runs as."
  type        = string
}

variable "invoker_email" {
  description = "Identity Cloud Scheduler calls the Cloud Run Admin API with."
  type        = string
}

variable "secrets" {
  description = "Environment variable -> Secret Manager secret id, resolved at execution start."
  type        = map(string)
  default     = {}
}

variable "env" {
  description = "Plain environment variables. Must point the job at BigQuery: a DuckDB file dies with the execution."
  type        = map(string)

  validation {
    condition = (
      lookup(var.env, "ADTECH_WAREHOUSE", "") == "bigquery"
      && lookup(var.env, "ADTECH_BQ_PROJECT", "") != ""
      && lookup(var.env, "ADTECH_BQ_LOCATION", "") != ""
    )
    error_message = "env must set ADTECH_WAREHOUSE=bigquery, ADTECH_BQ_PROJECT and ADTECH_BQ_LOCATION: a Cloud Run job's file system does not outlive the execution, so a DuckDB warehouse would start empty every run (the CLI refuses it too)."
  }
}

variable "schedules" {
  description = "Scheduler entries: name -> cron and the container args that run overrides."
  type = map(object({
    cron = string
    args = list(string)
  }))
}

variable "time_zone" {
  type = string
}

variable "timeout" {
  description = "Task timeout. The retry budget in adtech/errors.py stays well below it."
  type        = string
  default     = "1800s"
}

variable "max_retries" {
  description = "Task retries by Cloud Run. 0: the pipeline retries per account, and a retry run follows at 10:30."
  type        = number
  default     = 0
}

variable "deletion_protection" {
  type    = bool
  default = false
}
