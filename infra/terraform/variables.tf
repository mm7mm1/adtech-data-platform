variable "project_id" {
  description = "Project to deploy into. Use a dedicated sandbox project: cleanup is terraform destroy."
  type        = string
}

variable "environment" {
  description = "dev, staging or prod. Outside prod, tables and jobs carry no deletion protection, so destroy works."
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be dev, staging or prod."
  }
}

variable "region" {
  description = "Region of the Cloud Run jobs, the scheduler and the bucket."
  type        = string
  default     = "us-central1"
}

variable "bigquery_location" {
  description = "Location of every dataset. Queries cannot join datasets in different locations."
  type        = string
  default     = "US"
}

variable "max_bytes_billed" {
  description = "Cap on the bytes one query job of the pipeline may bill; a query over it fails instead of running."
  type        = number
  default     = 10737418240 # 10 GiB
}

variable "collector_image" {
  description = "Container image with the adtech package, e.g. us-central1-docker.pkg.dev/<project>/adtech/adtech:<tag>."
  type        = string
}

variable "time_zone" {
  description = "Time zone of the schedules; the day boundary of the reports follows it."
  type        = string
  default     = "Europe/Warsaw"
}

variable "collectors" {
  description = <<-EOT
    Representative collector jobs. Production ran one deployable unit per source; this reference
    deploys two, one with a token secret (meta) and one on the job's own identity (dv360), to show
    both patterns without copying a module call per source.
  EOT
  type = map(object({
    secrets     = map(string) # env var -> secret id in var.secrets
    timeout     = optional(string, "1800s")
    max_retries = optional(number, 0)
  }))
  default = {
    meta  = { secrets = { META_ACCESS_TOKEN = "meta-access-token" } }
    dv360 = { secrets = {} }
  }
}

variable "secrets" {
  description = "Secret ids to create, without values: values are added with gcloud, never through Terraform state."
  type        = set(string)
  default     = ["meta-access-token", "google-ads-developer-token", "google-ads-refresh-token", "tiktok-access-token"]
}

variable "alert_email" {
  description = "Where alerts go. Empty creates the alert policy without a notification channel."
  type        = string
  default     = ""
}

variable "billing_account" {
  description = "Billing account id for the budget alert. Empty skips the budget."
  type        = string
  default     = ""
}

variable "monthly_budget_usd" {
  description = "Budget amount for the alert thresholds."
  type        = number
  default     = 50
}

variable "raw_file_retention_days" {
  description = "How long downloaded report files stay in the bucket. Bronze holds the parsed rows."
  type        = number
  default     = 30
}
