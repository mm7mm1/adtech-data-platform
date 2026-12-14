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

  validation {
    condition     = can(regex("^[a-z]+-[a-z]+[0-9]+$", var.region))
    error_message = "region must be a Google Cloud region such as us-central1 or europe-west4, not a zone or a multi-region."
  }
}

variable "bigquery_location" {
  description = <<-EOT
    Location of every dataset, and the location the jobs run their BigQuery jobs in
    (ADTECH_BQ_LOCATION). US or EU (multi-regions), or a region. It must hold var.region: the US
    multi-region for a us-* region, EU for a europe-* region, otherwise the region itself.
  EOT
  type        = string
  default     = "US"

  validation {
    condition     = contains(["US", "EU"], var.bigquery_location) || can(regex("^[a-z]+-[a-z]+[0-9]+$", var.bigquery_location))
    error_message = "bigquery_location must be US, EU or a region such as europe-west4 (lower case)."
  }
}

variable "max_bytes_billed" {
  description = "Cap on the bytes one query job of the pipeline may bill; a query over it fails instead of running."
  type        = number
  default     = 10737418240 # 10 GiB

  validation {
    # BigQuery bills at least 10 MiB per table a query reads; a cap below that fails every query.
    condition     = var.max_bytes_billed >= 10485760 && var.max_bytes_billed <= 1099511627776
    error_message = "max_bytes_billed must be between 10 MiB (10485760) and 1 TiB (1099511627776)."
  }
}

variable "collector_image" {
  description = "Container image with the adtech package, e.g. us-central1-docker.pkg.dev/<project>/adtech/adtech:<tag>."
  type        = string

  validation {
    # A tag or a digest: a bare repository would run whatever :latest points at when the job starts.
    condition     = can(regex("^[a-z0-9.-]+(:[0-9]+)?/[^:@\\s]+(:[A-Za-z0-9_.-]+|@sha256:[0-9a-f]{64})$", var.collector_image))
    error_message = "collector_image must be a registry path with a tag or a sha256 digest, e.g. europe-west4-docker.pkg.dev/<project>/adtech/adtech:1.0.0."
  }
}

variable "time_zone" {
  description = "Time zone of the schedules; the day boundary of the reports follows it."
  type        = string
  default     = "Europe/Warsaw"

  validation {
    condition     = can(regex("^[A-Za-z_]+(/[A-Za-z0-9_+-]+)*$", var.time_zone))
    error_message = "time_zone must be an IANA time zone such as Europe/Warsaw."
  }
}

variable "collectors" {
  description = <<-EOT
    One Cloud Run job per collector, as production ran one deployable unit per source. Every
    collector is on by default: the model build reads all of their bronze tables and fails if one
    was never written. `retry` adds the 10:30 retry run; snapshots and reference data have none.
  EOT
  type = map(object({
    secrets     = optional(map(string), {}) # env var -> secret id in var.secrets
    retry       = optional(bool, true)
    timeout     = optional(string, "1800s")
    max_retries = optional(number, 0)
  }))
  default = {
    google_ads = { secrets = { GOOGLE_ADS_DEVELOPER_TOKEN = "google-ads-developer-token", GOOGLE_ADS_REFRESH_TOKEN = "google-ads-refresh-token" } }
    meta       = { secrets = { META_ACCESS_TOKEN = "meta-access-token" } }
    tiktok     = { secrets = { TIKTOK_ACCESS_TOKEN = "tiktok-access-token" } }
    dv360      = {}
    cm360      = {}
    media_plan = { retry = false }
    fx_rates   = { retry = false }
  }

  validation {
    condition = alltrue([
      for name in keys(var.collectors) : contains(["google_ads", "meta", "tiktok", "dv360", "cm360", "media_plan", "fx_rates"], name)
    ])
    error_message = "collectors keys must be collector names the CLI knows (adtech/collectors/registry.py): google_ads, meta, tiktok, dv360, cm360, media_plan, fx_rates."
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
