output "datasets" {
  value = { for k, d in google_bigquery_dataset.layer : k => d.dataset_id }
}

output "service_accounts" {
  value = {
    collector = google_service_account.collector.email
    transform = google_service_account.transform.email
    scheduler = google_service_account.scheduler.email
  }
}

output "jobs" {
  value = merge(
    { for k, m in module.collector : k => m.job_name },
    { transform = module.transform.job_name },
  )
}

output "scheduler_jobs" {
  value = concat(flatten([for m in module.collector : m.scheduler_jobs]), module.transform.scheduler_jobs)
}

output "raw_bucket" {
  value = google_storage_bucket.raw.name
}
