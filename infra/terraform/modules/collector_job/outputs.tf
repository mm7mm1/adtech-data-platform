output "job_name" {
  value = google_cloud_run_v2_job.this.name
}

output "scheduler_jobs" {
  value = [for s in google_cloud_scheduler_job.run : s.name]
}
