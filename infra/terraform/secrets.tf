# Secret containers only. Values never pass through Terraform, so they never land in state:
#   printf '%s' "$TOKEN" | gcloud secrets versions add meta-access-token --data-file=-
# The job reads a secret as an environment variable resolved when the execution starts.
resource "google_secret_manager_secret" "platform" {
  for_each  = var.secrets
  secret_id = each.value

  replication {
    auto {}
  }

  depends_on = [google_project_service.apis]
}
