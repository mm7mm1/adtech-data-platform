terraform {
  required_version = ">= 1.6.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 8.12"
    }
  }

  # State stays local in this reference. A team keeps it in a GCS bucket with versioning:
  # backend "gcs" { bucket = "<state-bucket>"  prefix = "adtech-data-platform/dev" }
}

provider "google" {
  project = var.project_id
  region  = var.region

  default_labels = {
    system      = "adtech-data-platform"
    environment = var.environment
    managed_by  = "terraform"
  }
}
