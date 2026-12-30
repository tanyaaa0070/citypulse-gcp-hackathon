# CityPulse GCP Infrastructure as Code (Terraform - Advanced Extension G)
# Provisions: GCS landing/quarantine buckets with lifecycle, Pub/Sub + DLQ,
# BigQuery raw/refined/mart datasets, least-privilege IAM Service Accounts, Secret Manager.

terraform {
  required_version = ">= 1.5.0"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 5.30"
    }
  }
}

variable "project_id" {
  type        = string
  description = "GCP project ID for CityPulse deployment"
}

variable "region" {
  type    = string
  default = "us-central1"
}

provider "google" {
  project = var.project_id
  region  = var.region
}

# --- Cloud Storage Buckets (Mission A) ---
resource "google_storage_bucket" "raw_landing" {
  name                        = "${var.project_id}-citypulse-raw"
  location                    = var.region
  uniform_bucket_level_access = true
  versioning {
    enabled = true
  }
  lifecycle_rule {
    action {
      type          = "SetStorageClass"
      storage_class = "NEARLINE"
    }
    condition { age = 30 }
  }
  lifecycle_rule {
    action {
      type          = "SetStorageClass"
      storage_class = "COLDLINE"
    }
    condition { age = 90 }
  }
  lifecycle_rule {
    action { type = "Delete" }
    condition { age = 365 }
  }
}

resource "google_storage_bucket" "quarantine" {
  name                        = "${var.project_id}-citypulse-quarantine"
  location                    = var.region
  uniform_bucket_level_access = true
  lifecycle_rule {
    action { type = "Delete" }
    condition { age = 180 }
  }
}

# --- Pub/Sub Topics & Dead-Letter Queue (Mission B & Extension E) ---
resource "google_pubsub_topic" "gps_dlq" {
  name = "citypulse-gps-dlq"
}

resource "google_pubsub_topic" "gps_events" {
  name = "citypulse-gps-events"
}

resource "google_pubsub_topic" "trip_events" {
  name = "citypulse-trip-events"
}

resource "google_pubsub_topic" "payment_events" {
  name = "citypulse-payment-events"
}

resource "google_pubsub_subscription" "gps_sub" {
  name  = "citypulse-gps-sub"
  topic = google_pubsub_topic.gps_events.name
  ack_deadline_seconds = 60
  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.gps_dlq.id
    max_delivery_attempts = 5
  }
  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "300s"
  }
}

# --- BigQuery Datasets (Mission C) ---
resource "google_bigquery_dataset" "raw" {
  dataset_id = "citypulse_raw"
  location   = "US"
}

resource "google_bigquery_dataset" "refined" {
  dataset_id = "citypulse_refined"
  location   = "US"
}

resource "google_bigquery_dataset" "mart" {
  dataset_id = "citypulse_mart"
  location   = "US"
}

# --- Least-Privilege Service Accounts (Mission G) ---
resource "google_service_account" "ingestion_sa" {
  account_id   = "citypulse-ingestion-sa"
  display_name = "CityPulse Ingestion SA (GCS write + Pub/Sub publish)"
}

resource "google_service_account" "processing_sa" {
  account_id   = "citypulse-processing-sa"
  display_name = "CityPulse Processing SA (Dataflow + BigQuery raw/refined write)"
}

resource "google_service_account" "analytics_sa" {
  account_id   = "citypulse-analytics-sa"
  display_name = "CityPulse Analytics SA (Read-only on approved mart dataset)"
}

resource "google_bigquery_dataset_iam_member" "analytics_mart_viewer" {
  dataset_id = google_bigquery_dataset.mart.dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.analytics_sa.email}"
}

resource "google_bigquery_dataset_iam_member" "processing_refined_editor" {
  dataset_id = google_bigquery_dataset.refined.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.processing_sa.email}"
}

# --- Secret Manager placeholder (no secrets in source code) ---
resource "google_secret_manager_secret" "payment_webhook_key" {
  secret_id = "citypulse-payment-webhook-key"
  replication {
    auto {}
  }
}
