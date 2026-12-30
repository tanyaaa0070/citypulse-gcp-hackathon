# CityPulse — Real-Time Mobility Intelligence & BigQuery Analytics Platform
**Day 09 | Google Cloud Data Engineering Hackathon**

Complete end-to-end solution implementing **all mandatory missions (A–G)**, **all 6 failure-injection & recovery drills**, **10 analytical outputs**, and **production GCP deployment artifacts** (BigQuery SQL, Dataflow/Apache Beam, Dataform SQLX, Cloud Workflows, Terraform IaC, JSON Data Contracts).

> **Zero external dependencies required to run locally.** Uses built-in Node.js v24 + `node:sqlite` for a fast, reproducible full-scale simulation (**25,000 trips**, **55,000+ GPS pings**, **15,000+ lifecycle stream events**).

## Architecture

```mermaid
flowchart LR
  subgraph Sources["Synthetic Mobility Sources"]
    CSV["Batch CSVs\ntrips, payments, vehicles,\ndrivers, incidents"]
    STR["Event Streams\ngps_events.json,\nstream_events.json"]
  end
  subgraph Landing["Mission A: GCS Landing"]
    RAW["raw/\nsource/ingestion_date/batch_id\n+ SHA-256 manifest"]
    Q["quarantine/\nReason codes"]
  end
  subgraph Stream["Mission B: Pub/Sub + Dataflow"]
    PS["Pub/Sub Topics\ntrip / gps / payment"]
    DLQ["Dead-Letter Topic"]
    WIN["5-min Event-Time Window\n+ 10-min Allowed Lateness\n+ Deduplication"]
  end
  subgraph BQ["Mission C–F: BigQuery / Local SQLite"]
    BQR["citypulse_raw"]
    BQR2["citypulse_refined\nTrip Lifecycle MERGE"]
    BQM["citypulse_mart\nReconciliation Gate -> Revenue Mart"]
  end
  CSV --> RAW
  STR --> PS
  PS --> WIN
  WIN -->|invalid| Q
  WIN -->|poison| DLQ
  RAW --> BQR
  WIN --> BQR2
  BQR --> BQR2
  BQR2 --> BQM
```

## Quick Start (Run Everything End-to-End)

```bash
cd e:/GCP/citypulse_platform
npm run all
```

Individual commands:
- `npm run generate` — generates 25,000 synthetic trips, 55,000+ GPS pings, 15,000+ stream events, payments, vehicles, drivers, incidents + SHA-256 landing manifest.
- `npm run pipeline` — validates contracts, simulates Pub/Sub + DLQ + 5-min event-time windows, loads raw/refined/mart layers, reconstructs trip lifecycles, reconciles payments, and gates trusted revenue mart publication.
- `npm run analytics` — runs all 10 analytical queries, cost scan comparison, and IAM least-privilege verification.
- `npm run drills` — runs all 6 mandatory failure-injection & recovery drills and writes evidence JSON.
- Output report: `reports/EVIDENCE_REPORT.md`

## Repository Structure

| Path | Description |
| --- | --- |
| `contracts/` | JSON Schema data contracts for GPS, trip, and payment events (Mission A) |
| `src/generate_data.mjs` | Deterministic synthetic dataset generator at full target scale |
| `src/lib/validators.mjs` | Contract validation, windowing, and state-rank helpers |
| `src/lib/warehouse.mjs` | Raw, refined, mart, quarantine, DLQ, and audit schema (`node:sqlite`) |
| `src/run_pipeline.mjs` | End-to-end batch + streaming simulation, lifecycle & reconciliation gating |
| `src/run_analytics.mjs` | 10 analytical SQL queries + IAM simulation + partition cost comparison |
| `src/run_failure_drills.mjs` | Automated execution of all 6 failure-injection & recovery drills |
| `src/build_report.mjs` | Generates `reports/EVIDENCE_REPORT.md` |
| `sql/bigquery/` | Production BigQuery DDL, parameterized `MERGE`, geospatial & cost SQL |
| `gcp/dataflow_pipeline.py` | Apache Beam / Dataflow streaming pipeline with 5-min windows & DLQ |
| `gcp/dataform/zone_demand_5min.sqlx` | Dataform incremental model with uniqueness & row assertions |
| `gcp/workflows/pipeline_workflow.yaml` | Cloud Workflows orchestration with reconciliation gate |
| `gcp/terraform/main.tf` | Terraform IaC (GCS, Pub/Sub+DLQ, BigQuery, IAM SAs, Secret Manager) |
| `reports/EVIDENCE_REPORT.md` | Auto-generated hackathon acceptance evidence report |

## Data Lineage (KPI Traceability)
`mart_revenue_daily_trusted.net_revenue` → `mart_payment_reconciliation` → `refined_trips` + `refined_payments` → `raw_trips` (`trip_id`, `batch_id`) + `raw_payments` (`payment_id`, `transaction_reference`) → `gs://citypulse-raw-landing/...` (recorded in `data_lake/manifests/manifest_BATCH-20261230-001.json` with SHA-256 checksum).

## Acknowledgement, Retry & DLQ Policy
- At-least-once delivery with 60s ack deadline.
- Exponential backoff retry (`10s` to `300s`) up to 5 attempts.
- Non-retryable contract violations (malformed JSON, invalid coordinates, unsupported schema version) routed immediately to `citypulse-gps-dlq` and `rejected_events` with reason codes for controlled inspection and replay.
