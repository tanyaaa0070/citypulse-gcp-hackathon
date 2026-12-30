# CityPulse — Real-Time Mobility Intelligence & BigQuery Analytics Platform

**Day 09 | Google Cloud Data Engineering Hackathon | Team A**  
**Live GCP Project:** `single-bindery-467212-e3` (`us-central1` / BigQuery `US`) | **Batch ID:** `BATCH-20261230-001`  
**Synthetic Data Only:** `true` | **No Real PII:** `true` | **Live GCP Services:** **8 / 8** | **Failure Drills:** **6 / 6 PASS** | **Analytical Queries:** **10 / 8**

---

## Team A — Roles & Ownership

| Student Name | HCL ID | College ID | Role (PDF Day 09) |
| --- | --- | --- | --- |
| **CVV ANAND** | `HCLTFP2297504` | `23BTRCL176` | Cloud Storage landing, data contracts and IAM design |
| **Vempalli Jabivulla** | `HCLTFP2316135` | `23BTRCL237` | Pub/Sub ingestion, event validation and Dataflow/Beam |
| **Mukkamalla Lokeshwar Reddy** | `HCLTFP2283087` | `23BTRCL217` | BigQuery warehouse, SQL transformations, `MERGE` and trip lifecycle |
| **Tanya Singh** | `HCLTFP2268483` | `23BTRCL087` | Reconciliation, analytics, monitoring, orchestration, failure drills and integration |

---

## Architecture

```mermaid
flowchart LR
  subgraph Sources["Synthetic Mobility Sources"]
    CSV["Batch CSVs\ntrips, payments, vehicles,\ndrivers, service_incidents"]
    STR["Event Streams\ngps_events.json,\nstream_events.json"]
  end
  subgraph Landing["Mission A: Cloud Storage"]
    RAW["citypulse-raw\nversioning + Hive partitioning\n+ SHA-256 manifest"]
    Q["citypulse-quarantine\nReason codes"]
  end
  subgraph Stream["Mission B: Pub/Sub + Dataflow"]
    PS["Pub/Sub Topics\ntrip / gps / payment"]
    DLQ["citypulse-gps-dlq\n5 retries + backoff"]
    DF["Dataflow Streaming Job\ncitypulse-gps-stream\n5-min window + lateness"]
  end
  subgraph BQ["Missions C–F: BigQuery"]
    BQR["citypulse_raw"]
    BQR2["citypulse_refined\nPartitioned + Clustered"]
    BQM["citypulse_mart\nReconciliation Gate -> Revenue Mart"]
  end
  subgraph Ops["Mission G: Ops & Governance"]
    WF["Cloud Workflows\ncitypulse-pipeline (SUCCEEDED)"]
    DFM["Dataform\ncitypulse-dataform / dev"]
    LOG["Cloud Logging\nINFO batch audit"]
    IAM["3 Least-Privilege SAs\n+ Secret Manager"]
  end
  CSV --> RAW
  STR --> PS
  PS --> DF
  DF -->|invalid| Q
  PS -->|poison| DLQ
  RAW --> BQR
  DF --> BQR2
  BQR --> BQR2
  BQR2 --> BQM
  WF --> BQM
  WF --> LOG
  DFM --> BQM
```

---

## Live GCP Services Deployed (`8 / 8`)

| # | GCP Service | Live Resource / Evidence | Screenshot |
| --- | --- | --- | --- |
| 1 | **Cloud Storage** | `gs://single-bindery-467212-e3-citypulse-raw/` (versioning enabled, all 7 datasets + SHA-256 manifest) & `gs://single-bindery-467212-e3-citypulse-quarantine/` | [`07`](screenshots/07_gcp_resources_buckets_pubsub_iam_secret.png), [`10`](screenshots/10_gcp_cloud_storage_all_files_live.png) |
| 2 | **Pub/Sub + DLQ** | Topics: `citypulse-gps-events`, `citypulse-trip-events`, `citypulse-payment-events`, `citypulse-gps-dlq`; Subscription: `citypulse-gps-sub` (ack=60s, max attempts=5, retry 10s–300s). Live publish/pull `ACK_STATUS: SUCCESS` | [`07`](screenshots/07_gcp_resources_buckets_pubsub_iam_secret.png), [`08`](screenshots/08_gcp_pubsub_live_and_iam_grants.png) |
| 3 | **Dataflow / Apache Beam** | Live streaming job `citypulse-gps-stream` (`JOB_ID: 2026-12-29_23_57_35-17669987923516375975`, `JOB_TYPE_STREAMING`, Pub/Sub → 5-min windowed GCS) + custom Beam pipeline [`gcp/dataflow_pipeline.py`](gcp/dataflow_pipeline.py) | [`13`](screenshots/13_gcp_dataflow_streaming_job_live.png) |
| 4 | **BigQuery** | Datasets: `citypulse_raw`, `citypulse_refined`, `citypulse_mart` — partitioned by `business_date`, clustered by `pickup_zone`, 5-min demand window, reconciliation & cost proof | [`01`](screenshots/01_bq_datasets_and_raw_tables.png)–[`06`](screenshots/06_bq_revenue_daily_trusted.png) |
| 5 | **Cloud Workflows** | `citypulse-pipeline` (`us-central1`) — **Execution `SUCCEEDED` in `1.04s`** (`rows_checked: 6`) | [`09`](screenshots/09_gcp_cloud_workflow_succeeded.png) |
| 6 | **Dataform** | Live repository `citypulse-dataform` & workspace `dev` (`us-central1`) + [`gcp/dataform/zone_demand_5min.sqlx`](gcp/dataform/zone_demand_5min.sqlx) | [`12`](screenshots/12_gcp_dataform_repo_and_workspace_live.png) |
| 7 | **Cloud Logging** | Live `INFO` log entry verified: `CityPulse pipeline checked batch BATCH-20261230-001` | [`11`](screenshots/11_gcp_cloud_logging_live.png) |
| 8 | **IAM & Secret Manager** | `citypulse-ingestion-sa`, `citypulse-processing-sa` (`dataEditor` on `citypulse_refined`), `citypulse-analytics-sa` (`dataViewer` on `citypulse_mart` only), secret `citypulse-payment-webhook-key` | [`07`](screenshots/07_gcp_resources_buckets_pubsub_iam_secret.png), [`08`](screenshots/08_gcp_pubsub_live_and_iam_grants.png) |

---

## Verified Scale, Reconciliation & Cost Results

- **Dataset Scale:** `25,000` trips | `55,867` GPS pings | `14,114` lifecycle stream events | `21,849` payments | `1,229` incidents | `600` vehicles | `750` drivers
- **Pipeline Quality Scorecard:** `114,982` accepted | `1,010` rejected/quarantined | `983` duplicates filtered | `1,364` late GPS (`>10 min`) | `8` impossible lifecycle sequences flagged
- **Live BigQuery Payment Reconciliation (`citypulse_mart.payment_reconciliation`):**
  - `PAID_RECONCILED`: **`20,978`** | `NO_FARE_EXPECTED`: `3,084` | `PARTIALLY_PAID`: `385` | `UNPAID`: `279` | `DUPLICATE_PAYMENT`: `137` (`0.63%`) | `OVERPAID`: `137` | Orphan payments: `75` (`0.34%`)
- **Live BigQuery Cost Optimization Proof (Mission G):**
  - Broad scan (`citypulse_refined.trips`): `25,000` rows | **`195.31 KB`** estimated
  - Partition + cluster filtered (`business_date = '2026-12-30' AND pickup_zone = 'ZONE_CENTRAL'`): **`1,475` rows (`94.1%` reduction)**
  - Daily trusted revenue mart scan (`citypulse_mart.revenue_daily_trusted`): `24` rows | **`1.05 KB`**
- **IAM Least-Privilege Verdict:** **`PASS_LEAST_PRIVILEGE`** (analytics can read approved marts, cannot modify raw tables)

---

## Failure-Injection & Recovery Drills (`6 / 6 PASSED`)

| Drill ID | Scenario | Status |
| --- | --- | --- |
| `DRILL-01` | Duplicate message replay (3x batch replay — 0 inflation) | **PASS** |
| `DRILL-02` | Out-of-order trip lifecycle events (stale event blocked) | **PASS** |
| `DRILL-03` | Late GPS event outside 10-min allowed lateness + window backfill | **PASS** |
| `DRILL-04` | Poison message (malformed JSON / invalid coordinates) isolated to DLQ | **PASS** |
| `DRILL-05` | Partial warehouse load recovery & idempotent mart rerun | **PASS** |
| `DRILL-06` | Payment mismatch (`23.08%` orphan > `2%` threshold) blocks trusted revenue mart | **PASS** |

Full evidence JSON: [`reports/failure_drills_evidence.json`](reports/failure_drills_evidence.json) | Full report & screenshot gallery: [`reports/EVIDENCE_REPORT.md`](reports/EVIDENCE_REPORT.md)

---

## Repository Structure

| Path | Description |
| --- | --- |
| [`reports/EVIDENCE_REPORT.md`](reports/EVIDENCE_REPORT.md) | Complete acceptance report with all **13 embedded live GCP screenshots** |
| [`reports/analytics_outputs.json`](reports/analytics_outputs.json) | All **10** analytical query outputs, IAM check & cost comparison |
| [`reports/failure_drills_evidence.json`](reports/failure_drills_evidence.json) | Automated evidence for all **6/6** failure-injection drills |
| [`screenshots/`](screenshots/) | Ordered live GCP verification screenshots (`01`–`13`) |
| [`contracts/`](contracts/) | JSON Schema data contracts (GPS, trip lifecycle, payment) |
| [`sql/bigquery/`](sql/bigquery/) | BigQuery DDL, parameterized `MERGE` lifecycle, geospatial & cost SQL |
| [`gcp/dataflow_pipeline.py`](gcp/dataflow_pipeline.py) | Apache Beam / Dataflow streaming pipeline (5-min window, DLQ) |
| [`gcp/dataform/zone_demand_5min.sqlx`](gcp/dataform/zone_demand_5min.sqlx) | Dataform incremental model with assertions |
| [`gcp/workflows/pipeline_workflow.yaml`](gcp/workflows/pipeline_workflow.yaml) | Cloud Workflows orchestration with reconciliation gate |
| [`gcp/terraform/main.tf`](gcp/terraform/main.tf) | Terraform IaC (GCS, Pub/Sub + DLQ, BigQuery, IAM SAs, Secret Manager) |
| [`src/`](src/) | Reproducible local simulation (`generate_data.mjs`, `run_pipeline.mjs`, `run_analytics.mjs`, `run_failure_drills.mjs`, `build_report.mjs`) |
| [`data_lake/manifests/`](data_lake/manifests/) | SHA-256 raw landing manifest |
| [`data_lake/quarantine/`](data_lake/quarantine/) | Sample quarantined invalid events with reason codes |

---

## Data Lineage & DLQ Policy

- **KPI Lineage:** `mart_revenue_daily_trusted.net_revenue` → `mart_payment_reconciliation` → `refined_trips` + `refined_payments` → `raw_trips` (`trip_id`, `batch_id`) + `raw_payments` (`payment_id`, `transaction_reference`) → `gs://single-bindery-467212-e3-citypulse-raw/...` (recorded in SHA-256 manifest)
- **Pub/Sub Ack / Retry / DLQ Policy:** 60s ack deadline, exponential backoff (`10s`–`300s`), max 5 delivery attempts, non-retryable contract violations routed to `citypulse-gps-dlq` and `rejected_events` with reason codes.

---

## Reproduce Locally (Zero External Dependencies)

```bash
npm run all
```
Requires Node.js >= 22.5 (uses built-in `node:sqlite`). Generates synthetic data at full target scale, executes ingestion/streaming/warehouse simulation, runs all 10 analytics queries, executes all 6 failure drills, and rebuilds `reports/EVIDENCE_REPORT.md`.

## GCP Teardown (Post-Demo Cleanup)

```bash
export PROJECT_ID="single-bindery-467212-e3"
gcloud dataflow jobs cancel 2026-12-29_23_57_35-17669987923516375975 --region=us-central1
gcloud workflows delete citypulse-pipeline --location=us-central1 --quiet
gcloud pubsub subscriptions delete citypulse-gps-sub --quiet
for t in citypulse-gps-events citypulse-trip-events citypulse-payment-events citypulse-gps-dlq; do gcloud pubsub topics delete $t --quiet; done
gcloud storage rm --recursive gs://${PROJECT_ID}-citypulse-raw gs://${PROJECT_ID}-citypulse-quarantine
gcloud secrets delete citypulse-payment-webhook-key --quiet
```
