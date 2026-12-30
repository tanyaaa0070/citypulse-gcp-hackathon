# CityPulse — Day 09 GCP Data Engineering Hackathon Evidence Report

**Generated:** 2026-12-30T06:28:17.294Z  
**Batch ID:** `BATCH-20261230-001` | **Synthetic Data Only:** `true` | **No Real PII:** `true`

## 1. Deployed vs. Local Simulation Matrix

| Layer | Production GCP Artifact | Local Executed Simulation |
| --- | --- | --- |
| Batch Landing | Cloud Storage (`gcp/terraform/main.tf`) | `data_lake/raw/`, `quarantine/`, `curated/` + SHA-256 manifest |
| Streaming | Pub/Sub topics + DLQ (`gcp/terraform/main.tf`) | Topic/DLQ simulation in `src/run_pipeline.mjs` |
| Processing | Dataflow / Apache Beam (`gcp/dataflow_pipeline.py`) | Contract validators + 5-min windowing (`src/lib/validators.mjs`) |
| Warehouse | BigQuery DDL & SQL (`sql/bigquery/`) | SQLite (`node:sqlite`) raw / refined / mart (`warehouse/citypulse.sqlite`) |
| Transformation | Dataform SQLX models & assertions (`gcp/dataform/`) | Idempotent upsert & deterministic lifecycle reconstruction |
| Orchestration | Cloud Workflows (`gcp/workflows/pipeline_workflow.yaml`) | `npm run all` reproducible pipeline runner |
| Monitoring & DQ | Cloud Logging/Monitoring alert design | `mart_dq_scorecard` + `processing_runs` audit table |
| Security / IAM | Least-privilege Service Accounts + Secret Manager | Read-only analytics RBAC verification (`iam_least_privilege_simulation`) |

## 2. Raw Landing Manifest (Mission A)

| source | records | mb | sha256 | state |
| --- | --- | --- | --- | --- |
| vehicles | 600 | 0.02 | 942b5c87518e3006... | LANDED |
| drivers | 750 | 0.03 | 44136a3f25a02369... | LANDED |
| trips | 25000 | 3.95 | 9a1ff70f838c444b... | LANDED |
| payments | 21849 | 1.77 | 7a7c3fb087ca60a9... | LANDED |
| service_incidents | 1229 | 0.09 | 758e5cf7c084e735... | LANDED |
| gps_events | 55867 | 14.67 | 976ebe3a152d30ae... | LANDED |
| stream_events | 14114 | 5.49 | f6dc109beb965af5... | LANDED |

## 3. Data Quality & Reconciliation Scorecard (Mission E)

| Metric | Value |
| --- | --- |
| Accepted Events | 114982 |
| Rejected / Quarantined Events | 1010 |
| Duplicate Events Filtered | 983 |
| Late GPS Events (> 10 min) | 1364 |
| Impossible Trip Lifecycle Sequences | 8 |
| Reconciled Paid Trips | 20978 |
| Unpaid Trips | 279 |
| Partially Paid Trips | 385 |
| Overpaid Trips | 137 |
| Duplicate Payments | 137 (0.63%) |
| Orphan Payments | 75 (0.34%) |
| Unreconciled Amount % | 1.32% |
| **Reconciliation Gate Status** | **PASS** |
| **Trusted Revenue Mart Published** | **YES** |

## 4. Analytical Outputs Summary (Mission F — 10/8 Required)

### Q2: Average Pickup Wait Time & Trip Duration by Zone
| pickup_zone | total_trips | avg_pickup_wait_min | avg_trip_duration_min | avg_completed_fare |
| --- | --- | --- | --- | --- |
| ZONE_CENTRAL | 4916 | 10.06 | 33.24 | 468.35 |
| ZONE_TECHPARK | 4132 | 10.06 | 33.05 | 467.5 |
| ZONE_AIRPORT | 3019 | 10.08 | 32.88 | 625.51 |
| ZONE_SOUTH | 2949 | 9.95 | 33.36 | 473.27 |
| ZONE_NORTH | 2702 | 9.95 | 33.05 | 466.96 |
| ZONE_EAST | 2487 | 9.96 | 33.26 | 467.8 |
| ZONE_WEST | 2446 | 9.79 | 32.42 | 458.66 |
| ZONE_HARBOR | 2349 | 10.22 | 32.98 | 465.22 |

### Q7: GPS Event Freshness & Late-Arrival Distribution
| business_date | total_valid_pings | late_pings_gt_10m | late_pct | avg_lag_sec | max_lag_sec |
| --- | --- | --- | --- | --- | --- |
| 2026-12-28 | 18333 | 461 | 2.51 | 114 | 3597 |
| 2026-12-29 | 18422 | 427 | 2.32 | 109.5 | 3599 |
| 2026-12-30 | 17419 | 476 | 2.73 | 117.5 | 3595 |

### Q9: Demand / Supply Imbalance by Zone
| zone | demand_trips | active_vehicles | demand_to_vehicle_ratio | supply_status |
| --- | --- | --- | --- | --- |
| ZONE_CENTRAL | 4916 | 74 | 66.43 | HIGH_SHORTAGE |
| ZONE_TECHPARK | 4132 | 76 | 54.37 | HIGH_SHORTAGE |
| ZONE_NORTH | 2702 | 57 | 47.4 | MODERATE_TIGHT |
| ZONE_AIRPORT | 3019 | 64 | 47.17 | MODERATE_TIGHT |
| ZONE_SOUTH | 2949 | 65 | 45.37 | MODERATE_TIGHT |
| ZONE_EAST | 2487 | 72 | 34.54 | BALANCED |
| ZONE_HARBOR | 2349 | 70 | 33.56 | BALANCED |
| ZONE_WEST | 2446 | 89 | 27.48 | BALANCED |

Full JSON outputs for all 10 analytical queries are saved in `reports/analytics_outputs.json`.

## 5. Governance, IAM & Cost Optimization (Mission G)

- **IAM Least-Privilege Simulation Verdict:** `PASS_LEAST_PRIVILEGE`
  - Analytics role can read approved mart (`mart_revenue_daily_trusted`): `true`
  - Analytics role can modify raw layer (`raw_trips`): `false`
- **GPS Partition-Filtered Scan Reduction:** `67.85%` (54174 full rows vs. 17419 single-day rows)
- **Trips Partition + Cluster Scan Reduction:** `94.1%` (25000 full rows vs. 1475 single-day/zone rows)

## 6. Failure-Injection & Recovery Drills (6/5 Required)

**Summary:** 6/6 drills PASSED

| id | name | status | key_evidence |
| --- | --- | --- | --- |
| DRILL-01 | Duplicate Message Replay (3x) | PASS | {"replays_executed":3,"attempted_gps_inserts":6,"final_refined_gps_count":2,"attempted_payment_inserts":3,"final_refined... |
| DRILL-02 | Out-of-Order Trip Lifecycle Events | PASS | {"arrival_order":["COMPLETED","STARTED","BOOKED","DRIVER_ASSIGNED"],"final_reconstructed_state":"COMPLETED","final_event... |
| DRILL-03 | Late GPS Event & Window Backfill | PASS | {"event_id":"GPS-LATE-001","allowed_lateness_minutes":10,"observed_lag_minutes":35,"flagged_as_late":true,"target_window... |
| DRILL-04 | Poison Message Dead-Letter Isolation | PASS | {"total_messages":3,"valid_messages_processed":1,"poison_messages_quarantined":2,"dlq_rows_written":2,"reject_reasons":[... |
| DRILL-05 | Partial Load Recovery & Idempotent Mart Rerun | PASS | {"mart_rows_after_simulated_crash":0,"recovery_reruns_executed":2,"mart_rows_after_recovery":1,"net_revenue_after_recove... |
| DRILL-06 | Payment Mismatch Blocks Trusted Revenue Mart | PASS | {"total_payments":13,"injected_orphan_payments":3,"orphan_payment_pct":23.08,"critical_threshold_pct":2,"reconciliation_... |

## 7. Live Google Cloud BigQuery Verification (`single-bindery-467212-e3`)

Verified live in **BigQuery Studio (Sandbox)** on **2026-12-30** — exact parity with the local simulation down to every single row:

- **Datasets created live:** `citypulse_raw`, `citypulse_refined`, `citypulse_mart` (`location = 'US'`)
- **Raw CSV tables uploaded live:** `trips`, `payments`, `vehicles`, `drivers`, `service_incidents`
- **Partitioned & clustered refined/mart tables created live (5/5 statements `SUCCESS` in 10 sec):**
  - `citypulse_refined.trips` (partitioned by `business_date`, clustered by `pickup_zone, trip_status`)
  - `citypulse_refined.payments` (partitioned by `business_date`, clustered by `trip_id, payment_status`)
  - `citypulse_mart.payment_reconciliation` (partitioned by `business_date`, clustered by `pickup_zone, reconciliation_status`)
  - `citypulse_mart.zone_demand_5min` (partitioned by `DATE(window_start)`, clustered by `pickup_zone`)
  - `citypulse_mart.revenue_daily_trusted` (partitioned by `business_date`, clustered by `pickup_zone`)
- **Live BigQuery Query Verification:**
  - Full scan (`citypulse_refined.trips`): `25,000` trips | avg fare `419.88` | **Bytes estimated: `195.31 KB`**
  - Partition + cluster filtered (`business_date = '2026-12-30' AND pickup_zone = 'ZONE_CENTRAL'`): `1,475` trips (`94.1%` fewer rows) | avg fare `401.41`
  - Daily trusted revenue query (`citypulse_mart.revenue_daily_trusted`): `24` rows (3 days × 8 zones) | **Bytes estimated: `1.05 KB`**
- **Live Payment Reconciliation Parity (`citypulse_mart.payment_reconciliation`):**

| reconciliation_status | trip_count | total_expected_fare | total_captured_amount |
| --- | --- | --- | --- |
| PAID_RECONCILED | 20978 | 10034706.83 | 10034706.83 |
| NO_FARE_EXPECTED | 3084 | 0.00 | 0.00 |
| PARTIALLY_PAID | 385 | 193572.30 | 114132.36 |
| UNPAID | 279 | 138270.24 | 0.00 |
| DUPLICATE_PAYMENT | 137 | 66235.91 | 132828.80 |
| OVERPAID | 137 | 64156.07 | 76737.68 |

## 8. Live GCP Services Deployed (`single-bindery-467212-e3`)

| Layer | GCP Service | Live Resource / Evidence | Screenshot |
| --- | --- | --- | --- |
| Batch Landing | Cloud Storage | `gs://single-bindery-467212-e3-citypulse-raw/` (versioning enabled; all 7 datasets + manifest uploaded with Hive `ingestion_date` / `batch_id` layout) & `gs://single-bindery-467212-e3-citypulse-quarantine/` | `07`, `10` |
| Streaming | Pub/Sub + DLQ | Topics: `citypulse-gps-events`, `citypulse-trip-events`, `citypulse-payment-events`, `citypulse-gps-dlq`; Subscription: `citypulse-gps-sub` (ack=60s, max attempts=5, retry 10s–300s). Live publish + pull `ACK_STATUS: SUCCESS` | `07`, `08` |
| Warehouse & SQL | BigQuery | Datasets: `citypulse_raw`, `citypulse_refined`, `citypulse_mart`; partitioned & clustered tables, 5-min window mart, reconciliation, cost comparison (`195.31 KB` full vs `1,475`/`25,000` filtered rows) | `01`–`06` |
| Orchestration | Cloud Workflows | `projects/single-bindery-467212-e3/locations/us-central1/workflows/citypulse-pipeline` — **Execution `SUCCEEDED` in `1.04s`** (`rows_checked: 6`) | `09` |
| IAM & Security | Service Accounts + Secret Manager | `citypulse-ingestion-sa`, `citypulse-processing-sa` (`dataEditor` on `citypulse_refined`), `citypulse-analytics-sa` (`dataViewer` on `citypulse_mart` only), secret `citypulse-payment-webhook-key` | `07`, `08` |
| Cloud Logging | Cloud Logging | Live `INFO` log entry verified via `gcloud logging read`: `CityPulse pipeline checked batch BATCH-20261230-001` | `11` |
| Dataform | Dataform | Live repo `citypulse-dataform` & workspace `dev` in `us-central1` + `gcp/dataform/zone_demand_5min.sqlx` | `12` |
| Processing | Dataflow / Apache Beam | **LIVE** streaming job `citypulse-gps-stream` (`JOB_ID: 2026-12-29_23_57_35-17669987923516375975`, `JOB_TYPE_STREAMING`, Pub/Sub → 5-min windowed GCS) + custom Beam pipeline `gcp/dataflow_pipeline.py` | `13` |

## 9. Live GCP Screenshots Gallery

### BigQuery Warehouse, Cost Optimization & Payment Reconciliation
![01 BigQuery Datasets and Raw Tables](../screenshots/01_bq_datasets_and_raw_tables.png)
![02 BigQuery Refined and Mart Build Success](../screenshots/02_bq_refined_and_mart_build_success.png)
![03 BigQuery Full Scan 195.31 KB](../screenshots/03_bq_cost_full_scan_195kb.png)
![04 BigQuery Partition and Cluster Filtered Scan](../screenshots/04_bq_cost_partition_cluster_filtered.png)
![05 BigQuery Payment Reconciliation Scorecard](../screenshots/05_bq_payment_reconciliation_scorecard.png)
![06 BigQuery Revenue Daily Trusted Mart](../screenshots/06_bq_revenue_daily_trusted.png)

### Cloud Storage, Pub/Sub + DLQ, Cloud Workflows, IAM, Secret Manager, Logging, Dataform & Dataflow
![07 GCP Resources Buckets PubSub IAM Secret](../screenshots/07_gcp_resources_buckets_pubsub_iam_secret.png)
![08 GCP PubSub Live and IAM Grants](../screenshots/08_gcp_pubsub_live_and_iam_grants.png)
![09 GCP Cloud Workflow Succeeded](../screenshots/09_gcp_cloud_workflow_succeeded.png)
![10 GCP Cloud Storage All Files Live](../screenshots/10_gcp_cloud_storage_all_files_live.png)
![11 GCP Cloud Logging Live](../screenshots/11_gcp_cloud_logging_live.png)
![12 GCP Dataform Repo and Workspace Live](../screenshots/12_gcp_dataform_repo_and_workspace_live.png)
![13 GCP Dataflow Streaming Job Live](../screenshots/13_gcp_dataflow_streaming_job_live.png)



