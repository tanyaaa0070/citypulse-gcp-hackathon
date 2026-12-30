-- ============================================================================
-- CityPulse Mobility Intelligence Platform - BigQuery Warehouse DDL
-- Datasets: citypulse_raw, citypulse_refined, citypulse_mart
-- Demonstrates partitioning, clustering, grain & idempotency (Mission C)
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS `citypulse_raw`
  OPTIONS (location = 'US', description = 'Raw landing tables preserving source arrivals');

CREATE SCHEMA IF NOT EXISTS `citypulse_refined`
  OPTIONS (location = 'US', description = 'Validated, deduplicated, conformed operational tables');

CREATE SCHEMA IF NOT EXISTS `citypulse_mart`
  OPTIONS (location = 'US', description = 'Curated analytics marts & reconciliation scorecards');

-- ----------------------------------------------------------------------------
-- REFINED GPS EVENTS
-- Grain: 1 row per unique GPS event_id
-- Partition: DATE(event_time) -> minimizes daily freshness/demand scans
-- Cluster: vehicle_id, trip_id -> optimizes vehicle track & trip lookup
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `citypulse_refined.gps_events` (
  event_id STRING NOT NULL,
  trip_id STRING NOT NULL,
  vehicle_id STRING NOT NULL,
  event_time TIMESTAMP NOT NULL,
  publish_time TIMESTAMP,
  processing_time TIMESTAMP NOT NULL,
  latitude FLOAT64 NOT NULL,
  longitude FLOAT64 NOT NULL,
  location_geog GEOGRAPHY,
  speed_kmph FLOAT64,
  heading INT64,
  device_id STRING,
  event_window_start TIMESTAMP,
  lag_seconds FLOAT64,
  is_late BOOL,
  business_date DATE NOT NULL
)
PARTITION BY business_date
CLUSTER BY vehicle_id, trip_id
OPTIONS (
  description = 'Deduplicated valid GPS telemetry with event-time windowing metadata',
  require_partition_filter = TRUE
);

-- ----------------------------------------------------------------------------
-- REFINED TRIP LIFECYCLE
-- Grain: 1 row per unique trip_id (current deterministic reconstructed state)
-- Partition: DATE(booked_time)
-- Cluster: pickup_zone, reconstructed_status
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `citypulse_refined.trip_lifecycle` (
  trip_id STRING NOT NULL,
  reconstructed_status STRING NOT NULL,
  last_event_id STRING,
  last_event_time TIMESTAMP,
  last_source_seq INT64,
  event_count INT64,
  has_impossible_sequence BOOL,
  sequence_flag STRING,
  pickup_zone STRING,
  drop_zone STRING,
  booking_channel STRING,
  booked_time TIMESTAMP,
  assigned_time TIMESTAMP,
  arrived_time TIMESTAMP,
  started_time TIMESTAMP,
  completed_time TIMESTAMP,
  cancelled_time TIMESTAMP,
  pickup_wait_min FLOAT64,
  trip_duration_min FLOAT64,
  business_date DATE NOT NULL,
  updated_at TIMESTAMP
)
PARTITION BY business_date
CLUSTER BY pickup_zone, reconstructed_status;

-- ----------------------------------------------------------------------------
-- REJECTED EVENTS & PROCESSING RUN AUDIT TABLES
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `citypulse_raw.rejected_events` (
  reject_id STRING NOT NULL,
  source STRING NOT NULL,
  event_id STRING,
  reason_code STRING NOT NULL,
  raw_payload STRING,
  batch_id STRING NOT NULL,
  quarantined_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(quarantined_at)
CLUSTER BY source, reason_code;

CREATE TABLE IF NOT EXISTS `citypulse_raw.processing_runs` (
  run_id STRING NOT NULL,
  batch_id STRING NOT NULL,
  started_at TIMESTAMP NOT NULL,
  completed_at TIMESTAMP,
  status STRING NOT NULL,
  accepted_count INT64,
  rejected_count INT64,
  duplicate_count INT64,
  late_count INT64,
  reconciled_trip_count INT64,
  mart_published BOOL,
  notes STRING
);

-- ----------------------------------------------------------------------------
-- MART: TRUSTED DAILY REVENUE (gated by reconciliation thresholds)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `citypulse_mart.revenue_daily_trusted` (
  business_date DATE NOT NULL,
  pickup_zone STRING NOT NULL,
  reconciled_trips INT64,
  gross_expected_fare NUMERIC,
  captured_revenue NUMERIC,
  net_revenue NUMERIC,
  published_run_id STRING,
  published_at TIMESTAMP
)
PARTITION BY business_date
CLUSTER BY pickup_zone;
