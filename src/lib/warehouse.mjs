import { DatabaseSync } from 'node:sqlite';
import fs from 'node:fs';
import path from 'node:path';

export function openWarehouse(dbPath) {
  fs.mkdirSync(path.dirname(dbPath), { recursive: true });
  const db = new DatabaseSync(dbPath);
  db.exec('PRAGMA journal_mode = WAL;');
  db.exec('PRAGMA synchronous = NORMAL;');
  return db;
}

export function initSchema(db) {
  db.exec(`
    -- =========================================================================
    -- RAW LAYER (equivalent to BigQuery dataset: citypulse_raw)
    -- =========================================================================
    CREATE TABLE IF NOT EXISTS raw_vehicles (
      vehicle_id TEXT, vehicle_type TEXT, capacity INTEGER, service_zone TEXT, active_flag TEXT,
      batch_id TEXT, ingested_at TEXT
    );
    CREATE TABLE IF NOT EXISTS raw_drivers (
      driver_id TEXT, driver_type TEXT, home_zone TEXT, active_flag TEXT,
      batch_id TEXT, ingested_at TEXT
    );
    CREATE TABLE IF NOT EXISTS raw_trips (
      trip_id TEXT, booking_id TEXT, rider_id TEXT, driver_id TEXT, vehicle_id TEXT,
      pickup_zone TEXT, drop_zone TEXT, booking_channel TEXT, booking_time TEXT,
      trip_start_time TEXT, trip_end_time TEXT, trip_status TEXT, fare_amount REAL,
      business_date TEXT, batch_id TEXT, ingested_at TEXT
    );
    CREATE TABLE IF NOT EXISTS raw_payments (
      payment_id TEXT, trip_id TEXT, payment_time TEXT, amount REAL,
      payment_status TEXT, payment_method TEXT, transaction_reference TEXT,
      business_date TEXT, batch_id TEXT, ingested_at TEXT
    );
    CREATE TABLE IF NOT EXISTS raw_incidents (
      incident_id TEXT, trip_id TEXT, incident_time TEXT, incident_type TEXT,
      severity TEXT, resolution_status TEXT, resolution_minutes REAL,
      business_date TEXT, batch_id TEXT, ingested_at TEXT
    );
    CREATE TABLE IF NOT EXISTS raw_gps_events (
      event_id TEXT, trip_id TEXT, vehicle_id TEXT, event_time TEXT, publish_time TEXT,
      processing_time TEXT, latitude REAL, longitude REAL, speed_kmph REAL,
      heading INTEGER, device_id TEXT, schema_version TEXT,
      business_date TEXT, batch_id TEXT, is_late INTEGER
    );
    CREATE TABLE IF NOT EXISTS raw_trip_stream_events (
      event_id TEXT, trip_id TEXT, booking_id TEXT, rider_id TEXT, driver_id TEXT,
      vehicle_id TEXT, pickup_zone TEXT, drop_zone TEXT, booking_channel TEXT,
      event_type TEXT, event_time TEXT, publish_time TEXT, processing_time TEXT,
      source_seq INTEGER, estimated_fare REAL, schema_version TEXT,
      business_date TEXT, batch_id TEXT
    );

    -- =========================================================================
    -- AUDIT & QUARANTINE TABLES
    -- =========================================================================
    CREATE TABLE IF NOT EXISTS rejected_events (
      reject_id INTEGER PRIMARY KEY AUTOINCREMENT,
      source TEXT NOT NULL,
      event_id TEXT,
      reason_code TEXT NOT NULL,
      raw_payload TEXT,
      batch_id TEXT NOT NULL,
      quarantined_at TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS processing_runs (
      run_id TEXT PRIMARY KEY,
      batch_id TEXT NOT NULL,
      started_at TEXT NOT NULL,
      completed_at TEXT,
      status TEXT NOT NULL,
      accepted_count INTEGER DEFAULT 0,
      rejected_count INTEGER DEFAULT 0,
      duplicate_count INTEGER DEFAULT 0,
      late_count INTEGER DEFAULT 0,
      reconciled_trip_count INTEGER DEFAULT 0,
      mart_published INTEGER DEFAULT 0,
      notes TEXT
    );

    CREATE TABLE IF NOT EXISTS pubsub_dlq (
      dlq_id INTEGER PRIMARY KEY AUTOINCREMENT,
      topic TEXT NOT NULL,
      event_id TEXT,
      reason_code TEXT NOT NULL,
      payload TEXT,
      attempts INTEGER DEFAULT 3,
      enqueued_at TEXT NOT NULL,
      replayed INTEGER DEFAULT 0
    );

    -- =========================================================================
    -- REFINED LAYER (equivalent to BigQuery dataset: citypulse_refined)
    -- =========================================================================
    CREATE TABLE IF NOT EXISTS refined_vehicles (
      vehicle_id TEXT PRIMARY KEY, vehicle_type TEXT, capacity INTEGER, service_zone TEXT, active_flag INTEGER, updated_at TEXT
    );
    CREATE TABLE IF NOT EXISTS refined_drivers (
      driver_id TEXT PRIMARY KEY, driver_type TEXT, home_zone TEXT, active_flag INTEGER, updated_at TEXT
    );
    CREATE TABLE IF NOT EXISTS refined_trips (
      trip_id TEXT PRIMARY KEY,
      booking_id TEXT, rider_id TEXT, driver_id TEXT, vehicle_id TEXT,
      pickup_zone TEXT, drop_zone TEXT, booking_channel TEXT,
      booking_time TEXT, trip_start_time TEXT, trip_end_time TEXT,
      trip_status TEXT, fare_amount REAL,
      pickup_wait_min REAL, trip_duration_min REAL,
      cancellation_stage TEXT, business_date TEXT, updated_at TEXT
    );
    CREATE TABLE IF NOT EXISTS refined_trip_lifecycle (
      trip_id TEXT PRIMARY KEY,
      reconstructed_status TEXT NOT NULL,
      last_event_id TEXT,
      last_event_time TEXT,
      last_source_seq INTEGER,
      event_count INTEGER,
      has_impossible_sequence INTEGER DEFAULT 0,
      sequence_flag TEXT,
      pickup_zone TEXT,
      drop_zone TEXT,
      booking_channel TEXT,
      booked_time TEXT,
      assigned_time TEXT,
      arrived_time TEXT,
      started_time TEXT,
      completed_time TEXT,
      cancelled_time TEXT,
      pickup_wait_min REAL,
      trip_duration_min REAL,
      updated_at TEXT
    );
    CREATE TABLE IF NOT EXISTS refined_gps_events (
      event_id TEXT PRIMARY KEY,
      trip_id TEXT, vehicle_id TEXT, event_time TEXT, publish_time TEXT, processing_time TEXT,
      latitude REAL, longitude REAL, speed_kmph REAL, heading INTEGER, device_id TEXT,
      event_window_start TEXT, lag_seconds REAL, is_late INTEGER, business_date TEXT
    );
    CREATE TABLE IF NOT EXISTS refined_payments (
      payment_id TEXT PRIMARY KEY,
      trip_id TEXT, payment_time TEXT, amount REAL,
      payment_status TEXT, payment_method TEXT, transaction_reference TEXT,
      is_duplicate_for_trip INTEGER DEFAULT 0,
      is_orphan INTEGER DEFAULT 0,
      business_date TEXT
    );
    CREATE TABLE IF NOT EXISTS refined_incidents (
      incident_id TEXT PRIMARY KEY,
      trip_id TEXT, incident_time TEXT, incident_type TEXT,
      severity TEXT, resolution_status TEXT, resolution_minutes REAL,
      business_date TEXT
    );

    -- =========================================================================
    -- MART LAYER (equivalent to BigQuery dataset: citypulse_mart)
    -- =========================================================================
    CREATE TABLE IF NOT EXISTS mart_zone_demand_5min (
      window_start TEXT,
      pickup_zone TEXT,
      trip_bookings INTEGER,
      completed_trips INTEGER,
      cancelled_trips INTEGER,
      gps_ping_count INTEGER,
      avg_speed_kmph REAL,
      PRIMARY KEY (window_start, pickup_zone)
    );

    CREATE TABLE IF NOT EXISTS mart_payment_reconciliation (
      trip_id TEXT PRIMARY KEY,
      business_date TEXT,
      pickup_zone TEXT,
      trip_status TEXT,
      expected_fare REAL,
      captured_amount REAL,
      payment_count INTEGER,
      reconciliation_status TEXT,
      discrepancy_amount REAL
    );

    CREATE TABLE IF NOT EXISTS mart_revenue_daily_trusted (
      business_date TEXT,
      pickup_zone TEXT,
      reconciled_trips INTEGER,
      gross_expected_fare REAL,
      captured_revenue REAL,
      net_revenue REAL,
      published_run_id TEXT,
      published_at TEXT,
      PRIMARY KEY (business_date, pickup_zone)
    );

    CREATE TABLE IF NOT EXISTS mart_dq_scorecard (
      run_id TEXT PRIMARY KEY,
      batch_id TEXT,
      accepted_events INTEGER,
      rejected_events INTEGER,
      duplicate_events INTEGER,
      late_events INTEGER,
      impossible_lifecycle_trips INTEGER,
      reconciled_paid INTEGER,
      unpaid_trips INTEGER,
      partial_payments INTEGER,
      overpaid_trips INTEGER,
      duplicate_payments INTEGER,
      orphan_payments INTEGER,
      orphan_payment_pct REAL,
      duplicate_payment_pct REAL,
      unreconciled_amount_pct REAL,
      reconciliation_gate_status TEXT,
      trusted_revenue_published INTEGER,
      evaluated_at TEXT
    );
  `);
}
