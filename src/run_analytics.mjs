import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { DatabaseSync } from 'node:sqlite';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(__dirname, '..');
const DB_PATH = path.join(ROOT, 'warehouse', 'citypulse.sqlite');
const OUT_DIR = path.join(ROOT, 'reports');
fs.mkdirSync(OUT_DIR, { recursive: true });

const db = new DatabaseSync(DB_PATH, { readOnly: true });

const queries = [
  {
    id: 'Q1_demand_by_zone_5min',
    title: 'Trips and booking demand by service zone and 5-minute interval (top 12 windows)',
    sql: `
      SELECT window_start, pickup_zone, trip_bookings, completed_trips, cancelled_trips, gps_ping_count, avg_speed_kmph
      FROM mart_zone_demand_5min
      ORDER BY trip_bookings DESC, window_start ASC
      LIMIT 12
    `,
  },
  {
    id: 'Q2_avg_wait_and_duration_by_zone',
    title: 'Average pickup wait time and trip duration by service zone',
    sql: `
      SELECT
        pickup_zone,
        COUNT(*) AS total_trips,
        ROUND(AVG(pickup_wait_min), 2) AS avg_pickup_wait_min,
        ROUND(AVG(trip_duration_min), 2) AS avg_trip_duration_min,
        ROUND(AVG(CASE WHEN trip_status = 'COMPLETED' THEN fare_amount END), 2) AS avg_completed_fare
      FROM refined_trips
      GROUP BY pickup_zone
      ORDER BY total_trips DESC
    `,
  },
  {
    id: 'Q3_vehicle_utilisation_by_type_zone',
    title: 'Vehicle utilisation by vehicle type and service zone (top 15)',
    sql: `
      SELECT
        v.vehicle_type,
        v.service_zone,
        COUNT(DISTINCT v.vehicle_id) AS fleet_size,
        COUNT(DISTINCT t.trip_id) AS total_trips,
        ROUND(COUNT(DISTINCT t.trip_id) * 1.0 / COUNT(DISTINCT v.vehicle_id), 2) AS trips_per_vehicle,
        ROUND(SUM(COALESCE(t.trip_duration_min, 0)) / 60.0, 2) AS total_active_hours
      FROM refined_vehicles v
      LEFT JOIN refined_trips t ON v.vehicle_id = t.vehicle_id AND t.trip_status = 'COMPLETED'
      GROUP BY v.vehicle_type, v.service_zone
      ORDER BY trips_per_vehicle DESC
      LIMIT 15
    `,
  },
  {
    id: 'Q4_cancellation_rate_by_channel_zone_stage',
    title: 'Cancellation rate by booking channel, zone and lifecycle stage (top 15)',
    sql: `
      SELECT
        booking_channel,
        pickup_zone,
        COUNT(*) AS total_bookings,
        SUM(CASE WHEN trip_status = 'CANCELLED' THEN 1 ELSE 0 END) AS cancelled_trips,
        ROUND(100.0 * SUM(CASE WHEN trip_status = 'CANCELLED' THEN 1 ELSE 0 END) / COUNT(*), 2) AS cancellation_rate_pct,
        SUM(CASE WHEN cancellation_stage = 'ARRIVED' THEN 1 ELSE 0 END) AS cancelled_at_arrived,
        SUM(CASE WHEN cancellation_stage = 'BOOKED_OR_ASSIGNED' THEN 1 ELSE 0 END) AS cancelled_before_arrival
      FROM refined_trips
      GROUP BY booking_channel, pickup_zone
      ORDER BY cancellation_rate_pct DESC
      LIMIT 15
    `,
  },
  {
    id: 'Q5_driver_activity_by_day',
    title: 'Driver activity and completed trips by business day',
    sql: `
      SELECT
        t.business_date,
        d.driver_type,
        COUNT(DISTINCT t.driver_id) AS active_drivers,
        COUNT(*) AS total_trips,
        SUM(CASE WHEN t.trip_status = 'COMPLETED' THEN 1 ELSE 0 END) AS completed_trips,
        ROUND(1.0 * SUM(CASE WHEN t.trip_status = 'COMPLETED' THEN 1 ELSE 0 END) / COUNT(DISTINCT t.driver_id), 2) AS completed_per_driver
      FROM refined_trips t
      JOIN refined_drivers d ON t.driver_id = d.driver_id
      GROUP BY t.business_date, d.driver_type
      ORDER BY t.business_date, d.driver_type
    `,
  },
  {
    id: 'Q6_payment_reconciliation_and_net_revenue',
    title: 'Payment reconciliation and trusted net revenue by day and zone',
    sql: `
      SELECT
        business_date,
        pickup_zone,
        reconciled_trips,
        gross_expected_fare,
        captured_revenue,
        net_revenue
      FROM mart_revenue_daily_trusted
      ORDER BY business_date, net_revenue DESC
      LIMIT 16
    `,
  },
  {
    id: 'Q7_gps_freshness_and_late_distribution',
    title: 'GPS event freshness and late-arrival distribution',
    sql: `
      SELECT
        business_date,
        COUNT(*) AS total_valid_pings,
        SUM(is_late) AS late_pings_gt_10m,
        ROUND(100.0 * SUM(is_late) / COUNT(*), 2) AS late_pct,
        ROUND(AVG(lag_seconds), 1) AS avg_lag_sec,
        ROUND(MAX(lag_seconds), 1) AS max_lag_sec,
        SUM(CASE WHEN lag_seconds <= 30 THEN 1 ELSE 0 END) AS under_30s,
        SUM(CASE WHEN lag_seconds > 30 AND lag_seconds <= 120 THEN 1 ELSE 0 END) AS s30_to_120,
        SUM(CASE WHEN lag_seconds > 120 AND lag_seconds <= 600 THEN 1 ELSE 0 END) AS m2_to_10,
        SUM(CASE WHEN lag_seconds > 600 THEN 1 ELSE 0 END) AS over_10m
      FROM refined_gps_events
      GROUP BY business_date
      ORDER BY business_date
    `,
  },
  {
    id: 'Q8_incident_severity_and_resolution_by_zone',
    title: 'Incident severity and resolution time by zone',
    sql: `
      SELECT
        t.pickup_zone,
        i.severity,
        COUNT(*) AS incident_count,
        SUM(CASE WHEN i.resolution_status = 'RESOLVED' THEN 1 ELSE 0 END) AS resolved_count,
        ROUND(AVG(i.resolution_minutes), 2) AS avg_resolution_min
      FROM refined_incidents i
      JOIN refined_trips t ON i.trip_id = t.trip_id
      GROUP BY t.pickup_zone, i.severity
      ORDER BY t.pickup_zone, incident_count DESC
      LIMIT 20
    `,
  },
  {
    id: 'Q9_demand_supply_imbalance_by_zone',
    title: 'Zones with demand/supply imbalance',
    sql: `
      WITH zone_demand AS (
        SELECT pickup_zone AS zone, COUNT(*) AS demand_trips
        FROM refined_trips
        GROUP BY pickup_zone
      ),
      zone_supply AS (
        SELECT service_zone AS zone, COUNT(*) AS active_vehicles
        FROM refined_vehicles
        WHERE active_flag = 1
        GROUP BY service_zone
      )
      SELECT
        d.zone,
        d.demand_trips,
        s.active_vehicles,
        ROUND(d.demand_trips * 1.0 / s.active_vehicles, 2) AS demand_to_vehicle_ratio,
        CASE
          WHEN d.demand_trips * 1.0 / s.active_vehicles >= 50 THEN 'HIGH_SHORTAGE'
          WHEN d.demand_trips * 1.0 / s.active_vehicles >= 42 THEN 'MODERATE_TIGHT'
          ELSE 'BALANCED'
        END AS supply_status
      FROM zone_demand d
      JOIN zone_supply s ON d.zone = s.zone
      ORDER BY demand_to_vehicle_ratio DESC
    `,
  },
  {
    id: 'Q10_dq_and_freshness_scorecard',
    title: 'Operational data-quality and pipeline-freshness scorecard',
    sql: `
      SELECT *
      FROM mart_dq_scorecard
      ORDER BY evaluated_at DESC
      LIMIT 5
    `,
  },
];

const results = {};
for (const q of queries) {
  results[q.id] = {
    title: q.title,
    row_count: 0,
    rows: [],
  };
  const rows = db.prepare(q.sql).all();
  results[q.id].row_count = rows.length;
  results[q.id].rows = rows;
  console.log(`[${q.id}] ${rows.length} rows`);
}

// Mission G: Cost Optimization Simulation (Partitioned vs Unpartitioned scan comparison)
const totalGpsRows = db.prepare('SELECT COUNT(*) AS c FROM refined_gps_events').get().c;
const oneDayGpsRows = db.prepare("SELECT COUNT(*) AS c FROM refined_gps_events WHERE business_date = '2026-12-30'").get().c;
const oneDayZoneRows = db.prepare("SELECT COUNT(*) AS c FROM refined_trips WHERE business_date = '2026-12-30' AND pickup_zone = 'ZONE_CENTRAL'").get().c;
const totalTripRows = db.prepare('SELECT COUNT(*) AS c FROM refined_trips').get().c;
const avgGpsBytesPerRow = 185; // realistic BigQuery columnar estimate for gps_events
const avgTripBytesPerRow = 210;

const costComparison = {
  gps_full_scan_rows: totalGpsRows,
  gps_full_scan_est_mb: Math.round((totalGpsRows * avgGpsBytesPerRow) / 1024 / 1024 * 100) / 100,
  gps_partition_filtered_rows: oneDayGpsRows,
  gps_partition_filtered_est_mb: Math.round((oneDayGpsRows * avgGpsBytesPerRow) / 1024 / 1024 * 100) / 100,
  gps_scan_reduction_pct: Math.round((1 - oneDayGpsRows / totalGpsRows) * 10000) / 100,
  trips_full_scan_rows: totalTripRows,
  trips_partition_plus_cluster_rows: oneDayZoneRows,
  trips_scan_reduction_pct: Math.round((1 - oneDayZoneRows / totalTripRows) * 10000) / 100,
  note: 'Local simulation uses row counts × estimated BigQuery columnar bytes/row; actual BigQuery bytes processed captured via INFORMATION_SCHEMA.JOBS_BY_PROJECT or dry_run.',
};

// Mission G: IAM Least-Privilege Simulation
let analyticsCanReadMart = false;
let analyticsCanWriteRaw = false;
let analyticsWriteError = null;
try {
  db.prepare('SELECT COUNT(*) AS c FROM mart_revenue_daily_trusted').get();
  analyticsCanReadMart = true;
} catch {
  analyticsCanReadMart = false;
}
try {
  db.prepare("DELETE FROM raw_trips WHERE trip_id = 'TRP-000001'").run();
  analyticsCanWriteRaw = true;
} catch (err) {
  analyticsCanWriteRaw = false;
  analyticsWriteError = err.message;
}

const iamCheck = {
  simulated_role: 'citypulse-analytics-sa (roles/bigquery.dataViewer on citypulse_mart only)',
  connection_mode: 'READ_ONLY',
  can_read_approved_mart: analyticsCanReadMart,
  can_modify_raw_layer: analyticsCanWriteRaw,
  raw_modify_error: analyticsWriteError,
  verdict: analyticsCanReadMart && !analyticsCanWriteRaw ? 'PASS_LEAST_PRIVILEGE' : 'FAIL',
};

const output = {
  generated_at: new Date().toISOString(),
  query_count: queries.length,
  queries: results,
  cost_optimization: costComparison,
  iam_least_privilege_simulation: iamCheck,
};

fs.writeFileSync(path.join(OUT_DIR, 'analytics_outputs.json'), JSON.stringify(output, null, 2), 'utf8');
db.close();
console.log(`Analytics complete: ${queries.length} queries exported. IAM verdict: ${iamCheck.verdict}. GPS partition reduction: ${costComparison.gps_scan_reduction_pct}%`);
