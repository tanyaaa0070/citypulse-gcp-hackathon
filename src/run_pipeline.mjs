import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  parseCsv,
  validateGpsRecord,
  validateTripStreamEvent,
  validatePaymentRecord,
  floorToWindowStart,
  ALLOWED_LATENESS_MS,
  STATE_RANK,
} from './lib/validators.mjs';
import { openWarehouse, initSchema } from './lib/warehouse.mjs';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(__dirname, '..');
const BATCH_ID = 'BATCH-20261230-001';
const INGESTION_DATE = '2026-12-30';
const DB_PATH = path.join(ROOT, 'warehouse', 'citypulse.sqlite');
const QUARANTINE_DIR = path.join(ROOT, 'data_lake', 'quarantine', `ingestion_date=${INGESTION_DATE}`, `batch_id=${BATCH_ID}`);
const CURATED_DIR = path.join(ROOT, 'data_lake', 'curated', `ingestion_date=${INGESTION_DATE}`, `batch_id=${BATCH_ID}`);

function rawPath(source, file) {
  return path.join(ROOT, 'data_lake', 'raw', source, `ingestion_date=${INGESTION_DATE}`, `batch_id=${BATCH_ID}`, file);
}

function run() {
  const runId = `RUN-${Date.now()}`;
  const startedAt = new Date().toISOString();
  console.log(`=== CityPulse Pipeline Start: ${runId} (batch=${BATCH_ID}) ===`);

  fs.mkdirSync(QUARANTINE_DIR, { recursive: true });
  fs.mkdirSync(CURATED_DIR, { recursive: true });

  // Fresh DB for deterministic full run
  if (fs.existsSync(DB_PATH)) {
    fs.unlinkSync(DB_PATH);
  }
  const db = openWarehouse(DB_PATH);
  initSchema(db);

  const nowIso = '2026-12-30T06:05:00.000Z';
  let acceptedCount = 0;
  let rejectedCount = 0;
  let duplicateCount = 0;
  let lateCount = 0;
  const quarantinedRows = [];

  const insertRun = db.prepare(`
    INSERT INTO processing_runs (run_id, batch_id, started_at, status)
    VALUES (?, ?, ?, 'RUNNING')
  `);
  insertRun.run(runId, BATCH_ID, startedAt);

  const insertReject = db.prepare(`
    INSERT INTO rejected_events (source, event_id, reason_code, raw_payload, batch_id, quarantined_at)
    VALUES (?, ?, ?, ?, ?, ?)
  `);
  const insertDlq = db.prepare(`
    INSERT INTO pubsub_dlq (topic, event_id, reason_code, payload, attempts, enqueued_at, replayed)
    VALUES (?, ?, ?, ?, 3, ?, 0)
  `);

  const recordReject = (source, topic, eventId, reason, rawPayload) => {
    rejectedCount++;
    const payloadStr = typeof rawPayload === 'string' ? rawPayload : JSON.stringify(rawPayload);
    insertReject.run(source, eventId || null, reason, payloadStr.slice(0, 1000), BATCH_ID, nowIso);
    if (topic) {
      insertDlq.run(topic, eventId || null, reason, payloadStr.slice(0, 1000), nowIso);
    }
    quarantinedRows.push({ source, event_id: eventId, reason_code: reason, payload: payloadStr.slice(0, 300) });
  };

  db.exec('BEGIN TRANSACTION;');

  // 1. Load reference dimensions (vehicles, drivers)
  const vehicles = parseCsv(fs.readFileSync(rawPath('vehicles', 'vehicles.csv'), 'utf8'));
  const insRawVeh = db.prepare('INSERT INTO raw_vehicles VALUES (?, ?, ?, ?, ?, ?, ?)');
  const upsRefVeh = db.prepare(`
    INSERT INTO refined_vehicles (vehicle_id, vehicle_type, capacity, service_zone, active_flag, updated_at)
    VALUES (?, ?, ?, ?, ?, ?)
    ON CONFLICT(vehicle_id) DO UPDATE SET
      vehicle_type=excluded.vehicle_type, capacity=excluded.capacity,
      service_zone=excluded.service_zone, active_flag=excluded.active_flag, updated_at=excluded.updated_at
  `);
  for (const v of vehicles) {
    insRawVeh.run(v.vehicle_id, v.vehicle_type, Number(v.capacity), v.service_zone, v.active_flag, BATCH_ID, nowIso);
    upsRefVeh.run(v.vehicle_id, v.vehicle_type, Number(v.capacity), v.service_zone, v.active_flag === 'true' ? 1 : 0, nowIso);
  }

  const drivers = parseCsv(fs.readFileSync(rawPath('drivers', 'drivers.csv'), 'utf8'));
  const insRawDrv = db.prepare('INSERT INTO raw_drivers VALUES (?, ?, ?, ?, ?, ?)');
  const upsRefDrv = db.prepare(`
    INSERT INTO refined_drivers (driver_id, driver_type, home_zone, active_flag, updated_at)
    VALUES (?, ?, ?, ?, ?)
    ON CONFLICT(driver_id) DO UPDATE SET
      driver_type=excluded.driver_type, home_zone=excluded.home_zone,
      active_flag=excluded.active_flag, updated_at=excluded.updated_at
  `);
  for (const d of drivers) {
    insRawDrv.run(d.driver_id, d.driver_type, d.home_zone, d.active_flag, BATCH_ID, nowIso);
    upsRefDrv.run(d.driver_id, d.driver_type, d.home_zone, d.active_flag === 'true' ? 1 : 0, nowIso);
  }

  // 2. Load trips (batch CSV) -> raw & refined with idempotent upsert
  const trips = parseCsv(fs.readFileSync(rawPath('trips', 'trips.csv'), 'utf8'));
  const insRawTrip = db.prepare('INSERT INTO raw_trips VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)');
  const upsRefTrip = db.prepare(`
    INSERT INTO refined_trips (
      trip_id, booking_id, rider_id, driver_id, vehicle_id, pickup_zone, drop_zone,
      booking_channel, booking_time, trip_start_time, trip_end_time, trip_status,
      fare_amount, pickup_wait_min, trip_duration_min, cancellation_stage, business_date, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(trip_id) DO UPDATE SET
      trip_status=excluded.trip_status, trip_end_time=excluded.trip_end_time,
      fare_amount=excluded.fare_amount, updated_at=excluded.updated_at
  `);
  const validTripIds = new Set();
  for (const t of trips) {
    const bDate = (t.booking_time || '').slice(0, 10);
    const fare = Number(t.fare_amount || 0);
    insRawTrip.run(
      t.trip_id, t.booking_id, t.rider_id, t.driver_id, t.vehicle_id,
      t.pickup_zone, t.drop_zone, t.booking_channel, t.booking_time,
      t.trip_start_time, t.trip_end_time, t.trip_status, fare, bDate, BATCH_ID, nowIso
    );
    validTripIds.add(t.trip_id);
    const bMs = Date.parse(t.booking_time);
    const sMs = t.trip_start_time ? Date.parse(t.trip_start_time) : null;
    const eMs = t.trip_end_time ? Date.parse(t.trip_end_time) : null;
    const waitMin = sMs ? Math.round(((sMs - bMs) / 60000) * 100) / 100 : null;
    const durMin = sMs && eMs ? Math.round(((eMs - sMs) / 60000) * 100) / 100 : null;
    const cancelStage = t.trip_status === 'CANCELLED' ? (fare > 0 ? 'ARRIVED' : 'BOOKED_OR_ASSIGNED') : null;
    upsRefTrip.run(
      t.trip_id, t.booking_id, t.rider_id, t.driver_id, t.vehicle_id,
      t.pickup_zone, t.drop_zone, t.booking_channel, t.booking_time,
      t.trip_start_time || null, t.trip_end_time || null, t.trip_status,
      fare, waitMin, durMin, cancelStage, bDate, nowIso
    );
    acceptedCount++;
  }

  // 3. Process GPS stream events (Pub/Sub topic: citypulse-gps-events)
  const gpsRawLines = fs.readFileSync(rawPath('gps_events', 'gps_events.json'), 'utf8').trim().split(/\r?\n/);
  const insRawGps = db.prepare('INSERT INTO raw_gps_events VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)');
  const upsRefGps = db.prepare(`
    INSERT INTO refined_gps_events (
      event_id, trip_id, vehicle_id, event_time, publish_time, processing_time,
      latitude, longitude, speed_kmph, heading, device_id, event_window_start, lag_seconds, is_late, business_date
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(event_id) DO NOTHING
  `);
  const seenGps = new Set();
  const windowGpsStats = new Map();

  for (const line of gpsRawLines) {
    if (!line.trim()) continue;
    const check = validateGpsRecord(line);
    if (!check.valid) {
      recordReject('gps_events', 'citypulse-gps-events', check.record?.event_id, check.reason, line);
      continue;
    }
    const r = check.record;
    const evtMs = Date.parse(r.event_time);
    const pubMs = r.publish_time ? Date.parse(r.publish_time) : evtMs + 5000;
    const lagSec = Math.max(0, (pubMs - evtMs) / 1000);
    const isLate = (pubMs - evtMs) > ALLOWED_LATENESS_MS ? 1 : 0;
    const bDate = r.event_time.slice(0, 10);

    insRawGps.run(
      r.event_id, r.trip_id, r.vehicle_id, r.event_time, r.publish_time || r.event_time,
      nowIso, Number(r.latitude), Number(r.longitude), Number(r.speed_kmph),
      Number(r.heading), r.device_id, r.schema_version || '1.0', bDate, BATCH_ID, isLate
    );

    if (seenGps.has(r.event_id)) {
      duplicateCount++;
      continue;
    }
    seenGps.add(r.event_id);
    if (isLate) lateCount++;

    const winStart = floorToWindowStart(r.event_time);
    upsRefGps.run(
      r.event_id, r.trip_id, r.vehicle_id, r.event_time, r.publish_time || r.event_time,
      nowIso, Number(r.latitude), Number(r.longitude), Number(r.speed_kmph),
      Number(r.heading), r.device_id, winStart, Math.round(lagSec * 10) / 10, isLate, bDate
    );
    acceptedCount++;

    const cur = windowGpsStats.get(winStart) || { count: 0, speedSum: 0 };
    cur.count += 1;
    cur.speedSum += Number(r.speed_kmph);
    windowGpsStats.set(winStart, cur);
  }

  // 4. Process Trip Lifecycle Stream Events (Pub/Sub topic: citypulse-trip-events)
  const streamLines = fs.readFileSync(rawPath('stream_events', 'stream_events.json'), 'utf8').trim().split(/\r?\n/);
  const insRawStream = db.prepare('INSERT INTO raw_trip_stream_events VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)');
  const seenStream = new Set();
  const eventsByTrip = new Map();

  for (const line of streamLines) {
    if (!line.trim()) continue;
    const check = validateTripStreamEvent(line);
    if (!check.valid) {
      recordReject('stream_events', 'citypulse-trip-events', check.record?.event_id, check.reason, line);
      continue;
    }
    const e = check.record;
    const p = e.payload;
    const bDate = e.event_time.slice(0, 10);
    insRawStream.run(
      e.event_id, p.trip_id, p.booking_id, p.rider_id, p.driver_id, p.vehicle_id,
      p.pickup_zone, p.drop_zone, p.booking_channel || 'MOBILE_APP',
      e.event_type, e.event_time, e.publish_time || e.event_time, nowIso,
      Number(p.source_seq || STATE_RANK[e.event_type]), Number(p.estimated_fare || 0),
      e.schema_version || '1.0', bDate, BATCH_ID
    );
    if (seenStream.has(e.event_id)) {
      duplicateCount++;
      continue;
    }
    seenStream.add(e.event_id);
    acceptedCount++;

    if (!eventsByTrip.has(p.trip_id)) eventsByTrip.set(p.trip_id, []);
    eventsByTrip.get(p.trip_id).push({
      event_id: e.event_id,
      event_type: e.event_type,
      event_time: e.event_time,
      source_seq: Number(p.source_seq || STATE_RANK[e.event_type]),
      pickup_zone: p.pickup_zone,
      drop_zone: p.drop_zone,
      booking_channel: p.booking_channel || 'MOBILE_APP',
    });
  }

  // Deterministic trip lifecycle reconstruction (Mission D)
  const upsLifecycle = db.prepare(`
    INSERT INTO refined_trip_lifecycle (
      trip_id, reconstructed_status, last_event_id, last_event_time, last_source_seq,
      event_count, has_impossible_sequence, sequence_flag, pickup_zone, drop_zone,
      booking_channel, booked_time, assigned_time, arrived_time, started_time,
      completed_time, cancelled_time, pickup_wait_min, trip_duration_min, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(trip_id) DO UPDATE SET
      reconstructed_status=excluded.reconstructed_status,
      last_event_id=excluded.last_event_id,
      last_event_time=excluded.last_event_time,
      last_source_seq=excluded.last_source_seq,
      event_count=excluded.event_count,
      has_impossible_sequence=excluded.has_impossible_sequence,
      sequence_flag=excluded.sequence_flag,
      updated_at=excluded.updated_at
  `);

  let impossibleLifecycleCount = 0;
  for (const [tripId, evts] of eventsByTrip.entries()) {
    // Deterministic ordering by event_time, then source_seq, then event_id
    evts.sort((a, b) => {
      const tDiff = Date.parse(a.event_time) - Date.parse(b.event_time);
      if (tDiff !== 0) return tDiff;
      if (a.source_seq !== b.source_seq) return a.source_seq - b.source_seq;
      return a.event_id.localeCompare(b.event_id);
    });
    const ts = {};
    for (const ev of evts) {
      if (!ts[ev.event_type]) ts[ev.event_type] = ev.event_time;
    }
    let impossible = 0;
    let flag = null;
    if (ts.COMPLETED && ts.STARTED && Date.parse(ts.COMPLETED) < Date.parse(ts.STARTED)) {
      impossible = 1;
      flag = 'COMPLETED_BEFORE_STARTED';
    } else if (ts.STARTED && ts.BOOKED && Date.parse(ts.STARTED) < Date.parse(ts.BOOKED)) {
      impossible = 1;
      flag = 'STARTED_BEFORE_BOOKED';
    } else if (ts.CANCELLED && ts.COMPLETED) {
      impossible = 1;
      flag = 'CANCELLED_AFTER_COMPLETED';
    }
    if (impossible) {
      impossibleLifecycleCount++;
      recordReject('trip_lifecycle', null, tripId, flag, JSON.stringify({ trip_id: tripId, events: evts.map((x) => ({ type: x.event_type, t: x.event_time })) }));
    }

    // Highest rank wins so stale older events never overwrite terminal/newer states
    const winner = [...evts].sort((a, b) => {
      const rDiff = (STATE_RANK[b.event_type] || 0) - (STATE_RANK[a.event_type] || 0);
      if (rDiff !== 0) return rDiff;
      const tDiff = Date.parse(b.event_time) - Date.parse(a.event_time);
      if (tDiff !== 0) return tDiff;
      if (b.source_seq !== a.source_seq) return b.source_seq - a.source_seq;
      return b.event_id.localeCompare(a.event_id);
    })[0];

    const waitMin = ts.BOOKED && ts.ARRIVED ? Math.round(((Date.parse(ts.ARRIVED) - Date.parse(ts.BOOKED)) / 60000) * 100) / 100 : null;
    const durMin = ts.STARTED && ts.COMPLETED ? Math.round(((Date.parse(ts.COMPLETED) - Date.parse(ts.STARTED)) / 60000) * 100) / 100 : null;

    upsLifecycle.run(
      tripId, winner.event_type, winner.event_id, winner.event_time, winner.source_seq,
      evts.length, impossible, flag, winner.pickup_zone, winner.drop_zone, winner.booking_channel,
      ts.BOOKED || null, ts.DRIVER_ASSIGNED || null, ts.ARRIVED || null, ts.STARTED || null,
      ts.COMPLETED || null, ts.CANCELLED || null, waitMin, durMin, nowIso
    );
  }

  // 5. Load payments (batch CSV / Pub/Sub topic: citypulse-payment-events)
  const payments = parseCsv(fs.readFileSync(rawPath('payments', 'payments.csv'), 'utf8'));
  const insRawPay = db.prepare('INSERT INTO raw_payments VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)');
  const upsRefPay = db.prepare(`
    INSERT INTO refined_payments (
      payment_id, trip_id, payment_time, amount, payment_status,
      payment_method, transaction_reference, is_duplicate_for_trip, is_orphan, business_date
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(payment_id) DO NOTHING
  `);
  const seenPayTrip = new Set();
  for (const p of payments) {
    const check = validatePaymentRecord(p);
    if (!check.valid) {
      recordReject('payments', 'citypulse-payment-events', p.payment_id, check.reason, p);
      continue;
    }
    const amt = Number(p.amount);
    const bDate = (p.payment_time || '').slice(0, 10);
    insRawPay.run(
      p.payment_id, p.trip_id, p.payment_time, amt, p.payment_status,
      p.payment_method, p.transaction_reference, bDate, BATCH_ID, nowIso
    );
    const isOrphan = validTripIds.has(p.trip_id) ? 0 : 1;
    const isDupTrip = seenPayTrip.has(p.trip_id) ? 1 : 0;
    seenPayTrip.add(p.trip_id);
    if (isDupTrip) duplicateCount++;
    upsRefPay.run(
      p.payment_id, p.trip_id, p.payment_time, amt, p.payment_status,
      p.payment_method, p.transaction_reference, isDupTrip, isOrphan, bDate
    );
    acceptedCount++;
  }

  // 6. Load service incidents
  const incidents = parseCsv(fs.readFileSync(rawPath('service_incidents', 'service_incidents.csv'), 'utf8'));
  const insRawInc = db.prepare('INSERT INTO raw_incidents VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)');
  const upsRefInc = db.prepare(`
    INSERT INTO refined_incidents (
      incident_id, trip_id, incident_time, incident_type, severity,
      resolution_status, resolution_minutes, business_date
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(incident_id) DO UPDATE SET
      resolution_status=excluded.resolution_status, resolution_minutes=excluded.resolution_minutes
  `);
  for (const inc of incidents) {
    const bDate = (inc.incident_time || '').slice(0, 10);
    const resMin = inc.resolution_minutes === '' ? null : Number(inc.resolution_minutes);
    insRawInc.run(inc.incident_id, inc.trip_id, inc.incident_time, inc.incident_type, inc.severity, inc.resolution_status, resMin, bDate, BATCH_ID, nowIso);
    upsRefInc.run(inc.incident_id, inc.trip_id, inc.incident_time, inc.incident_type, inc.severity, inc.resolution_status, resMin, bDate);
  }

  // 7. Build Mart: 5-minute Event-Time Demand Window (Mission B & D)
  db.exec('DELETE FROM mart_zone_demand_5min;');
  const tripRows = db.prepare('SELECT booking_time, pickup_zone, trip_status FROM refined_trips').all();
  const demandBuckets = new Map();
  for (const t of tripRows) {
    const win = floorToWindowStart(t.booking_time);
    const key = `${win}|${t.pickup_zone}`;
    const b = demandBuckets.get(key) || { win, zone: t.pickup_zone, bookings: 0, completed: 0, cancelled: 0 };
    b.bookings++;
    if (t.trip_status === 'COMPLETED') b.completed++;
    if (t.trip_status === 'CANCELLED') b.cancelled++;
    demandBuckets.set(key, b);
  }
  const insDemand = db.prepare('INSERT INTO mart_zone_demand_5min VALUES (?, ?, ?, ?, ?, ?, ?)');
  for (const b of demandBuckets.values()) {
    const gps = windowGpsStats.get(b.win);
    const gpsCount = gps ? gps.count : 0;
    const avgSpd = gps && gps.count > 0 ? Math.round((gps.speedSum / gps.count) * 100) / 100 : null;
    insDemand.run(b.win, b.zone, b.bookings, b.completed, b.cancelled, gpsCount, avgSpd);
  }

  // 8. Payment Reconciliation & Trusted Revenue Mart Gating (Mission E)
  db.exec('DELETE FROM mart_payment_reconciliation;');
  db.exec(`
    INSERT INTO mart_payment_reconciliation (
      trip_id, business_date, pickup_zone, trip_status, expected_fare,
      captured_amount, payment_count, reconciliation_status, discrepancy_amount
    )
    SELECT
      t.trip_id,
      t.business_date,
      t.pickup_zone,
      t.trip_status,
      t.fare_amount,
      COALESCE(SUM(CASE WHEN p.payment_status IN ('CAPTURED','PARTIAL') THEN p.amount ELSE 0 END), 0) AS captured_amount,
      COUNT(p.payment_id) AS payment_count,
      CASE
        WHEN t.fare_amount = 0 AND COUNT(p.payment_id) = 0 THEN 'NO_FARE_EXPECTED'
        WHEN COUNT(p.payment_id) = 0 AND t.fare_amount > 0 THEN 'UNPAID'
        WHEN COUNT(p.payment_id) > 1 THEN 'DUPLICATE_PAYMENT'
        WHEN COALESCE(SUM(p.amount), 0) < t.fare_amount - 0.5 THEN 'PARTIALLY_PAID'
        WHEN COALESCE(SUM(p.amount), 0) > t.fare_amount + 0.5 THEN 'OVERPAID'
        ELSE 'PAID_RECONCILED'
      END AS reconciliation_status,
      ROUND(COALESCE(SUM(p.amount), 0) - t.fare_amount, 2) AS discrepancy_amount
    FROM refined_trips t
    LEFT JOIN refined_payments p ON t.trip_id = p.trip_id AND p.is_orphan = 0
    GROUP BY t.trip_id;
  `);

  const recSummary = db.prepare(`
    SELECT
      SUM(CASE WHEN reconciliation_status = 'PAID_RECONCILED' THEN 1 ELSE 0 END) AS paid,
      SUM(CASE WHEN reconciliation_status = 'UNPAID' THEN 1 ELSE 0 END) AS unpaid,
      SUM(CASE WHEN reconciliation_status = 'PARTIALLY_PAID' THEN 1 ELSE 0 END) AS partial,
      SUM(CASE WHEN reconciliation_status = 'OVERPAID' THEN 1 ELSE 0 END) AS overpaid,
      SUM(CASE WHEN reconciliation_status = 'DUPLICATE_PAYMENT' THEN 1 ELSE 0 END) AS dup,
      SUM(expected_fare) AS total_expected,
      SUM(captured_amount) AS total_captured
    FROM mart_payment_reconciliation
  `).get();

  const payCounts = db.prepare(`
    SELECT COUNT(*) AS total_payments, SUM(is_orphan) AS orphan_payments, SUM(is_duplicate_for_trip) AS dup_payments
    FROM refined_payments
  `).get();

  const orphanPct = payCounts.total_payments > 0 ? Math.round((payCounts.orphan_payments / payCounts.total_payments) * 10000) / 100 : 0;
  const dupPayPct = payCounts.total_payments > 0 ? Math.round((payCounts.dup_payments / payCounts.total_payments) * 10000) / 100 : 0;
  const unrecAmtPct = recSummary.total_expected > 0
    ? Math.round((Math.abs(recSummary.total_captured - recSummary.total_expected) / recSummary.total_expected) * 10000) / 100
    : 0;

  // Critical threshold gate from payment_event_contract.json
  const gatePass = orphanPct <= 2.0 && dupPayPct <= 2.0 && unrecAmtPct <= 5.0;
  const gateStatus = gatePass ? 'PASS' : 'BLOCKED_CRITICAL_THRESHOLD';
  let martPublished = 0;

  if (gatePass) {
    db.exec('DELETE FROM mart_revenue_daily_trusted;');
    db.prepare(`
      INSERT INTO mart_revenue_daily_trusted (
        business_date, pickup_zone, reconciled_trips, gross_expected_fare,
        captured_revenue, net_revenue, published_run_id, published_at
      )
      SELECT
        business_date,
        pickup_zone,
        SUM(CASE WHEN reconciliation_status = 'PAID_RECONCILED' THEN 1 ELSE 0 END),
        ROUND(SUM(expected_fare), 2),
        ROUND(SUM(captured_amount), 2),
        ROUND(SUM(CASE WHEN reconciliation_status = 'PAID_RECONCILED' THEN captured_amount ELSE expected_fare END), 2),
        ?, ?
      FROM mart_payment_reconciliation
      GROUP BY business_date, pickup_zone
    `).run(runId, nowIso);
    martPublished = 1;
  }

  db.prepare(`
    INSERT INTO mart_dq_scorecard VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `).run(
    runId, BATCH_ID, acceptedCount, rejectedCount, duplicateCount, lateCount,
    impossibleLifecycleCount, recSummary.paid, recSummary.unpaid, recSummary.partial,
    recSummary.overpaid, payCounts.dup_payments, payCounts.orphan_payments,
    orphanPct, dupPayPct, unrecAmtPct, gateStatus, martPublished, nowIso
  );

  db.prepare(`
    UPDATE processing_runs
    SET completed_at = ?, status = 'SUCCESS', accepted_count = ?, rejected_count = ?,
        duplicate_count = ?, late_count = ?, reconciled_trip_count = ?, mart_published = ?,
        notes = ?
    WHERE run_id = ?
  `).run(
    new Date().toISOString(), acceptedCount, rejectedCount, duplicateCount, lateCount,
    recSummary.paid, martPublished, `Reconciliation gate: ${gateStatus}`, runId
  );

  db.exec('COMMIT;');

  // Persist quarantine summary file
  fs.writeFileSync(
    path.join(QUARANTINE_DIR, 'quarantined_events.json'),
    JSON.stringify({ batch_id: BATCH_ID, run_id: runId, count: quarantinedRows.length, sample: quarantinedRows.slice(0, 100) }, null, 2),
    'utf8'
  );
  // Persist curated run summary
  fs.writeFileSync(
    path.join(CURATED_DIR, 'run_summary.json'),
    JSON.stringify({
      run_id: runId,
      batch_id: BATCH_ID,
      accepted_count: acceptedCount,
      rejected_count: rejectedCount,
      duplicate_count: duplicateCount,
      late_count: lateCount,
      impossible_lifecycle_trips: impossibleLifecycleCount,
      reconciliation_gate_status: gateStatus,
      trusted_revenue_published: martPublished === 1,
      orphan_payment_pct: orphanPct,
      duplicate_payment_pct: dupPayPct,
      unreconciled_amount_pct: unrecAmtPct,
    }, null, 2),
    'utf8'
  );

  db.close();
  console.log(`Pipeline completed: accepted=${acceptedCount}, rejected=${rejectedCount}, duplicates=${duplicateCount}, late=${lateCount}, gate=${gateStatus}, mart_published=${martPublished === 1}`);
}

run();
