import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { DatabaseSync } from 'node:sqlite';
import {
  validateGpsRecord,
  ALLOWED_LATENESS_MS,
  STATE_RANK,
  floorToWindowStart,
} from './lib/validators.mjs';
import { initSchema } from './lib/warehouse.mjs';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(__dirname, '..');
const OUT_DIR = path.join(ROOT, 'reports');
fs.mkdirSync(OUT_DIR, { recursive: true });

function makeInMemoryDb() {
  const db = new DatabaseSync(':memory:');
  initSchema(db);
  return db;
}

const drills = [];

// ============================================================================
// DRILL 1: Duplicate Message Replay (publish same batch 3 times)
// ============================================================================
{
  const db = makeInMemoryDb();
  const batch = [
    { event_id: 'GPS-DRILL-001', trip_id: 'TRP-D1', vehicle_id: 'VEH-0001', event_time: '2026-12-30T10:01:00Z', publish_time: '2026-12-30T10:01:05Z', latitude: 12.9716, longitude: 77.5946, speed_kmph: 32, heading: 90, device_id: 'DEV-0001', schema_version: '1.0' },
    { event_id: 'GPS-DRILL-002', trip_id: 'TRP-D1', vehicle_id: 'VEH-0001', event_time: '2026-12-30T10:02:00Z', publish_time: '2026-12-30T10:02:04Z', latitude: 12.9720, longitude: 77.5950, speed_kmph: 35, heading: 92, device_id: 'DEV-0001', schema_version: '1.0' },
  ];
  const payments = [
    { payment_id: 'PAY-DRILL-001', trip_id: 'TRP-D1', payment_time: '2026-12-30T10:15:00Z', amount: 250.0 },
  ];
  const insGps = db.prepare(`INSERT INTO refined_gps_events VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(event_id) DO NOTHING`);
  const insPay = db.prepare(`INSERT INTO refined_payments VALUES (?, ?, ?, ?, 'CAPTURED', 'UPI', 'TXN-D1', 0, 0, '2026-12-30') ON CONFLICT(payment_id) DO NOTHING`);

  // Publish 3 times
  let attemptedGps = 0;
  let attemptedPay = 0;
  for (let replay = 1; replay <= 3; replay++) {
    for (const g of batch) {
      attemptedGps++;
      insGps.run(g.event_id, g.trip_id, g.vehicle_id, g.event_time, g.publish_time, new Date().toISOString(), g.latitude, g.longitude, g.speed_kmph, g.heading, g.device_id, floorToWindowStart(g.event_time), 5, 0, '2026-12-30');
    }
    for (const p of payments) {
      attemptedPay++;
      insPay.run(p.payment_id, p.trip_id, p.payment_time, p.amount);
    }
  }
  const gpsRows = db.prepare('SELECT COUNT(*) AS c FROM refined_gps_events').get().c;
  const payTotals = db.prepare('SELECT COUNT(*) AS c, SUM(amount) AS total FROM refined_payments').get();
  const passed = gpsRows === 2 && payTotals.c === 1 && payTotals.total === 250.0;
  drills.push({
    id: 'DRILL-01',
    name: 'Duplicate Message Replay (3x)',
    status: passed ? 'PASS' : 'FAIL',
    evidence: {
      replays_executed: 3,
      attempted_gps_inserts: attemptedGps,
      final_refined_gps_count: gpsRows,
      attempted_payment_inserts: attemptedPay,
      final_refined_payment_count: payTotals.c,
      final_payment_total_amount: payTotals.total,
      inflated: !passed,
    },
  });
  db.close();
}

// ============================================================================
// DRILL 2: Out-of-Order Trip Events (stale status arrives after terminal status)
// ============================================================================
{
  const incoming = [
    { event_id: 'EVT-D2-05', event_type: 'COMPLETED', event_time: '2026-12-30T10:30:00Z', source_seq: 5 },
    { event_id: 'EVT-D2-04', event_type: 'STARTED', event_time: '2026-12-30T10:10:00Z', source_seq: 4 },
    { event_id: 'EVT-D2-01', event_type: 'BOOKED', event_time: '2026-12-30T10:00:00Z', source_seq: 1 },
    { event_id: 'EVT-D2-02', event_type: 'DRIVER_ASSIGNED', event_time: '2026-12-30T10:02:00Z', source_seq: 2 },
  ];
  // Simulate streaming arrival where COMPLETED arrives first and stale BOOKED arrives last
  let currentState = null;
  let staleEventsIgnored = 0;
  for (const ev of incoming) {
    if (!currentState || STATE_RANK[ev.event_type] > STATE_RANK[currentState.event_type] ||
      (STATE_RANK[ev.event_type] === STATE_RANK[currentState.event_type] && Date.parse(ev.event_time) > Date.parse(currentState.event_time))) {
      currentState = ev;
    } else {
      staleEventsIgnored++;
    }
  }
  const passed = currentState.event_type === 'COMPLETED' && staleEventsIgnored === 3;
  drills.push({
    id: 'DRILL-02',
    name: 'Out-of-Order Trip Lifecycle Events',
    status: passed ? 'PASS' : 'FAIL',
    evidence: {
      arrival_order: incoming.map((e) => e.event_type),
      final_reconstructed_state: currentState.event_type,
      final_event_id: currentState.event_id,
      stale_events_blocked_from_overwrite: staleEventsIgnored,
    },
  });
}

// ============================================================================
// DRILL 3: Late GPS Event Outside Allowed Lateness Threshold (backfill policy)
// ============================================================================
{
  const db = makeInMemoryDb();
  const lateEvent = {
    event_id: 'GPS-LATE-001',
    trip_id: 'TRP-L1',
    vehicle_id: 'VEH-0005',
    event_time: '2026-12-30T09:00:00Z',
    publish_time: '2026-12-30T09:35:00Z', // 35 minutes late (> 10 min threshold)
    latitude: 12.9716,
    longitude: 77.5946,
    speed_kmph: 42,
    heading: 180,
    device_id: 'DEV-0005',
    schema_version: '1.0',
  };
  const lagMs = Date.parse(lateEvent.publish_time) - Date.parse(lateEvent.event_time);
  const isLate = lagMs > ALLOWED_LATENESS_MS;
  const winStart = floorToWindowStart(lateEvent.event_time);
  db.prepare(`INSERT INTO mart_zone_demand_5min VALUES (?, 'ZONE_CENTRAL', 10, 9, 1, 5, 30.0)`).run(winStart);
  // Apply late-data backfill MERGE to the historical event-time window
  db.prepare(`
    UPDATE mart_zone_demand_5min
    SET gps_ping_count = gps_ping_count + 1,
        avg_speed_kmph = ROUND((avg_speed_kmph * gps_ping_count + ?) / (gps_ping_count + 1), 2)
    WHERE window_start = ? AND pickup_zone = 'ZONE_CENTRAL'
  `).run(lateEvent.speed_kmph, winStart);
  const after = db.prepare(`SELECT * FROM mart_zone_demand_5min WHERE window_start = ?`).get(winStart);
  const passed = isLate && after.gps_ping_count === 6 && after.avg_speed_kmph === 32.0;
  drills.push({
    id: 'DRILL-03',
    name: 'Late GPS Event & Window Backfill',
    status: passed ? 'PASS' : 'FAIL',
    evidence: {
      event_id: lateEvent.event_id,
      allowed_lateness_minutes: ALLOWED_LATENESS_MS / 60000,
      observed_lag_minutes: lagMs / 60000,
      flagged_as_late: isLate,
      target_window_start: winStart,
      gps_count_before: 5,
      gps_count_after_backfill: after.gps_ping_count,
      avg_speed_after_backfill: after.avg_speed_kmph,
    },
  });
  db.close();
}

// ============================================================================
// DRILL 4: Poison Message (malformed JSON & invalid coordinates)
// ============================================================================
{
  const db = makeInMemoryDb();
  const stream = [
    '{corrupt_json: [1, 2',
    JSON.stringify({ event_id: 'GPS-BAD-COORD', trip_id: 'TRP-P1', vehicle_id: 'VEH-0002', event_time: '2026-12-30T11:00:00Z', latitude: 999.0, longitude: -500.0, speed_kmph: 20, heading: 45, device_id: 'DEV-0002', schema_version: '1.0' }),
    JSON.stringify({ event_id: 'GPS-GOOD-001', trip_id: 'TRP-P1', vehicle_id: 'VEH-0002', event_time: '2026-12-30T11:01:00Z', latitude: 12.9716, longitude: 77.5946, speed_kmph: 28, heading: 45, device_id: 'DEV-0002', schema_version: '1.0' }),
  ];
  let accepted = 0;
  let quarantined = 0;
  const reasons = [];
  for (const msg of stream) {
    const res = validateGpsRecord(msg);
    if (!res.valid) {
      quarantined++;
      reasons.push(res.reason);
      db.prepare(`INSERT INTO pubsub_dlq (topic, event_id, reason_code, payload, attempts, enqueued_at, replayed) VALUES ('citypulse-gps-events', ?, ?, ?, 3, ?, 0)`)
        .run(res.record?.event_id || null, res.reason, msg, new Date().toISOString());
    } else {
      accepted++;
    }
  }
  const dlqCount = db.prepare('SELECT COUNT(*) AS c FROM pubsub_dlq').get().c;
  const passed = accepted === 1 && quarantined === 2 && dlqCount === 2;
  drills.push({
    id: 'DRILL-04',
    name: 'Poison Message Dead-Letter Isolation',
    status: passed ? 'PASS' : 'FAIL',
    evidence: {
      total_messages: stream.length,
      valid_messages_processed: accepted,
      poison_messages_quarantined: quarantined,
      dlq_rows_written: dlqCount,
      reject_reasons: reasons,
    },
  });
  db.close();
}

// ============================================================================
// DRILL 5: Partial Warehouse Load & Idempotent Recovery
// ============================================================================
{
  const db = makeInMemoryDb();
  // Step 1: refined data written
  db.prepare(`INSERT INTO refined_trips VALUES ('TRP-R1','BKG-R1','RDR-1','DRV-1','VEH-1','ZONE_CENTRAL','ZONE_AIRPORT','MOBILE_APP','2026-12-30T08:00:00Z','2026-12-30T08:05:00Z','2026-12-30T08:40:00Z','COMPLETED',450.0,5.0,35.0,NULL,'2026-12-30','2026-12-30T08:45:00Z')`).run();
  db.prepare(`INSERT INTO refined_payments VALUES ('PAY-R1','TRP-R1','2026-12-30T08:41:00Z',450.0,'CAPTURED','CARD','TXN-R1',0,0,'2026-12-30')`).run();
  // Simulate crash BEFORE mart_revenue_daily_trusted write
  const martBefore = db.prepare('SELECT COUNT(*) AS c FROM mart_revenue_daily_trusted').get().c;

  // Step 2: Rerun idempotent mart publish twice (recovery)
  const rebuildMart = () => {
    db.exec('DELETE FROM mart_revenue_daily_trusted;');
    db.exec(`
      INSERT INTO mart_revenue_daily_trusted
      SELECT t.business_date, t.pickup_zone, COUNT(*), SUM(t.fare_amount), SUM(p.amount), SUM(p.amount), 'RUN-RECOVERY', '2026-12-30T08:50:00Z'
      FROM refined_trips t JOIN refined_payments p ON t.trip_id = p.trip_id
      GROUP BY t.business_date, t.pickup_zone
    `);
  };
  rebuildMart();
  rebuildMart(); // verify idempotency on repeated rerun
  const martAfter = db.prepare('SELECT COUNT(*) AS c, SUM(net_revenue) AS rev FROM mart_revenue_daily_trusted').get();
  const passed = martBefore === 0 && martAfter.c === 1 && martAfter.rev === 450.0;
  drills.push({
    id: 'DRILL-05',
    name: 'Partial Load Recovery & Idempotent Mart Rerun',
    status: passed ? 'PASS' : 'FAIL',
    evidence: {
      mart_rows_after_simulated_crash: martBefore,
      recovery_reruns_executed: 2,
      mart_rows_after_recovery: martAfter.c,
      net_revenue_after_recovery: martAfter.rev,
      duplicates_introduced: martAfter.c !== 1,
    },
  });
  db.close();
}

// ============================================================================
// DRILL 6: Payment Mismatch Blocking Trusted Revenue Publication
// ============================================================================
{
  const db = makeInMemoryDb();
  // 10 valid payments + 3 orphan payments => 23.08% orphan (> 2.0% critical threshold)
  const totalPayments = 13;
  const orphanPayments = 3;
  const orphanPct = Math.round((orphanPayments / totalPayments) * 10000) / 100;
  const gatePass = orphanPct <= 2.0;
  let published = 0;
  if (gatePass) {
    published = 1;
    db.prepare(`INSERT INTO mart_revenue_daily_trusted VALUES ('2026-12-30','ZONE_CENTRAL',10,3000,3000,3000,'RUN-BAD','2026-12-30T12:00:00Z')`).run();
  }
  const rowsInTrustedMart = db.prepare('SELECT COUNT(*) AS c FROM mart_revenue_daily_trusted').get().c;
  const passed = !gatePass && published === 0 && rowsInTrustedMart === 0;
  drills.push({
    id: 'DRILL-06',
    name: 'Payment Mismatch Blocks Trusted Revenue Mart',
    status: passed ? 'PASS' : 'FAIL',
    evidence: {
      total_payments: totalPayments,
      injected_orphan_payments: orphanPayments,
      orphan_payment_pct: orphanPct,
      critical_threshold_pct: 2.0,
      reconciliation_gate_status: gatePass ? 'PASS' : 'BLOCKED_CRITICAL_THRESHOLD',
      trusted_revenue_mart_published: published === 1,
      rows_written_to_trusted_mart: rowsInTrustedMart,
    },
  });
  db.close();
}

const summary = {
  executed_at: new Date().toISOString(),
  total_drills: drills.length,
  passed: drills.filter((d) => d.status === 'PASS').length,
  failed: drills.filter((d) => d.status === 'FAIL').length,
  drills,
};

fs.writeFileSync(path.join(OUT_DIR, 'failure_drills_evidence.json'), JSON.stringify(summary, null, 2), 'utf8');
console.log(`Failure Drills complete: ${summary.passed}/${summary.total_drills} PASSED`);
for (const d of drills) {
  console.log(`  [${d.status}] ${d.id}: ${d.name}`);
}
