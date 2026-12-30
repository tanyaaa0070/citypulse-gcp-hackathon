import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(__dirname, '..');
const LAKE_RAW = path.join(ROOT, 'data_lake', 'raw');
const INGESTION_DATE = '2026-12-30';
const BATCH_ID = 'BATCH-20261230-001';

// Deterministic PRNG (Mulberry32) for reproducible hackathon datasets
function mulberry32(seed) {
  let a = seed >>> 0;
  return function () {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
const rand = mulberry32(20261230);
const pick = (arr) => arr[Math.floor(rand() * arr.length)];
const randInt = (min, max) => Math.floor(rand() * (max - min + 1)) + min;
const round2 = (n) => Math.round(n * 100) / 100;
const round5 = (n) => Math.round(n * 100000) / 100000;

const ZONES = [
  { id: 'ZONE_CENTRAL', lat: 12.9716, lon: 77.5946, weight: 0.20 },
  { id: 'ZONE_TECHPARK', lat: 12.9352, lon: 77.6945, weight: 0.16 },
  { id: 'ZONE_AIRPORT', lat: 13.1986, lon: 77.7066, weight: 0.12 },
  { id: 'ZONE_NORTH', lat: 13.0600, lon: 77.5800, weight: 0.11 },
  { id: 'ZONE_SOUTH', lat: 12.8800, lon: 77.5950, weight: 0.12 },
  { id: 'ZONE_EAST', lat: 12.9700, lon: 77.7400, weight: 0.10 },
  { id: 'ZONE_WEST', lat: 12.9700, lon: 77.5000, weight: 0.10 },
  { id: 'ZONE_HARBOR', lat: 12.8300, lon: 77.6500, weight: 0.09 },
];

const ZONE_MAP = Object.fromEntries(ZONES.map((z) => [z.id, z]));
const VEHICLE_TYPES = ['EV_SEDAN', 'SEDAN', 'SUV', 'AUTO_EV', 'SHUTTLE_VAN'];
const CHANNELS = ['MOBILE_APP', 'WEB', 'KIOSK', 'PARTNER_API'];
const DRIVER_TYPES = ['FULL_TIME', 'PART_TIME', 'FLEET_PARTNER'];
const PAYMENT_METHODS = ['CARD', 'UPI', 'WALLET', 'CASH', 'CORPORATE'];
const INCIDENT_TYPES = ['TRAFFIC_DELAY', 'VEHICLE_BREAKDOWN', 'ROUTE_DEVIATION', 'SAFETY_ALERT', 'GPS_SIGNAL_LOSS'];
const SEVERITIES = ['LOW', 'MEDIUM', 'HIGH', 'CRITICAL'];

function pickWeightedZone() {
  const r = rand();
  let acc = 0;
  for (const z of ZONES) {
    acc += z.weight;
    if (r <= acc) return z.id;
  }
  return ZONES[0].id;
}

function ensureDir(p) {
  fs.mkdirSync(p, { recursive: true });
}

function rawObjectPath(source, filename) {
  const dir = path.join(LAKE_RAW, source, `ingestion_date=${INGESTION_DATE}`, `batch_id=${BATCH_ID}`);
  ensureDir(dir);
  return path.join(dir, filename);
}

function writeWithManifest(source, filename, content, recordCount) {
  const fullPath = rawObjectPath(source, filename);
  fs.writeFileSync(fullPath, content, 'utf8');
  const buf = Buffer.from(content, 'utf8');
  const sha256 = crypto.createHash('sha256').update(buf).digest('hex');
  return {
    object_uri: `gs://citypulse-raw-landing/${source}/ingestion_date=${INGESTION_DATE}/batch_id=${BATCH_ID}/${filename}`,
    local_path: path.relative(ROOT, fullPath).replace(/\\/g, '/'),
    source,
    ingestion_date: INGESTION_DATE,
    batch_id: BATCH_ID,
    bytes: buf.length,
    record_count: recordCount,
    sha256_checksum: sha256,
    ingested_at: new Date('2026-12-30T06:00:00Z').toISOString(),
    processing_state: 'LANDED',
  };
}

function csvEscape(val) {
  if (val === null || val === undefined) return '';
  const s = String(val);
  if (s.includes(',') || s.includes('"') || s.includes('\n')) {
    return `"${s.replace(/"/g, '""')}"`;
  }
  return s;
}

function toCsv(headers, rows) {
  const lines = [headers.join(',')];
  for (const row of rows) {
    lines.push(headers.map((h) => csvEscape(row[h])).join(','));
  }
  return lines.join('\n') + '\n';
}

console.log('Generating CityPulse synthetic datasets (target scale: 25,000 trips, 55,000+ GPS events)...');
const manifestEntries = [];

// 1. Vehicles (600)
const NUM_VEHICLES = 600;
const vehicles = [];
for (let i = 1; i <= NUM_VEHICLES; i++) {
  const vtype = pick(VEHICLE_TYPES);
  const cap = vtype === 'SHUTTLE_VAN' ? 12 : vtype === 'SUV' ? 6 : vtype === 'AUTO_EV' ? 3 : 4;
  vehicles.push({
    vehicle_id: `VEH-${String(i).padStart(4, '0')}`,
    vehicle_type: vtype,
    capacity: cap,
    service_zone: pick(ZONES).id,
    active_flag: rand() < 0.94 ? 'true' : 'false',
  });
}
manifestEntries.push(
  writeWithManifest('vehicles', 'vehicles.csv', toCsv(['vehicle_id', 'vehicle_type', 'capacity', 'service_zone', 'active_flag'], vehicles), vehicles.length)
);

// 2. Drivers (750)
const NUM_DRIVERS = 750;
const drivers = [];
for (let i = 1; i <= NUM_DRIVERS; i++) {
  drivers.push({
    driver_id: `DRV-${String(i).padStart(4, '0')}`,
    driver_type: pick(DRIVER_TYPES),
    home_zone: pick(ZONES).id,
    active_flag: rand() < 0.93 ? 'true' : 'false',
  });
}
manifestEntries.push(
  writeWithManifest('drivers', 'drivers.csv', toCsv(['driver_id', 'driver_type', 'home_zone', 'active_flag'], drivers), drivers.length)
);

// 3. Trips (25,000) across 3 business days (2026-12-28 to 2026-12-30)
const NUM_TRIPS = 25000;
const BASE_MS = Date.parse('2026-12-28T00:00:00Z');
const SPAN_MS = 3 * 24 * 60 * 60 * 1000 - 2 * 60 * 60 * 1000; // leave room for trip duration

const trips = [];
const payments = [];
const gpsLines = [];
const streamEventLines = [];
const incidents = [];

let gpsSeq = 1;
let paySeq = 1;
let evtSeq = 1;
let incSeq = 1;

const gpsSamplesForDup = [];

for (let i = 1; i <= NUM_TRIPS; i++) {
  const tripId = `TRP-${String(i).padStart(6, '0')}`;
  const bookingId = `BKG-${String(i).padStart(6, '0')}`;
  const riderId = `RDR-${String(randInt(1000, 12000)).padStart(5, '0')}`;
  const driver = pick(drivers);
  const vehicle = pick(vehicles);
  const pickupZone = pickWeightedZone();
  const dropZone = pick(ZONES).id;
  const channel = pick(CHANNELS);

  // Cluster demand slightly toward daytime hours
  const bookingMs = BASE_MS + Math.floor(rand() * SPAN_MS);
  const waitSec = randInt(90, 900); // 1.5 - 15 min pickup wait
  const durSec = randInt(360, 3600); // 6 - 60 min trip duration
  const statusRoll = rand();

  let tripStatus = 'COMPLETED';
  let cancelStage = null;
  if (statusRoll < 0.14) {
    tripStatus = 'CANCELLED';
    cancelStage = rand() < 0.45 ? 'BOOKED' : rand() < 0.8 ? 'DRIVER_ASSIGNED' : 'ARRIVED';
  } else if (statusRoll < 0.17) {
    tripStatus = 'STARTED';
  }

  const bookingTime = new Date(bookingMs).toISOString();
  const assignedMs = bookingMs + randInt(20, 150) * 1000;
  const arrivedMs = bookingMs + waitSec * 1000;
  const startMs = arrivedMs + randInt(30, 180) * 1000;
  const endMs = startMs + durSec * 1000;

  const tripStartTime = tripStatus === 'CANCELLED' ? '' : new Date(startMs).toISOString();
  const tripEndTime = tripStatus === 'COMPLETED' ? new Date(endMs).toISOString() : '';

  const baseFare = round2(65 + (durSec / 60) * (9 + rand() * 5) + (pickupZone === 'ZONE_AIRPORT' || dropZone === 'ZONE_AIRPORT' ? 180 : 0));
  const fareAmount = tripStatus === 'CANCELLED' ? (cancelStage === 'ARRIVED' ? 40 : 0) : baseFare;

  trips.push({
    trip_id: tripId,
    booking_id: bookingId,
    rider_id: riderId,
    driver_id: driver.driver_id,
    vehicle_id: vehicle.vehicle_id,
    pickup_zone: pickupZone,
    drop_zone: dropZone,
    booking_channel: channel,
    booking_time: bookingTime,
    trip_start_time: tripStartTime,
    trip_end_time: tripEndTime,
    trip_status: tripStatus,
    fare_amount: fareAmount,
  });

  // Generate lifecycle stream events for first 3,000 trips (producing ~15,000+ ordered/out-of-order events)
  if (i <= 3000) {
    const lifecycle = [];
    lifecycle.push({ type: 'BOOKED', t: bookingMs, seq: 1 });
    if (tripStatus !== 'CANCELLED' || cancelStage === 'DRIVER_ASSIGNED' || cancelStage === 'ARRIVED') {
      lifecycle.push({ type: 'DRIVER_ASSIGNED', t: assignedMs, seq: 2 });
    }
    if (tripStatus !== 'CANCELLED' || cancelStage === 'ARRIVED') {
      lifecycle.push({ type: 'ARRIVED', t: arrivedMs, seq: 3 });
    }
    if (tripStatus === 'STARTED' || tripStatus === 'COMPLETED') {
      lifecycle.push({ type: 'STARTED', t: startMs, seq: 4 });
    }
    if (tripStatus === 'COMPLETED') {
      lifecycle.push({ type: 'COMPLETED', t: endMs, seq: 5 });
    }
    if (tripStatus === 'CANCELLED') {
      const cancelT = cancelStage === 'BOOKED' ? bookingMs + 60000 : cancelStage === 'DRIVER_ASSIGNED' ? assignedMs + 90000 : arrivedMs + 60000;
      lifecycle.push({ type: 'CANCELLED', t: cancelT, seq: 5 });
    }

    // Inject impossible sequence in ~0.4% of trips (COMPLETED before STARTED)
    if (tripStatus === 'COMPLETED' && rand() < 0.004) {
      const startedEvt = lifecycle.find((e) => e.type === 'STARTED');
      const completedEvt = lifecycle.find((e) => e.type === 'COMPLETED');
      if (startedEvt && completedEvt) {
        completedEvt.t = startedEvt.t - 120000;
      }
    }

    for (const st of lifecycle) {
      // Simulate out-of-order publish_time for ~4% of events
      const outOfOrderDelaySec = rand() < 0.04 ? randInt(120, 900) : randInt(1, 25);
      const evt = {
        event_id: `EVT-${String(evtSeq++).padStart(7, '0')}`,
        event_type: st.type,
        event_time: new Date(st.t).toISOString(),
        publish_time: new Date(st.t + outOfOrderDelaySec * 1000).toISOString(),
        schema_version: '1.0',
        payload: {
          trip_id: tripId,
          booking_id: bookingId,
          rider_id: riderId,
          driver_id: driver.driver_id,
          vehicle_id: vehicle.vehicle_id,
          pickup_zone: pickupZone,
          drop_zone: dropZone,
          booking_channel: channel,
          source_seq: st.seq,
          estimated_fare: fareAmount,
        },
      };
      streamEventLines.push(JSON.stringify(evt));
      // Replay duplicate ~1.2% of lifecycle events
      if (rand() < 0.012) {
        streamEventLines.push(JSON.stringify(evt));
      }
    }
  }

  // Generate 2–3 GPS pings per trip (~55,000+ records)
  const pings = tripStatus === 'CANCELLED' ? 1 : rand() < 0.6 ? 2 : 3;
  const pZone = ZONE_MAP[pickupZone];
  const dZone = ZONE_MAP[dropZone];
  for (let p = 0; p < pings; p++) {
    const frac = pings === 1 ? 0 : p / (pings - 1);
    const tMs = tripStatus === 'CANCELLED' ? bookingMs + 30000 : startMs + Math.floor(frac * durSec * 1000);
    let lat = round5(pZone.lat + (dZone.lat - pZone.lat) * frac + (rand() - 0.5) * 0.02);
    let lon = round5(pZone.lon + (dZone.lon - pZone.lon) * frac + (rand() - 0.5) * 0.02);
    let speed = round2(tripStatus === 'CANCELLED' ? rand() * 10 : 12 + rand() * 65);
    const heading = randInt(0, 359);
    const anomalyRoll = rand();

    // Inject late arrival (outside 10-min allowed lateness) in ~2.5% of GPS pings
    const isLate = rand() < 0.025;
    const pubDelaySec = isLate ? randInt(720, 3600) : randInt(2, 120);

    const rec = {
      event_id: `GPS-${String(gpsSeq++).padStart(7, '0')}`,
      trip_id: tripId,
      vehicle_id: vehicle.vehicle_id,
      event_time: new Date(tMs).toISOString(),
      publish_time: new Date(tMs + pubDelaySec * 1000).toISOString(),
      latitude: lat,
      longitude: lon,
      speed_kmph: speed,
      heading,
      device_id: `DEV-${vehicle.vehicle_id.slice(4)}`,
      schema_version: '1.0',
    };

    if (anomalyRoll < 0.008) {
      // Invalid coordinate outside synthetic metro bounds
      rec.latitude = round5(95.12345);
      rec.longitude = round5(200.54321);
    } else if (anomalyRoll < 0.013) {
      // Invalid speed
      rec.speed_kmph = -25.5;
    } else if (anomalyRoll < 0.016) {
      // Unsupported schema version
      rec.schema_version = '9.9';
    } else if (anomalyRoll < 0.018) {
      // Missing required field
      delete rec.device_id;
    }

    gpsLines.push(JSON.stringify(rec));
    if (p === 0 && gpsSamplesForDup.length < 700 && rand() < 0.04) {
      gpsSamplesForDup.push(rec);
    }
  }

  // Payments for completed trips (and arrival-fee cancellations)
  if (fareAmount > 0) {
    const payRoll = rand();
    if (payRoll < 0.012) {
      // Unpaid trip (intentionally omit payment)
    } else {
      let amt = fareAmount;
      let pStatus = 'CAPTURED';
      if (payRoll < 0.028) {
        // Partially paid
        amt = round2(fareAmount * (0.4 + rand() * 0.4));
        pStatus = 'PARTIAL';
      } else if (payRoll < 0.036) {
        // Overpaid
        amt = round2(fareAmount * (1.1 + rand() * 0.2));
      }
      const payTime = new Date((tripStatus === 'COMPLETED' ? endMs : arrivedMs) + randInt(10, 600) * 1000).toISOString();
      const payRec = {
        payment_id: `PAY-${String(paySeq++).padStart(7, '0')}`,
        trip_id: tripId,
        payment_time: payTime,
        amount: amt,
        payment_status: pStatus,
        payment_method: pick(PAYMENT_METHODS),
        transaction_reference: `TXN-${crypto.createHash('md5').update(`${tripId}-${paySeq}`).digest('hex').slice(0, 10).toUpperCase()}`,
      };
      payments.push(payRec);

      // Duplicate payment (~0.6%)
      if (rand() < 0.006) {
        payments.push({
          ...payRec,
          payment_id: `PAY-${String(paySeq++).padStart(7, '0')}`,
          transaction_reference: `TXN-DUP-${payRec.transaction_reference.slice(4)}`,
        });
      }
    }
  }

  // Service incidents (~4.8% of trips)
  if (rand() < 0.048) {
    const sev = pick(SEVERITIES);
    const incMs = tripStatus === 'CANCELLED' ? bookingMs + 60000 : startMs + randInt(60, Math.max(120, durSec - 60)) * 1000;
    const resStatus = rand() < 0.82 ? 'RESOLVED' : rand() < 0.94 ? 'IN_PROGRESS' : 'OPEN';
    const resMin = resStatus === 'RESOLVED' ? randInt(3, sev === 'CRITICAL' ? 45 : 25) : '';
    incidents.push({
      incident_id: `INC-${String(incSeq++).padStart(6, '0')}`,
      trip_id: tripId,
      incident_time: new Date(incMs).toISOString(),
      incident_type: pick(INCIDENT_TYPES),
      severity: sev,
      resolution_status: resStatus,
      resolution_minutes: resMin,
    });
  }
}

// Add duplicate GPS events
for (const d of gpsSamplesForDup) {
  gpsLines.push(JSON.stringify(d));
}

// Inject a few malformed JSON lines in gps_events.json (poison messages)
gpsLines.push('{malformed_json: true, "event_id": "GPS-BAD-001"');
gpsLines.push('NOT_JSON_AT_ALL_CORRUPT_PAYLOAD');
gpsLines.push('{"event_id":"GPS-BAD-002","trip_id":"TRP-000001","latitude":12.97}');

// Inject orphan payments (linked to unknown trips, ~0.35% — below critical threshold for baseline green run)
for (let o = 1; o <= 75; o++) {
  payments.push({
    payment_id: `PAY-ORPHAN-${String(o).padStart(4, '0')}`,
    trip_id: `TRP-UNKNOWN-${String(o).padStart(4, '0')}`,
    payment_time: new Date(BASE_MS + randInt(0, SPAN_MS)).toISOString(),
    amount: round2(120 + rand() * 450),
    payment_status: 'CAPTURED',
    payment_method: pick(PAYMENT_METHODS),
    transaction_reference: `TXN-ORP-${String(o).padStart(6, '0')}`,
  });
}

manifestEntries.push(
  writeWithManifest(
    'trips',
    'trips.csv',
    toCsv(
      ['trip_id', 'booking_id', 'rider_id', 'driver_id', 'vehicle_id', 'pickup_zone', 'drop_zone', 'booking_channel', 'booking_time', 'trip_start_time', 'trip_end_time', 'trip_status', 'fare_amount'],
      trips
    ),
    trips.length
  )
);

manifestEntries.push(
  writeWithManifest(
    'payments',
    'payments.csv',
    toCsv(['payment_id', 'trip_id', 'payment_time', 'amount', 'payment_status', 'payment_method', 'transaction_reference'], payments),
    payments.length
  )
);

manifestEntries.push(
  writeWithManifest(
    'service_incidents',
    'service_incidents.csv',
    toCsv(['incident_id', 'trip_id', 'incident_time', 'incident_type', 'severity', 'resolution_status', 'resolution_minutes'], incidents),
    incidents.length
  )
);

manifestEntries.push(
  writeWithManifest('gps_events', 'gps_events.json', gpsLines.join('\n') + '\n', gpsLines.length)
);

manifestEntries.push(
  writeWithManifest('stream_events', 'stream_events.json', streamEventLines.join('\n') + '\n', streamEventLines.length)
);

// Write raw landing manifest
const manifestPath = path.join(ROOT, 'data_lake', 'manifests', `manifest_${BATCH_ID}.json`);
ensureDir(path.dirname(manifestPath));
const manifest = {
  batch_id: BATCH_ID,
  ingestion_date: INGESTION_DATE,
  generated_at: new Date().toISOString(),
  synthetic_data_only: true,
  no_real_pii: true,
  gcs_lifecycle_policy: {
    raw_standard_to_nearline_days: 30,
    raw_nearline_to_coldline_days: 90,
    raw_delete_days: 365,
    quarantine_delete_days: 180,
    object_versioning: true,
  },
  objects: manifestEntries,
};
fs.writeFileSync(manifestPath, JSON.stringify(manifest, null, 2), 'utf8');

console.log('Raw landing complete:');
for (const m of manifestEntries) {
  console.log(`  - ${m.source.padEnd(18)} ${String(m.record_count).padStart(7)} records | ${(m.bytes / 1024 / 1024).toFixed(2)} MB | sha256=${m.sha256_checksum.slice(0, 12)}...`);
}
console.log(`Manifest saved: ${manifestPath}`);
