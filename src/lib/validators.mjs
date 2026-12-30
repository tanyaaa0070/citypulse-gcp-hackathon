const VALID_ZONES = new Set([
  'ZONE_CENTRAL', 'ZONE_NORTH', 'ZONE_SOUTH', 'ZONE_EAST',
  'ZONE_WEST', 'ZONE_AIRPORT', 'ZONE_TECHPARK', 'ZONE_HARBOR',
]);
const VALID_TRIP_EVENTS = new Set([
  'BOOKED', 'DRIVER_ASSIGNED', 'ARRIVED', 'STARTED', 'COMPLETED', 'CANCELLED',
]);
const VALID_PAYMENT_STATUS = new Set(['CAPTURED', 'PENDING', 'FAILED', 'REFUNDED', 'PARTIAL']);
const VALID_SCHEMA_VERSIONS = new Set(['1.0', '1.1']);

export const STATE_RANK = {
  BOOKED: 1,
  DRIVER_ASSIGNED: 2,
  ARRIVED: 3,
  STARTED: 4,
  COMPLETED: 5,
  CANCELLED: 5,
};

export const ALLOWED_LATENESS_MS = 10 * 60 * 1000; // 10 minutes
export const WINDOW_SIZE_MS = 5 * 60 * 1000; // 5-minute event-time windows

export function parseCsv(text) {
  const lines = text.trim().split(/\r?\n/);
  if (lines.length === 0) return [];
  const headers = splitCsvLine(lines[0]);
  const rows = [];
  for (let i = 1; i < lines.length; i++) {
    if (!lines[i].trim()) continue;
    const cols = splitCsvLine(lines[i]);
    const obj = {};
    for (let j = 0; j < headers.length; j++) {
      obj[headers[j]] = cols[j] ?? '';
    }
    rows.push(obj);
  }
  return rows;
}

function splitCsvLine(line) {
  const result = [];
  let cur = '';
  let inQuotes = false;
  for (let i = 0; i < line.length; i++) {
    const ch = line[i];
    if (inQuotes) {
      if (ch === '"' && line[i + 1] === '"') {
        cur += '"';
        i++;
      } else if (ch === '"') {
        inQuotes = false;
      } else {
        cur += ch;
      }
    } else if (ch === '"') {
      inQuotes = true;
    } else if (ch === ',') {
      result.push(cur);
      cur = '';
    } else {
      cur += ch;
    }
  }
  result.push(cur);
  return result;
}

export function validateGpsRecord(rawLine) {
  let obj;
  try {
    obj = typeof rawLine === 'string' ? JSON.parse(rawLine) : rawLine;
  } catch {
    return { valid: false, reason: 'MALFORMED_JSON', record: null };
  }
  if (!obj || typeof obj !== 'object') {
    return { valid: false, reason: 'MALFORMED_JSON', record: null };
  }
  const required = ['event_id', 'trip_id', 'vehicle_id', 'event_time', 'latitude', 'longitude', 'speed_kmph', 'heading', 'device_id'];
  for (const field of required) {
    if (obj[field] === undefined || obj[field] === null || obj[field] === '') {
      return { valid: false, reason: `MISSING_REQUIRED_FIELD:${field}`, record: obj };
    }
  }
  if (obj.schema_version && !VALID_SCHEMA_VERSIONS.has(String(obj.schema_version))) {
    return { valid: false, reason: 'UNSUPPORTED_SCHEMA_VERSION', record: obj };
  }
  const evtMs = Date.parse(obj.event_time);
  if (Number.isNaN(evtMs)) {
    return { valid: false, reason: 'INVALID_TIMESTAMP', record: obj };
  }
  const lat = Number(obj.latitude);
  const lon = Number(obj.longitude);
  if (Number.isNaN(lat) || Number.isNaN(lon) || lat < 12.7 || lat > 13.3 || lon < 77.3 || lon > 77.9) {
    return { valid: false, reason: 'INVALID_COORDINATE_RANGE', record: obj };
  }
  const speed = Number(obj.speed_kmph);
  if (Number.isNaN(speed) || speed < 0 || speed > 140) {
    return { valid: false, reason: 'INVALID_SPEED_VALUE', record: obj };
  }
  const heading = Number(obj.heading);
  if (Number.isNaN(heading) || heading < 0 || heading > 360) {
    return { valid: false, reason: 'INVALID_HEADING_VALUE', record: obj };
  }
  return { valid: true, reason: null, record: obj };
}

export function validateTripStreamEvent(rawLine) {
  let obj;
  try {
    obj = typeof rawLine === 'string' ? JSON.parse(rawLine) : rawLine;
  } catch {
    return { valid: false, reason: 'MALFORMED_JSON', record: null };
  }
  if (!obj || typeof obj !== 'object' || !obj.payload || typeof obj.payload !== 'object') {
    return { valid: false, reason: 'MISSING_REQUIRED_FIELD:payload', record: obj };
  }
  if (!obj.event_id || !obj.event_type || !obj.event_time) {
    return { valid: false, reason: 'MISSING_REQUIRED_FIELD:envelope', record: obj };
  }
  if (obj.schema_version && !VALID_SCHEMA_VERSIONS.has(String(obj.schema_version))) {
    return { valid: false, reason: 'UNSUPPORTED_SCHEMA_VERSION', record: obj };
  }
  if (!VALID_TRIP_EVENTS.has(obj.event_type)) {
    return { valid: false, reason: 'UNSUPPORTED_EVENT_TYPE', record: obj };
  }
  const evtMs = Date.parse(obj.event_time);
  if (Number.isNaN(evtMs)) {
    return { valid: false, reason: 'INVALID_TIMESTAMP', record: obj };
  }
  const p = obj.payload;
  if (!p.trip_id || !p.pickup_zone || !p.drop_zone) {
    return { valid: false, reason: 'MISSING_REQUIRED_FIELD:payload_ids', record: obj };
  }
  if (!VALID_ZONES.has(p.pickup_zone) || !VALID_ZONES.has(p.drop_zone)) {
    return { valid: false, reason: 'INVALID_SERVICE_ZONE', record: obj };
  }
  return { valid: true, reason: null, record: obj };
}

export function validatePaymentRecord(p) {
  if (!p.payment_id || !p.trip_id || !p.payment_time) {
    return { valid: false, reason: 'MISSING_REQUIRED_FIELD:payment', record: p };
  }
  const amt = Number(p.amount);
  if (Number.isNaN(amt) || amt < 0 || amt > 50000) {
    return { valid: false, reason: 'INVALID_MONETARY_AMOUNT', record: p };
  }
  if (!VALID_PAYMENT_STATUS.has(p.payment_status)) {
    return { valid: false, reason: 'INVALID_PAYMENT_STATUS', record: p };
  }
  return { valid: true, reason: null, record: p };
}

export function floorToWindowStart(isoTime, windowMs = WINDOW_SIZE_MS) {
  const ms = Date.parse(isoTime);
  return new Date(Math.floor(ms / windowMs) * windowMs).toISOString();
}
