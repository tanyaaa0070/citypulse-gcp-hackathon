-- ============================================================================
-- CityPulse BigQuery Advanced Analytics: Geospatial & Cost Comparison
-- Covers Advanced Extension D (GEOGRAPHY) and Mission G (bytes processed)
-- ============================================================================

-- 1. Geospatial: Detect GPS pings outside the synthetic metro bounding polygon
WITH metro_bounds AS (
  SELECT ST_GEOGFROMTEXT(
    'POLYGON((77.3 12.7, 77.9 12.7, 77.9 13.3, 77.3 13.3, 77.3 12.7))'
  ) AS geom
)
SELECT
  g.business_date,
  g.vehicle_id,
  COUNT(*) AS total_pings,
  COUNTIF(NOT ST_CONTAINS(m.geom, ST_GEOGPOINT(g.longitude, g.latitude))) AS out_of_zone_pings
FROM `citypulse_refined.gps_events` g
CROSS JOIN metro_bounds m
WHERE g.business_date = DATE '2026-12-30'
GROUP BY g.business_date, g.vehicle_id
HAVING out_of_zone_pings > 0
ORDER BY out_of_zone_pings DESC;

-- 2. Cost Engineering: Compare partition-filtered vs. broad scan using dry-run
-- Broad scan (anti-pattern - high bytes processed):
SELECT COUNT(*), AVG(speed_kmph)
FROM `citypulse_refined.gps_events`;

-- Partition-filtered + clustered query (recommended):
SELECT COUNT(*), AVG(speed_kmph)
FROM `citypulse_refined.gps_events`
WHERE business_date = DATE '2026-12-30'
  AND vehicle_id = 'VEH-0001';

-- 3. Inspect actual BigQuery bytes processed via INFORMATION_SCHEMA
SELECT
  job_id,
  creation_time,
  total_bytes_processed,
  ROUND(total_bytes_processed / POW(1024, 2), 2) AS mb_processed,
  total_slot_ms,
  LEFT(query, 120) AS query_snippet
FROM `region-us`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)
  AND statement_type = 'SELECT'
ORDER BY total_bytes_processed DESC
LIMIT 20;
