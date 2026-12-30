-- ============================================================================
-- CityPulse BigQuery Idempotent MERGE & Trip Lifecycle Reconstruction
-- Supports parameterized date-range backfill (Advanced Extension B)
-- ============================================================================

DECLARE backfill_start DATE DEFAULT DATE '2026-12-28';
DECLARE backfill_end   DATE DEFAULT DATE '2026-12-30';

MERGE `citypulse_refined.trip_lifecycle` T
USING (
  WITH deduped AS (
    SELECT
      *,
      ROW_NUMBER() OVER (
        PARTITION BY event_id
        ORDER BY processing_time ASC
      ) AS rn
    FROM `citypulse_raw.trip_stream_events`
    WHERE DATE(event_time) BETWEEN backfill_start AND backfill_end
  ),
  ranked AS (
    SELECT
      trip_id,
      event_id,
      event_type,
      event_time,
      source_seq,
      pickup_zone,
      drop_zone,
      booking_channel,
      CASE event_type
        WHEN 'BOOKED' THEN 1
        WHEN 'DRIVER_ASSIGNED' THEN 2
        WHEN 'ARRIVED' THEN 3
        WHEN 'STARTED' THEN 4
        WHEN 'COMPLETED' THEN 5
        WHEN 'CANCELLED' THEN 5
        ELSE 0
      END AS state_rank,
      MIN(IF(event_type = 'BOOKED', event_time, NULL)) OVER (PARTITION BY trip_id) AS booked_time,
      MIN(IF(event_type = 'DRIVER_ASSIGNED', event_time, NULL)) OVER (PARTITION BY trip_id) AS assigned_time,
      MIN(IF(event_type = 'ARRIVED', event_time, NULL)) OVER (PARTITION BY trip_id) AS arrived_time,
      MIN(IF(event_type = 'STARTED', event_time, NULL)) OVER (PARTITION BY trip_id) AS started_time,
      MAX(IF(event_type = 'COMPLETED', event_time, NULL)) OVER (PARTITION BY trip_id) AS completed_time,
      MAX(IF(event_type = 'CANCELLED', event_time, NULL)) OVER (PARTITION BY trip_id) AS cancelled_time,
      COUNT(*) OVER (PARTITION BY trip_id) AS event_count
    FROM deduped
    WHERE rn = 1
  ),
  latest_state AS (
    SELECT *
    FROM ranked
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY trip_id
      ORDER BY state_rank DESC, event_time DESC, source_seq DESC, event_id DESC
    ) = 1
  )
  SELECT
    trip_id,
    event_type AS reconstructed_status,
    event_id AS last_event_id,
    event_time AS last_event_time,
    source_seq AS last_source_seq,
    event_count,
    CASE
      WHEN completed_time < started_time THEN TRUE
      WHEN started_time < booked_time THEN TRUE
      WHEN cancelled_time IS NOT NULL AND completed_time IS NOT NULL THEN TRUE
      ELSE FALSE
    END AS has_impossible_sequence,
    CASE
      WHEN completed_time < started_time THEN 'COMPLETED_BEFORE_STARTED'
      WHEN started_time < booked_time THEN 'STARTED_BEFORE_BOOKED'
      WHEN cancelled_time IS NOT NULL AND completed_time IS NOT NULL THEN 'CANCELLED_AFTER_COMPLETED'
      ELSE NULL
    END AS sequence_flag,
    pickup_zone,
    drop_zone,
    booking_channel,
    booked_time,
    assigned_time,
    arrived_time,
    started_time,
    completed_time,
    cancelled_time,
    ROUND(TIMESTAMP_DIFF(arrived_time, booked_time, SECOND) / 60.0, 2) AS pickup_wait_min,
    ROUND(TIMESTAMP_DIFF(completed_time, started_time, SECOND) / 60.0, 2) AS trip_duration_min,
    DATE(COALESCE(booked_time, event_time)) AS business_date,
    CURRENT_TIMESTAMP() AS updated_at
  FROM latest_state
) S
ON T.trip_id = S.trip_id
WHEN MATCHED AND (
  CASE S.reconstructed_status
    WHEN 'BOOKED' THEN 1 WHEN 'DRIVER_ASSIGNED' THEN 2 WHEN 'ARRIVED' THEN 3
    WHEN 'STARTED' THEN 4 WHEN 'COMPLETED' THEN 5 WHEN 'CANCELLED' THEN 5 ELSE 0
  END >=
  CASE T.reconstructed_status
    WHEN 'BOOKED' THEN 1 WHEN 'DRIVER_ASSIGNED' THEN 2 WHEN 'ARRIVED' THEN 3
    WHEN 'STARTED' THEN 4 WHEN 'COMPLETED' THEN 5 WHEN 'CANCELLED' THEN 5 ELSE 0
  END
) THEN
  UPDATE SET
    reconstructed_status = S.reconstructed_status,
    last_event_id = S.last_event_id,
    last_event_time = S.last_event_time,
    last_source_seq = S.last_source_seq,
    event_count = S.event_count,
    has_impossible_sequence = S.has_impossible_sequence,
    sequence_flag = S.sequence_flag,
    pickup_wait_min = S.pickup_wait_min,
    trip_duration_min = S.trip_duration_min,
    updated_at = S.updated_at
WHEN NOT MATCHED THEN
  INSERT ROW;
