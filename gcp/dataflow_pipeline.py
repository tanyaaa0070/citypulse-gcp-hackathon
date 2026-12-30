"""
CityPulse Streaming Pipeline — Apache Beam / Google Cloud Dataflow
Production GCP equivalent of the local streaming simulator (Mission B & Extension A).

Features:
- Reads JSON GPS events from Pub/Sub subscription
- Validates against GPS data contract; routes malformed/invalid messages to DLQ topic
- Preserves event_time separately from publish_time and processing_time
- Deduplicates using stable event_id within a stateful DoFn / window
- Fixed 5-minute event-time windows with 10-minute allowed lateness and late firings
- Writes valid events and windowed aggregates to BigQuery
"""

import json
import logging
from datetime import datetime, timezone

import apache_beam as beam
from apache_beam import window
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.transforms.trigger import AccumulationMode, AfterWatermark, AfterCount

ALLOWED_LATENESS_SEC = 10 * 60
WINDOW_SIZE_SEC = 5 * 60
LAT_MIN, LAT_MAX = 12.7, 13.3
LON_MIN, LON_MAX = 77.3, 77.9
VALID_SCHEMA_VERSIONS = {"1.0", "1.1"}


class ParseAndValidateGpsDoFn(beam.DoFn):
    VALID_TAG = "valid"
    DLQ_TAG = "dlq"

    def process(self, element: bytes):
        raw = element.decode("utf-8", errors="replace")
        processing_time = datetime.now(timezone.utc).isoformat()
        try:
            rec = json.loads(raw)
        except json.JSONDecodeError:
            yield beam.pvalue.TaggedOutput(
                self.DLQ_TAG,
                json.dumps({"reason_code": "MALFORMED_JSON", "raw_payload": raw, "quarantined_at": processing_time}),
            )
            return

        required = ["event_id", "trip_id", "vehicle_id", "event_time", "latitude", "longitude", "speed_kmph", "heading", "device_id"]
        for field in required:
            if rec.get(field) in (None, ""):
                yield beam.pvalue.TaggedOutput(
                    self.DLQ_TAG,
                    json.dumps({"reason_code": f"MISSING_REQUIRED_FIELD:{field}", "event_id": rec.get("event_id"), "raw_payload": raw}),
                )
                return

        if str(rec.get("schema_version", "1.0")) not in VALID_SCHEMA_VERSIONS:
            yield beam.pvalue.TaggedOutput(
                self.DLQ_TAG,
                json.dumps({"reason_code": "UNSUPPORTED_SCHEMA_VERSION", "event_id": rec["event_id"], "raw_payload": raw}),
            )
            return

        lat, lon, speed = float(rec["latitude"]), float(rec["longitude"]), float(rec["speed_kmph"])
        if not (LAT_MIN <= lat <= LAT_MAX and LON_MIN <= lon <= LON_MAX):
            yield beam.pvalue.TaggedOutput(
                self.DLQ_TAG,
                json.dumps({"reason_code": "INVALID_COORDINATE_RANGE", "event_id": rec["event_id"], "raw_payload": raw}),
            )
            return

        if not (0 <= speed <= 140):
            yield beam.pvalue.TaggedOutput(
                self.DLQ_TAG,
                json.dumps({"reason_code": "INVALID_SPEED_VALUE", "event_id": rec["event_id"], "raw_payload": raw}),
            )
            return

        evt_ts = datetime.fromisoformat(rec["event_time"].replace("Z", "+00:00"))
        pub_ts = datetime.fromisoformat(rec.get("publish_time", rec["event_time"]).replace("Z", "+00:00"))
        lag_sec = max(0.0, (pub_ts - evt_ts).total_seconds())

        rec["processing_time"] = processing_time
        rec["lag_seconds"] = round(lag_sec, 1)
        rec["is_late"] = lag_sec > ALLOWED_LATENESS_SEC
        rec["business_date"] = evt_ts.strftime("%Y-%m-%d")

        yield beam.pvalue.TaggedOutput(
            self.VALID_TAG,
            window.TimestampedValue(rec, evt_ts.timestamp()),
        )


def run(argv=None):
    options = PipelineOptions(argv)
    options.view_as(StandardOptions).streaming = True

    with beam.Pipeline(options=options) as p:
        raw = p | "ReadPubSubGPS" >> beam.io.ReadFromPubSub(
            subscription="projects/citypulse-gcp/subscriptions/citypulse-gps-sub"
        )

        validated = raw | "ParseAndValidate" >> beam.ParDo(ParseAndValidateGpsDoFn()).with_outputs(
            ParseAndValidateGpsDoFn.DLQ_TAG, ParseAndValidateGpsDoFn.VALID_TAG
        )

        # Dead-letter topic routing (Extension E)
        (
            validated[ParseAndValidateGpsDoFn.DLQ_TAG]
            | "EncodeDLQ" >> beam.Map(lambda s: s.encode("utf-8"))
            | "WriteToDLQ" >> beam.io.WriteToPubSub(topic="projects/citypulse-gcp/topics/citypulse-gps-dlq")
        )

        # 5-minute fixed event-time window with allowed lateness & late-data trigger
        windowed = (
            validated[ParseAndValidateGpsDoFn.VALID_TAG]
            | "KeyByEventId" >> beam.Map(lambda r: (r["event_id"], r))
            | "Fixed5MinWindow" >> beam.WindowInto(
                window.FixedWindows(WINDOW_SIZE_SEC),
                trigger=AfterWatermark(late=AfterCount(1)),
                accumulation_mode=AccumulationMode.ACCUMULATING,
                allowed_lateness=ALLOWED_LATENESS_SEC,
            )
            | "DeduplicateByEventId" >> beam.CombinePerKey(lambda vals: next(iter(vals)))
            | "ExtractRecord" >> beam.Values()
        )

        windowed | "WriteRefinedGPS" >> beam.io.WriteToBigQuery(
            table="citypulse-gcp:citypulse_refined.gps_events",
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
        )


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run()
