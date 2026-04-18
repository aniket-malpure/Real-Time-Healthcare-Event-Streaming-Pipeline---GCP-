"""
Real-Time Healthcare Event Streaming Pipeline
=============================================
Apache Beam pipeline deployed on GCP Dataflow (Streaming Engine).

Architecture:
  Pub/Sub topic
      │
      ▼
  ParseAndValidate  ──(invalid)──► Dead-Letter GCS bucket
      │
      ▼ (valid)
  EnrichEvent
      │
      ▼
  DetectClinicalAlert ──(alert)──► BigQuery: healthcare_streaming.clinical_alerts
      │
      ▼ (no_alert)
  FormatForBigQuery
      │
      ▼
  BigQuery: healthcare_streaming.enriched_events   (partitioned by event_date,
                                                    clustered by event_type, facility_id)

A fixed-size tumbling window of WINDOW_SIZE_SECONDS is applied before the BQ
write so that late-arriving events are watermarked and handled cleanly.

Run locally (DirectRunner):
    python pipeline/streaming_pipeline.py --runner DirectRunner

Deploy to Dataflow:
    python pipeline/streaming_pipeline.py \
        --runner DataflowRunner \
        --project $GCP_PROJECT_ID \
        --region us-east1 \
        --temp_location gs://cvs-health-dataflow-temp/tmp \
        --staging_location gs://cvs-health-dataflow-temp/staging \
        --streaming
"""

from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timezone

import apache_beam as beam
from apache_beam.io import ReadFromPubSub, WriteToBigQuery
from apache_beam.io.gcp.bigquery import BigQueryDisposition
from apache_beam.options.pipeline_options import (
    PipelineOptions,
    StandardOptions,
    GoogleCloudOptions,
    SetupOptions,
)
from apache_beam.transforms.window import FixedWindows, TimestampedValue
from apache_beam.transforms.trigger import (
    AfterWatermark,
    AfterProcessingTime,
    AccumulationMode,
)
from apache_beam.utils.timestamp import Duration

from config.config import config
from pipeline.transforms import (
    ParseAndValidate,
    EnrichEvent,
    DetectClinicalAlert,
    FormatForBigQuery,
    Tags,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("streaming-pipeline")


# ---------------------------------------------------------------------------
# BigQuery table references
# ---------------------------------------------------------------------------

ENRICHED_TABLE = (
    f"{config.PROJECT_ID}:{config.BQ_DATASET}.{config.BQ_TABLE_ENRICHED}"
)
ALERTS_TABLE = (
    f"{config.PROJECT_ID}:{config.BQ_DATASET}.{config.BQ_TABLE_ALERTS}"
)
DLQ_TABLE = (
    f"{config.PROJECT_ID}:{config.BQ_DATASET}.dead_letter_events"
)


# ---------------------------------------------------------------------------
# BigQuery schemas
# ---------------------------------------------------------------------------

ENRICHED_SCHEMA = {
    "fields": [
        {"name": "event_id",       "type": "STRING",    "mode": "REQUIRED"},
        {"name": "event_type",     "type": "STRING",    "mode": "REQUIRED"},
        {"name": "patient_id",     "type": "STRING",    "mode": "REQUIRED"},
        {"name": "facility_id",    "type": "STRING",    "mode": "NULLABLE"},
        {"name": "provider_id",    "type": "STRING",    "mode": "NULLABLE"},
        {"name": "event_ts",       "type": "TIMESTAMP", "mode": "REQUIRED"},
        {"name": "ingest_ts",      "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "patient_age",    "type": "INTEGER",   "mode": "NULLABLE"},
        {"name": "age_bucket",     "type": "STRING",    "mode": "NULLABLE"},
        {"name": "event_hour",     "type": "INTEGER",   "mode": "NULLABLE"},
        {"name": "event_date",     "type": "DATE",      "mode": "NULLABLE"},
        {"name": "latency_ms",     "type": "INTEGER",   "mode": "NULLABLE"},
        {"name": "schema_version", "type": "STRING",    "mode": "NULLABLE"},
        # Vitals payload columns
        {"name": "heart_rate_bpm",       "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "systolic_bp_mmhg",     "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "diastolic_bp_mmhg",    "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "spo2_pct",             "type": "FLOAT",   "mode": "NULLABLE"},
        {"name": "temperature_f",        "type": "FLOAT",   "mode": "NULLABLE"},
        {"name": "respiratory_rate",     "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "measurement_device",   "type": "STRING",  "mode": "NULLABLE"},
        # Lab payload columns
        {"name": "order_id",       "type": "STRING",  "mode": "NULLABLE"},
        {"name": "test_code",      "type": "STRING",  "mode": "NULLABLE"},
        {"name": "result_value",   "type": "FLOAT",   "mode": "NULLABLE"},
        {"name": "unit",           "type": "STRING",  "mode": "NULLABLE"},
        {"name": "reference_low",  "type": "FLOAT",   "mode": "NULLABLE"},
        {"name": "reference_high", "type": "FLOAT",   "mode": "NULLABLE"},
        {"name": "status",         "type": "STRING",  "mode": "NULLABLE"},
        {"name": "lab_id",         "type": "STRING",  "mode": "NULLABLE"},
        # Prescription payload columns
        {"name": "rx_id",          "type": "STRING",  "mode": "NULLABLE"},
        {"name": "ndc_code",       "type": "STRING",  "mode": "NULLABLE"},
        {"name": "drug_name",      "type": "STRING",  "mode": "NULLABLE"},
        {"name": "dose_mg",        "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "quantity",       "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "action",         "type": "STRING",  "mode": "NULLABLE"},
        {"name": "pharmacy_id",    "type": "STRING",  "mode": "NULLABLE"},
        {"name": "days_supply",    "type": "INTEGER", "mode": "NULLABLE"},
        # ADT payload columns
        {"name": "encounter_id",           "type": "STRING", "mode": "NULLABLE"},
        {"name": "adt_type",               "type": "STRING", "mode": "NULLABLE"},
        {"name": "department",             "type": "STRING", "mode": "NULLABLE"},
        {"name": "admit_source",           "type": "STRING", "mode": "NULLABLE"},
        {"name": "discharge_disposition",  "type": "STRING", "mode": "NULLABLE"},
        {"name": "drg_code",               "type": "STRING", "mode": "NULLABLE"},
        {"name": "insurance_type",         "type": "STRING", "mode": "NULLABLE"},
        # Catch-all
        {"name": "payload_raw", "type": "STRING", "mode": "NULLABLE"},
    ]
}

ALERTS_SCHEMA = {
    "fields": [
        {"name": "alert_id",     "type": "STRING",    "mode": "REQUIRED"},
        {"name": "patient_id",   "type": "STRING",    "mode": "REQUIRED"},
        {"name": "facility_id",  "type": "STRING",    "mode": "NULLABLE"},
        {"name": "provider_id",  "type": "STRING",    "mode": "NULLABLE"},
        {"name": "event_type",   "type": "STRING",    "mode": "NULLABLE"},
        {"name": "alert_reason", "type": "STRING",    "mode": "NULLABLE"},
        {"name": "alert_ts",     "type": "TIMESTAMP", "mode": "REQUIRED"},
        {"name": "event_ts",     "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "severity",     "type": "STRING",    "mode": "NULLABLE"},
        {"name": "resolved",     "type": "BOOLEAN",   "mode": "NULLABLE"},
    ]
}

DLQ_SCHEMA = {
    "fields": [
        {"name": "raw",       "type": "STRING",    "mode": "NULLABLE"},
        {"name": "error",     "type": "STRING",    "mode": "NULLABLE"},
        {"name": "ingest_ts", "type": "TIMESTAMP", "mode": "NULLABLE"},
    ]
}


# ---------------------------------------------------------------------------
# BigQuery partitioning & clustering specs
# ---------------------------------------------------------------------------

ENRICHED_CLUSTERING = {
    "fields": ["event_type", "facility_id", "age_bucket"]
}

ENRICHED_TIME_PARTITIONING = {
    "type": "DAY",
    "field": "event_date",
    "expirationMs": str(365 * 24 * 60 * 60 * 1000),   # 1 year retention
}


# ---------------------------------------------------------------------------
# Pipeline
# ---------------------------------------------------------------------------

def build_pipeline_options(argv: list[str] | None = None) -> PipelineOptions:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runner",           default=config.DATAFLOW_RUNNER)
    parser.add_argument("--project",          default=config.PROJECT_ID)
    parser.add_argument("--region",           default=config.REGION)
    parser.add_argument("--temp_location",    default=config.DATAFLOW_TEMP_LOCATION)
    parser.add_argument("--staging_location", default=config.DATAFLOW_STAGING_LOCATION)
    parser.add_argument("--streaming",        action="store_true", default=True)
    parser.add_argument(
        "--setup_file",
        default="./setup.py",
        help="Path to setup.py for Dataflow worker dependencies",
    )
    known, pipeline_args = parser.parse_known_args(argv)

    options = PipelineOptions(
        pipeline_args,
        runner=known.runner,
        streaming=True,
        save_main_session=True,
    )
    gcloud_opts = options.view_as(GoogleCloudOptions)
    gcloud_opts.project         = known.project
    gcloud_opts.region          = known.region
    gcloud_opts.temp_location   = known.temp_location
    gcloud_opts.staging_location = known.staging_location

    standard = options.view_as(StandardOptions)
    standard.streaming = True

    return options


def run(argv: list[str] | None = None) -> None:
    options = build_pipeline_options(argv)
    subscription = (
        f"projects/{config.PROJECT_ID}/subscriptions/{config.SUBSCRIPTION_ID}"
    )

    logger.info("Building pipeline → subscription: %s", subscription)

    with beam.Pipeline(options=options) as pipeline:

        # ── 1. Read from Pub/Sub ──────────────────────────────────────────
        raw_messages = (
            pipeline
            | "ReadFromPubSub" >> ReadFromPubSub(
                subscription=subscription,
                with_attributes=False,
                timestamp_attribute=None,
            )
        )

        # ── 2. Parse & validate ───────────────────────────────────────────
        parsed = (
            raw_messages
            | "ParseAndValidate" >> beam.ParDo(ParseAndValidate()).with_outputs(
                Tags.INVALID,
                main=Tags.VALID,
            )
        )

        # ── 3. Write dead-letter rows to BQ ──────────────────────────────
        (
            parsed[Tags.INVALID]
            | "WriteDLQ" >> WriteToBigQuery(
                table=DLQ_TABLE,
                schema=DLQ_SCHEMA,
                write_disposition=BigQueryDisposition.WRITE_APPEND,
                create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
                method="STREAMING_INSERTS",
            )
        )

        # ── 4. Enrich valid events ────────────────────────────────────────
        enriched = (
            parsed[Tags.VALID]
            | "EnrichEvent" >> beam.ParDo(EnrichEvent())
        )

        # ── 5. Apply tumbling window (watermarked, late-data tolerance) ───
        windowed = (
            enriched
            | "WindowInto" >> beam.WindowInto(
                FixedWindows(config.WINDOW_SIZE_SECONDS),
                trigger=AfterWatermark(
                    late=AfterProcessingTime(config.ALLOWED_LATENESS_SECONDS)
                ),
                allowed_lateness=Duration(config.ALLOWED_LATENESS_SECONDS),
                accumulation_mode=AccumulationMode.DISCARDING,
            )
        )

        # ── 6. Clinical alert detection ───────────────────────────────────
        alert_output = (
            windowed
            | "DetectAlerts" >> beam.ParDo(DetectClinicalAlert()).with_outputs(
                Tags.ALERT,
                main=Tags.NO_ALERT,
            )
        )

        # ── 7. Write clinical alerts to BQ ───────────────────────────────
        (
            alert_output[Tags.ALERT]
            | "WriteAlerts" >> WriteToBigQuery(
                table=ALERTS_TABLE,
                schema=ALERTS_SCHEMA,
                write_disposition=BigQueryDisposition.WRITE_APPEND,
                create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
                method="STREAMING_INSERTS",
            )
        )

        # ── 8. Format and write enriched events to BQ ────────────────────
        (
            alert_output[Tags.NO_ALERT]
            | "FormatForBQ"  >> beam.ParDo(FormatForBigQuery())
            | "WriteEnriched" >> WriteToBigQuery(
                table=ENRICHED_TABLE,
                schema=ENRICHED_SCHEMA,
                write_disposition=BigQueryDisposition.WRITE_APPEND,
                create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
                method="STREAMING_INSERTS",
                additional_bq_parameters={
                    "timePartitioning": ENRICHED_TIME_PARTITIONING,
                    "clustering":       ENRICHED_CLUSTERING,
                },
            )
        )

    logger.info("Pipeline completed.")


if __name__ == "__main__":
    run()
