"""
Central configuration for the Real-Time Healthcare Event Streaming Pipeline.
All environment-specific values are read from environment variables so that
the same codebase runs locally, in CI, and on GKE without code changes.
"""

import os


class PipelineConfig:
    # GCP project & region
    PROJECT_ID: str = os.environ.get("GCP_PROJECT_ID", "cvs-health-data-eng")
    REGION: str = os.environ.get("GCP_REGION", "us-east1")

    # Pub/Sub
    TOPIC_ID: str = os.environ.get("PUBSUB_TOPIC", "healthcare-events")
    SUBSCRIPTION_ID: str = os.environ.get("PUBSUB_SUBSCRIPTION", "healthcare-events-sub")

    # BigQuery
    BQ_DATASET: str = os.environ.get("BQ_DATASET", "healthcare_streaming")
    BQ_TABLE_RAW: str = os.environ.get("BQ_TABLE_RAW", "raw_events")
    BQ_TABLE_ENRICHED: str = os.environ.get("BQ_TABLE_ENRICHED", "enriched_events")
    BQ_TABLE_ALERTS: str = os.environ.get("BQ_TABLE_ALERTS", "clinical_alerts")

    # Dataflow
    DATAFLOW_TEMP_LOCATION: str = os.environ.get(
        "DATAFLOW_TEMP_LOCATION",
        "gs://cvs-health-dataflow-temp/tmp",
    )
    DATAFLOW_STAGING_LOCATION: str = os.environ.get(
        "DATAFLOW_STAGING_LOCATION",
        "gs://cvs-health-dataflow-temp/staging",
    )
    DATAFLOW_RUNNER: str = os.environ.get("DATAFLOW_RUNNER", "DataflowRunner")

    # GCS
    GCS_BUCKET: str = os.environ.get("GCS_BUCKET", "cvs-health-healthcare-events")

    # Streaming window
    WINDOW_SIZE_SECONDS: int = int(os.environ.get("WINDOW_SIZE_SECONDS", "60"))
    ALLOWED_LATENESS_SECONDS: int = int(os.environ.get("ALLOWED_LATENESS_SECONDS", "30"))

    # GKE producer
    PRODUCER_BATCH_SIZE: int = int(os.environ.get("PRODUCER_BATCH_SIZE", "500"))
    PRODUCER_INTERVAL_MS: int = int(os.environ.get("PRODUCER_INTERVAL_MS", "100"))

    # Monitoring
    ALERT_EMAIL: str = os.environ.get("ALERT_EMAIL", "data-eng-oncall@cvshealth.com")


config = PipelineConfig()
