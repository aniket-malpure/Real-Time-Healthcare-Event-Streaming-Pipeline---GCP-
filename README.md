# Real-Time Healthcare Event Streaming Pipeline — GCP

End-to-end streaming data pipeline ingesting 5M+ healthcare events per day from a
Pub/Sub topic through a Dataflow (Apache Beam) pipeline into BigQuery, with
clinical alert detection, GKE-based producers, and automated CI/CD.

## Architecture

```
┌────────────────────┐     ┌──────────────────────────────────────────────┐
│  GKE Deployment    │     │  Dataflow Streaming Pipeline                 │
│  (3 replicas)      │     │                                              │
│  event_producer.py │──►  │  Pub/Sub ► ParseAndValidate                  │
│  ~58 events/sec    │     │            ├─ invalid ──► DLQ (BigQuery)     │
│  per replica       │     │            ▼                                 │
└────────────────────┘     │          EnrichEvent (age, latency, hour)    │
                           │            ▼                                 │
                           │          FixedWindow (60s, watermarked)      │
                           │            ▼                                 │
                           │          DetectClinicalAlert                 │
                           │            ├─ alert ──► clinical_alerts (BQ) │
                           │            ▼                                 │
                           │          FormatForBigQuery                   │
                           │            ▼                                 │
                           │          enriched_events (BQ)                │
                           │          [partitioned by date,               │
                           │           clustered by type/facility]        │
                           └──────────────────────────────────────────────┘
                                         ▼ materialized views
                                  mv_hourly_vitals_by_facility
                                  mv_daily_alert_summary
                                         ▼
                                   Looker Studio dashboards
```

## BigQuery Tables

| Table | Description | Partitioning | Clustering |
|-------|-------------|--------------|------------|
| `enriched_events` | All validated, enriched events | `event_date` (DAY) | `event_type, facility_id, age_bucket` |
| `clinical_alerts` | CRITICAL threshold breaches | `alert_ts` (DAY) | `severity, facility_id` |
| `dead_letter_events` | Malformed / unroutable messages | `ingest_ts` (DAY) | — |
| `mv_hourly_vitals_by_facility` | Materialized view — pre-agg vitals | auto | — |
| `mv_daily_alert_summary` | Materialized view — daily alerts | auto | — |

## Event Types

| Type | Volume | Key Payload Fields |
|------|--------|-------------------|
| `VITALS` | 45% | heart_rate_bpm, spo2_pct, systolic_bp_mmhg, temperature_f |
| `LAB_RESULT` | 25% | test_code, result_value, reference_low/high |
| `PRESCRIPTION` | 20% | drug_name, ndc_code, action, pharmacy_id |
| `ADT` | 10% | adt_type, department, encounter_id |

## Quick Start

```bash
# Clone and install
git clone https://github.com/cvshealth/healthcare-streaming-pipeline.git
cd healthcare-streaming-pipeline/project1_healthcare_streaming
pip install -r requirements.txt

# Create BigQuery tables (replace @project)
sed 's/@project/YOUR_PROJECT/g' bigquery/create_tables.sql | bq query --nouse_legacy_sql

# Run pipeline locally (DirectRunner)
export GCP_PROJECT_ID=your-project
export PUBSUB_TOPIC=healthcare-events
export PUBSUB_SUBSCRIPTION=healthcare-events-sub
python pipeline/streaming_pipeline.py --runner DirectRunner

# Run producer locally
python -m producer.event_producer
```

## Deploy to GCP

```bash
# Authenticate
gcloud auth application-default login

# Create Pub/Sub topic + subscription
gcloud pubsub topics create healthcare-events --project=$GCP_PROJECT_ID
gcloud pubsub subscriptions create healthcare-events-sub \
  --topic=healthcare-events \
  --ack-deadline=60 \
  --message-retention-duration=7d \
  --project=$GCP_PROJECT_ID

# Deploy Dataflow pipeline
python pipeline/streaming_pipeline.py \
  --runner DataflowRunner \
  --project $GCP_PROJECT_ID \
  --region us-east1 \
  --temp_location gs://$GCP_PROJECT_ID-dataflow-temp/tmp \
  --streaming

# Set up monitoring alerts
python monitoring/alert_policy.py \
  --project $GCP_PROJECT_ID \
  --email your-team@company.com \
  --env production
```

## CI/CD

Push to `main` → GitHub Actions:
1. Lint (ruff) + unit tests (pytest, min 75% coverage)
2. Build & push Docker image to Artifact Registry
3. Deploy Dataflow streaming pipeline (rolling update)
4. Roll out GKE producer deployment
5. Smoke-test: verify BQ row counts

Production deploys require manual approval in GitHub Environments.

## Performance Targets

| SLA | Target | Alert Threshold |
|-----|--------|----------------|
| End-to-end latency (p99) | < 3 000 ms | 3 000 ms |
| Dead-letter rate | < 1% | 1% |
| Pub/Sub backlog | < 10 000 messages | 10 000 messages |
| Pipeline uptime | 99.9% | Dataflow job stopped |

## Project Structure

```
project1_healthcare_streaming/
├── config/config.py              # Centralised config from env vars
├── producer/event_producer.py    # GKE Pub/Sub producer (5 event types)
├── pipeline/
│   ├── streaming_pipeline.py     # Apache Beam / Dataflow main pipeline
│   └── transforms.py             # ParseAndValidate, EnrichEvent, DetectAlert, Format
├── bigquery/create_tables.sql    # DDL with partitioning, clustering, materialized views
├── k8s/deployment.yaml           # GKE Deployment + HPA manifest
├── cicd/cloudbuild.yaml          # Cloud Build pipeline
├── .github/workflows/deploy.yml  # GitHub Actions CI/CD
├── monitoring/alert_policy.py    # Cloud Monitoring alert policy setup
├── Dockerfile
└── requirements.txt
```
