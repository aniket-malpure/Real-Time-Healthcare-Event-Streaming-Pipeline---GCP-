-- =============================================================================
-- BigQuery DDL: Real-Time Healthcare Event Streaming Pipeline
-- Dataset: healthcare_streaming
-- =============================================================================
-- Run this script once per environment (dev / staging / prod).
-- Replace @project with your GCP project ID.
-- =============================================================================

-- ─────────────────────────────────────────────────────────────────────────────
-- 1. Dataset
-- ─────────────────────────────────────────────────────────────────────────────

CREATE SCHEMA IF NOT EXISTS `@project.healthcare_streaming`
OPTIONS (
  description         = "Real-time healthcare event streaming — enriched and alert tables",
  location            = "US",
  default_table_expiration_days = 365
);


-- ─────────────────────────────────────────────────────────────────────────────
-- 2. Enriched Events — partitioned by event_date, clustered by event_type /
--    facility_id / age_bucket for optimised analytical queries.
-- ─────────────────────────────────────────────────────────────────────────────

CREATE OR REPLACE TABLE `@project.healthcare_streaming.enriched_events`
(
  -- Core identifiers
  event_id        STRING  NOT NULL,
  event_type      STRING  NOT NULL,   -- VITALS | LAB_RESULT | PRESCRIPTION | ADT
  patient_id      STRING  NOT NULL,
  facility_id     STRING,
  provider_id     STRING,

  -- Timestamps
  event_ts        TIMESTAMP NOT NULL,
  ingest_ts       TIMESTAMP,

  -- Derived / enriched columns
  patient_age     INT64,
  age_bucket      STRING,             -- pediatric | adult | geriatric
  event_hour      INT64,              -- 0-23, for hourly aggregations
  event_date      DATE,               -- partition key
  latency_ms      INT64,
  schema_version  STRING,

  -- Vitals payload columns
  heart_rate_bpm      INT64,
  systolic_bp_mmhg    INT64,
  diastolic_bp_mmhg   INT64,
  spo2_pct            FLOAT64,
  temperature_f       FLOAT64,
  respiratory_rate    INT64,
  measurement_device  STRING,

  -- Lab result payload columns
  order_id       STRING,
  test_code      STRING,
  result_value   FLOAT64,
  unit           STRING,
  reference_low  FLOAT64,
  reference_high FLOAT64,
  status         STRING,
  lab_id         STRING,

  -- Prescription payload columns
  rx_id       STRING,
  ndc_code    STRING,
  drug_name   STRING,
  dose_mg     INT64,
  quantity    INT64,
  action      STRING,   -- NEW | REFILL | CANCEL | MODIFY
  pharmacy_id STRING,
  days_supply INT64,

  -- ADT payload columns
  encounter_id           STRING,
  adt_type               STRING,   -- ADMIT | DISCHARGE | TRANSFER | OBSERVATION
  department             STRING,
  admit_source           STRING,
  discharge_disposition  STRING,
  drg_code               STRING,
  insurance_type         STRING,

  -- Catch-all for schema evolution
  payload_raw STRING
)
PARTITION BY event_date
CLUSTER BY event_type, facility_id, age_bucket
OPTIONS (
  description             = "Enriched healthcare events partitioned by event_date",
  require_partition_filter = TRUE,
  partition_expiration_days = 365
);


-- ─────────────────────────────────────────────────────────────────────────────
-- 3. Clinical Alerts table
-- ─────────────────────────────────────────────────────────────────────────────

CREATE OR REPLACE TABLE `@project.healthcare_streaming.clinical_alerts`
(
  alert_id     STRING    NOT NULL,
  patient_id   STRING    NOT NULL,
  facility_id  STRING,
  provider_id  STRING,
  event_type   STRING,
  alert_reason STRING,
  alert_ts     TIMESTAMP NOT NULL,
  event_ts     TIMESTAMP,
  severity     STRING,   -- CRITICAL | WARNING | INFO
  resolved     BOOL
)
PARTITION BY DATE(alert_ts)
CLUSTER BY severity, facility_id
OPTIONS (
  description = "Clinical alerts fired by the streaming pipeline"
);


-- ─────────────────────────────────────────────────────────────────────────────
-- 4. Dead-Letter Events table
-- ─────────────────────────────────────────────────────────────────────────────

CREATE OR REPLACE TABLE `@project.healthcare_streaming.dead_letter_events`
(
  raw       STRING,
  error     STRING,
  ingest_ts TIMESTAMP
)
PARTITION BY DATE(ingest_ts)
OPTIONS (
  description               = "Malformed / unroutable events for forensic analysis",
  partition_expiration_days = 90
);


-- ─────────────────────────────────────────────────────────────────────────────
-- 5. Materialized View — hourly vitals aggregates per facility
--    Refreshed automatically every 30 minutes by BigQuery.
-- ─────────────────────────────────────────────────────────────────────────────

CREATE MATERIALIZED VIEW IF NOT EXISTS
  `@project.healthcare_streaming.mv_hourly_vitals_by_facility`
OPTIONS (
  enable_refresh = TRUE,
  refresh_interval_minutes = 30,
  description = "Pre-aggregated hourly vitals KPIs per facility — powers dashboards"
)
AS
SELECT
  event_date,
  event_hour,
  facility_id,
  age_bucket,
  COUNT(*)                            AS event_count,
  ROUND(AVG(heart_rate_bpm),    1)   AS avg_heart_rate_bpm,
  ROUND(AVG(systolic_bp_mmhg),  1)   AS avg_systolic_bp,
  ROUND(AVG(spo2_pct),          2)   AS avg_spo2_pct,
  ROUND(AVG(temperature_f),     2)   AS avg_temp_f,
  COUNTIF(heart_rate_bpm > 120 OR heart_rate_bpm < 40)  AS critical_hr_count,
  COUNTIF(spo2_pct < 90)                                  AS low_spo2_count,
  COUNTIF(systolic_bp_mmhg > 180 OR systolic_bp_mmhg < 80) AS critical_bp_count,
  ROUND(AVG(latency_ms), 0)           AS avg_latency_ms,
  MAX(latency_ms)                     AS max_latency_ms
FROM `@project.healthcare_streaming.enriched_events`
WHERE event_type = 'VITALS'
GROUP BY event_date, event_hour, facility_id, age_bucket;


-- ─────────────────────────────────────────────────────────────────────────────
-- 6. Materialized View — daily alert summary per facility + severity
-- ─────────────────────────────────────────────────────────────────────────────

CREATE MATERIALIZED VIEW IF NOT EXISTS
  `@project.healthcare_streaming.mv_daily_alert_summary`
OPTIONS (
  enable_refresh = TRUE,
  refresh_interval_minutes = 60,
  description = "Daily alert counts per facility and severity"
)
AS
SELECT
  DATE(alert_ts) AS alert_date,
  facility_id,
  severity,
  event_type,
  COUNT(*)                       AS alert_count,
  COUNTIF(resolved = TRUE)       AS resolved_count,
  COUNTIF(resolved = FALSE)      AS open_count
FROM `@project.healthcare_streaming.clinical_alerts`
GROUP BY alert_date, facility_id, severity, event_type;


-- ─────────────────────────────────────────────────────────────────────────────
-- 7. Analytical queries — examples for Looker Studio / self-service
-- ─────────────────────────────────────────────────────────────────────────────

-- Example A: pipeline latency SLA check (< 3 000 ms p99 target)
-- SELECT
--   event_date,
--   event_type,
--   APPROX_QUANTILES(latency_ms, 100)[OFFSET(99)] AS p99_latency_ms,
--   AVG(latency_ms)                               AS avg_latency_ms,
--   COUNT(*)                                      AS event_count
-- FROM `@project.healthcare_streaming.enriched_events`
-- WHERE event_date = CURRENT_DATE()
-- GROUP BY event_date, event_type
-- ORDER BY p99_latency_ms DESC;

-- Example B: top 10 facilities by critical alert rate today
-- SELECT
--   facility_id,
--   SUM(alert_count)                               AS total_alerts,
--   SUM(open_count)                                AS open_alerts,
--   ROUND(SUM(open_count) / NULLIF(SUM(alert_count), 0) * 100, 1) AS open_rate_pct
-- FROM `@project.healthcare_streaming.mv_daily_alert_summary`
-- WHERE alert_date = CURRENT_DATE()
-- GROUP BY facility_id
-- ORDER BY total_alerts DESC
-- LIMIT 10;
