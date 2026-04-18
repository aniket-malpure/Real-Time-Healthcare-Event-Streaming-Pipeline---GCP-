"""
Apache Beam Transform Library
==============================
Reusable DoFn and PTransform classes used by the streaming pipeline.

Transforms:
  - ParseAndValidate   : JSON decode + schema validation + dead-letter routing
  - EnrichEvent        : Add derived fields (risk flags, age buckets, etc.)
  - DetectClinicalAlert: Rule-based alert detection for critical vitals / labs
  - FormatForBigQuery  : Flatten nested payload into BQ-friendly rows
  - FormatAlert        : Shape alert rows for the alerts table
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any

import apache_beam as beam
from apache_beam.metrics.metric import Metrics

logger = logging.getLogger("pipeline.transforms")


# ---------------------------------------------------------------------------
# Metric counters (visible in Cloud Monitoring / Dataflow UI)
# ---------------------------------------------------------------------------

COUNTER_PARSED_OK   = Metrics.counter("transforms", "events_parsed_ok")
COUNTER_PARSE_ERR   = Metrics.counter("transforms", "events_parse_error")
COUNTER_ENRICHED    = Metrics.counter("transforms", "events_enriched")
COUNTER_ALERTS      = Metrics.counter("transforms", "clinical_alerts_fired")
COUNTER_DLQ         = Metrics.counter("transforms", "dead_letter_events")


# ---------------------------------------------------------------------------
# Tag names for branching outputs
# ---------------------------------------------------------------------------

class Tags:
    VALID   = "valid"
    INVALID = "invalid"
    ALERT   = "alert"
    NO_ALERT = "no_alert"


# ---------------------------------------------------------------------------
# ParseAndValidate
# ---------------------------------------------------------------------------

REQUIRED_FIELDS = {
    "event_id", "event_type", "patient_id",
    "facility_id", "provider_id", "event_ts", "payload",
}

VALID_EVENT_TYPES = {"VITALS", "LAB_RESULT", "PRESCRIPTION", "ADT"}


class ParseAndValidate(beam.DoFn):
    """
    Deserialises a raw Pub/Sub message (bytes) into a Python dict.
    Routes malformed / invalid messages to a dead-letter side output.
    """

    def process(self, element: bytes, timestamp=beam.DoFn.TimestampParam):
        try:
            record: dict[str, Any] = json.loads(element.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            COUNTER_PARSE_ERR.inc()
            COUNTER_DLQ.inc()
            yield beam.pvalue.TaggedOutput(
                Tags.INVALID,
                {
                    "raw": element.decode("utf-8", errors="replace"),
                    "error": str(exc),
                    "ingest_ts": datetime.now(timezone.utc).isoformat(),
                },
            )
            return

        missing = REQUIRED_FIELDS - set(record.keys())
        if missing:
            COUNTER_PARSE_ERR.inc()
            COUNTER_DLQ.inc()
            yield beam.pvalue.TaggedOutput(
                Tags.INVALID,
                {
                    "raw": json.dumps(record),
                    "error": f"Missing fields: {missing}",
                    "ingest_ts": datetime.now(timezone.utc).isoformat(),
                },
            )
            return

        if record["event_type"] not in VALID_EVENT_TYPES:
            COUNTER_PARSE_ERR.inc()
            COUNTER_DLQ.inc()
            yield beam.pvalue.TaggedOutput(
                Tags.INVALID,
                {
                    "raw": json.dumps(record),
                    "error": f"Unknown event_type: {record['event_type']}",
                    "ingest_ts": datetime.now(timezone.utc).isoformat(),
                },
            )
            return

        record["_ingest_ts"] = datetime.now(timezone.utc).isoformat()
        COUNTER_PARSED_OK.inc()
        yield beam.pvalue.TaggedOutput(Tags.VALID, record)


# ---------------------------------------------------------------------------
# EnrichEvent
# ---------------------------------------------------------------------------

# Simple patient-ID → synthetic age lookup (in production: BigQuery side-input)
def _synthetic_age(patient_id: str) -> int:
    return (int(patient_id.split("-")[1]) % 70) + 18   # 18–87


class EnrichEvent(beam.DoFn):
    """
    Adds derived / lookup fields that downstream consumers need.
    In production the lookup tables would be side inputs loaded from BigQuery.
    """

    def process(self, element: dict[str, Any]):
        record = dict(element)

        # Synthetic age + bucket
        age = _synthetic_age(record["patient_id"])
        record["patient_age"] = age
        if age < 18:
            record["age_bucket"] = "pediatric"
        elif age < 65:
            record["age_bucket"] = "adult"
        else:
            record["age_bucket"] = "geriatric"

        # Parse event timestamp → hour-of-day for time-based analytics
        try:
            dt = datetime.fromisoformat(record["event_ts"])
            record["event_hour"] = dt.hour
            record["event_date"] = dt.date().isoformat()
        except ValueError:
            record["event_hour"] = -1
            record["event_date"] = None

        # Processing latency in milliseconds
        try:
            ingest = datetime.fromisoformat(record["_ingest_ts"])
            event  = datetime.fromisoformat(record["event_ts"])
            record["latency_ms"] = int((ingest - event).total_seconds() * 1000)
        except Exception:
            record["latency_ms"] = None

        COUNTER_ENRICHED.inc()
        yield record


# ---------------------------------------------------------------------------
# DetectClinicalAlert
# ---------------------------------------------------------------------------

def _check_vitals_alert(payload: dict) -> tuple[bool, str]:
    hr  = payload.get("heart_rate_bpm", 0)
    spo2 = payload.get("spo2_pct", 100)
    sbp = payload.get("systolic_bp_mmhg", 120)
    temp = payload.get("temperature_f", 98.6)

    if hr > 120 or hr < 40:
        return True, f"CRITICAL_HR: {hr} bpm"
    if spo2 < 90:
        return True, f"CRITICAL_SPO2: {spo2}%"
    if sbp > 180 or sbp < 80:
        return True, f"CRITICAL_BP: {sbp} mmHg systolic"
    if temp > 104 or temp < 95:
        return True, f"CRITICAL_TEMP: {temp} °F"
    return False, ""


def _check_lab_alert(payload: dict) -> tuple[bool, str]:
    code  = payload.get("test_code", "")
    value = payload.get("result_value", 0)
    ref_high = payload.get("reference_high", float("inf"))
    ref_low  = payload.get("reference_low", 0)

    if value > ref_high * 1.5:
        return True, f"CRITICAL_HIGH_LAB: {code}={value} (ref_high={ref_high})"
    if value < ref_low * 0.5:
        return True, f"CRITICAL_LOW_LAB: {code}={value} (ref_low={ref_low})"
    return False, ""


class DetectClinicalAlert(beam.DoFn):
    """
    Rule-based clinical alert detection.
    Fires a TaggedOutput to the 'alert' tag when thresholds are breached.
    """

    def process(self, element: dict[str, Any]):
        event_type = element.get("event_type", "")
        payload    = element.get("payload", {})
        is_alert   = False
        alert_msg  = ""

        if event_type == "VITALS":
            is_alert, alert_msg = _check_vitals_alert(payload)
        elif event_type == "LAB_RESULT":
            is_alert, alert_msg = _check_lab_alert(payload)

        if is_alert:
            COUNTER_ALERTS.inc()
            alert_row = {
                "alert_id":    element["event_id"],
                "patient_id":  element["patient_id"],
                "facility_id": element["facility_id"],
                "provider_id": element["provider_id"],
                "event_type":  event_type,
                "alert_reason": alert_msg,
                "alert_ts":    datetime.now(timezone.utc).isoformat(),
                "event_ts":    element["event_ts"],
                "severity":    "CRITICAL",
                "resolved":    False,
            }
            yield beam.pvalue.TaggedOutput(Tags.ALERT, alert_row)
        else:
            yield beam.pvalue.TaggedOutput(Tags.NO_ALERT, element)


# ---------------------------------------------------------------------------
# FormatForBigQuery
# ---------------------------------------------------------------------------

class FormatForBigQuery(beam.DoFn):
    """
    Flattens the nested payload dict into a flat BQ row.
    Unknown payload keys are serialised to a JSON string in `payload_raw`.
    """

    _KNOWN_PAYLOAD_KEYS: set[str] = {
        # vitals
        "heart_rate_bpm", "systolic_bp_mmhg", "diastolic_bp_mmhg",
        "spo2_pct", "temperature_f", "respiratory_rate", "measurement_device",
        # lab
        "order_id", "test_code", "result_value", "unit",
        "reference_low", "reference_high", "status", "lab_id",
        # prescription
        "rx_id", "ndc_code", "drug_name", "dose_mg", "quantity",
        "action", "pharmacy_id", "days_supply",
        # adt
        "encounter_id", "adt_type", "department", "admit_source",
        "discharge_disposition", "drg_code", "insurance_type",
    }

    def process(self, element: dict[str, Any]):
        payload  = element.get("payload", {})
        flat_row = {
            "event_id":       element["event_id"],
            "event_type":     element["event_type"],
            "patient_id":     element["patient_id"],
            "facility_id":    element["facility_id"],
            "provider_id":    element["provider_id"],
            "event_ts":       element["event_ts"],
            "ingest_ts":      element.get("_ingest_ts"),
            "patient_age":    element.get("patient_age"),
            "age_bucket":     element.get("age_bucket"),
            "event_hour":     element.get("event_hour"),
            "event_date":     element.get("event_date"),
            "latency_ms":     element.get("latency_ms"),
            "schema_version": element.get("schema_version", "1.0"),
        }

        # Promote known payload fields to top-level columns
        for key in self._KNOWN_PAYLOAD_KEYS:
            flat_row[key] = payload.get(key)

        # Anything not expected goes to payload_raw for forensics
        extra = {k: v for k, v in payload.items() if k not in self._KNOWN_PAYLOAD_KEYS}
        flat_row["payload_raw"] = json.dumps(extra) if extra else None

        yield flat_row
