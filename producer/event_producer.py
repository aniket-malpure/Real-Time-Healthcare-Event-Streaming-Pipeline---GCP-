"""
Healthcare Event Producer
=========================
Simulates high-volume healthcare events (patient vitals, lab results,
prescriptions, ADT events) and publishes them to a GCP Pub/Sub topic.

Target throughput: ~5 million events/day (~58 events/second sustained).
Deployed as a GKE Deployment so it scales horizontally.

Event types:
  - VITALS     : heart rate, blood pressure, SpO2, temperature
  - LAB_RESULT : glucose, HbA1c, creatinine, CBC panels
  - PRESCRIPTION: new Rx, refill, cancellation
  - ADT        : admit, discharge, transfer events
"""

import json
import logging
import os
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Any

from concurrent.futures import ThreadPoolExecutor, as_completed
from google.cloud import pubsub_v1
from google.api_core.exceptions import GoogleAPICallError

from config.config import config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("healthcare-producer")


# ---------------------------------------------------------------------------
# Event generators
# ---------------------------------------------------------------------------

FACILITY_IDS = [f"FAC-{i:04d}" for i in range(1, 51)]       # 50 facilities
PROVIDER_IDS = [f"PROV-{i:05d}" for i in range(1, 1001)]    # 1 000 providers
PATIENT_IDS  = [f"PAT-{i:07d}" for i in range(1, 500_001)]  # 500 k patients


def _base_event(event_type: str) -> dict[str, Any]:
    return {
        "event_id":    str(uuid.uuid4()),
        "event_type":  event_type,
        "patient_id":  random.choice(PATIENT_IDS),
        "facility_id": random.choice(FACILITY_IDS),
        "provider_id": random.choice(PROVIDER_IDS),
        "event_ts":    datetime.now(timezone.utc).isoformat(),
        "schema_version": "1.0",
    }


def generate_vitals_event() -> dict[str, Any]:
    event = _base_event("VITALS")
    event["payload"] = {
        "heart_rate_bpm":     random.randint(45, 130),
        "systolic_bp_mmhg":   random.randint(90, 180),
        "diastolic_bp_mmhg":  random.randint(60, 110),
        "spo2_pct":           round(random.uniform(92.0, 100.0), 1),
        "temperature_f":      round(random.uniform(96.0, 104.5), 1),
        "respiratory_rate":   random.randint(10, 28),
        "measurement_device": random.choice(["BEDSIDE_MONITOR", "WEARABLE", "MANUAL"]),
    }
    return event


def generate_lab_result_event() -> dict[str, Any]:
    event = _base_event("LAB_RESULT")
    event["payload"] = {
        "order_id":    str(uuid.uuid4()),
        "test_code":   random.choice(["GLUCOSE", "HBA1C", "CREATININE", "CBC", "BMP", "LFT"]),
        "result_value": round(random.uniform(0.5, 500.0), 2),
        "unit":        random.choice(["mg/dL", "mmol/L", "%", "cells/uL"]),
        "reference_low":  random.uniform(0.4, 50.0),
        "reference_high": random.uniform(50.0, 600.0),
        "status":      random.choice(["FINAL", "PRELIMINARY", "CORRECTED"]),
        "lab_id":      f"LAB-{random.randint(1, 100):03d}",
    }
    return event


def generate_prescription_event() -> dict[str, Any]:
    event = _base_event("PRESCRIPTION")
    event["payload"] = {
        "rx_id":       str(uuid.uuid4()),
        "ndc_code":    f"{random.randint(10000,99999)}-{random.randint(100,999)}-{random.randint(10,99)}",
        "drug_name":   random.choice([
            "Metformin", "Lisinopril", "Atorvastatin", "Amlodipine",
            "Omeprazole", "Levothyroxine", "Albuterol", "Gabapentin",
        ]),
        "dose_mg":     random.choice([5, 10, 20, 25, 50, 100, 250, 500]),
        "quantity":    random.choice([30, 60, 90]),
        "action":      random.choice(["NEW", "REFILL", "CANCEL", "MODIFY"]),
        "pharmacy_id": f"PHM-{random.randint(1, 9999):04d}",
        "days_supply": random.choice([30, 60, 90]),
    }
    return event


def generate_adt_event() -> dict[str, Any]:
    event = _base_event("ADT")
    event["payload"] = {
        "encounter_id":   str(uuid.uuid4()),
        "adt_type":       random.choice(["ADMIT", "DISCHARGE", "TRANSFER", "OBSERVATION"]),
        "department":     random.choice(["ICU", "ER", "MED_SURG", "CARDIOLOGY", "ONCOLOGY", "PEDS"]),
        "admit_source":   random.choice(["ER", "PHYSICIAN_REFERRAL", "TRANSFER", "ELECTIVE"]),
        "discharge_disposition": random.choice(["HOME", "SNF", "REHAB", "EXPIRED", None]),
        "drg_code":       f"{random.randint(1, 999):03d}",
        "insurance_type": random.choice(["MEDICARE", "MEDICAID", "COMMERCIAL", "SELF_PAY"]),
    }
    return event


_EVENT_GENERATORS = [
    (generate_vitals_event,       0.45),   # 45 % of traffic
    (generate_lab_result_event,   0.25),   # 25 %
    (generate_prescription_event, 0.20),   # 20 %
    (generate_adt_event,          0.10),   # 10 %
]


def generate_event() -> dict[str, Any]:
    r = random.random()
    cumulative = 0.0
    for fn, weight in _EVENT_GENERATORS:
        cumulative += weight
        if r <= cumulative:
            return fn()
    return generate_vitals_event()


# ---------------------------------------------------------------------------
# Pub/Sub publisher with batching
# ---------------------------------------------------------------------------

class HealthcareEventProducer:
    def __init__(self) -> None:
        batch_settings = pubsub_v1.types.BatchSettings(
            max_messages=config.PRODUCER_BATCH_SIZE,
            max_bytes=10 * 1024 * 1024,   # 10 MB
            max_latency=0.05,             # 50 ms
        )
        self.publisher = pubsub_v1.PublisherClient(batch_settings=batch_settings)
        self.topic_path = self.publisher.topic_path(config.PROJECT_ID, config.TOPIC_ID)
        self._published = 0
        self._errors    = 0
        logger.info("Producer initialised → topic: %s", self.topic_path)

    def _callback(self, future) -> None:
        try:
            future.result(timeout=5)
            self._published += 1
        except GoogleAPICallError as exc:
            self._errors += 1
            logger.error("Pub/Sub publish error: %s", exc)

    def publish_event(self, event: dict[str, Any]) -> None:
        data = json.dumps(event, default=str).encode("utf-8")
        future = self.publisher.publish(
            self.topic_path,
            data=data,
            event_type=event["event_type"],
            facility_id=event["facility_id"],
            schema_version=event["schema_version"],
        )
        future.add_done_callback(self._callback)

    def run(self) -> None:
        logger.info(
            "Starting producer: batch_size=%d interval_ms=%d",
            config.PRODUCER_BATCH_SIZE,
            config.PRODUCER_INTERVAL_MS,
        )
        stats_interval = 10_000   # log stats every 10 k events
        try:
            while True:
                event = generate_event()
                self.publish_event(event)

                if (self._published + self._errors) % stats_interval == 0:
                    logger.info(
                        "Stats | published=%d errors=%d",
                        self._published, self._errors,
                    )

                time.sleep(config.PRODUCER_INTERVAL_MS / 1000.0)

        except KeyboardInterrupt:
            logger.info("Producer stopped by user.")
        finally:
            self.publisher.stop()
            logger.info(
                "Final stats | published=%d errors=%d",
                self._published, self._errors,
            )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    producer = HealthcareEventProducer()
    producer.run()
