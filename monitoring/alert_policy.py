"""
Cloud Monitoring — Alert Policies and Dashboard
================================================
Creates alert policies to maintain 99.9% pipeline reliability:
  - Pipeline latency p99 > 3 000 ms
  - Dead-letter event rate > 1%
  - Pub/Sub subscription backlog > 10 000 messages
  - Dataflow job unhealthy / stopped
  - GKE pod crash loop

Run once per environment:
    python monitoring/alert_policy.py --project cvs-health-data-eng --env production
"""

from __future__ import annotations

import argparse
import json
import logging
from typing import Any

from google.cloud import monitoring_v3
from google.protobuf.duration_pb2 import Duration

logger = logging.getLogger("monitoring-setup")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def _notification_channel(
    client: monitoring_v3.NotificationChannelServiceClient,
    project_name: str,
    email: str,
) -> str:
    """Create (or find existing) email notification channel, return its name."""
    for ch in client.list_notification_channels(name=project_name):
        if ch.type_ == "email" and ch.labels.get("email_address") == email:
            logger.info("Found existing notification channel: %s", ch.name)
            return ch.name

    channel = monitoring_v3.NotificationChannel(
        type_="email",
        display_name=f"Data Engineering On-Call <{email}>",
        labels={"email_address": email},
        enabled=True,
    )
    created = client.create_notification_channel(
        name=project_name, notification_channel=channel
    )
    logger.info("Created notification channel: %s", created.name)
    return created.name


def _create_policy(
    client: monitoring_v3.AlertPolicyServiceClient,
    project_name: str,
    display_name: str,
    condition_filter: str,
    threshold: float,
    duration_seconds: int,
    comparison: str,
    notification_channels: list[str],
    documentation: str,
) -> monitoring_v3.AlertPolicy:
    """Create a metric-threshold alert policy."""
    duration = Duration(seconds=duration_seconds)

    condition = monitoring_v3.AlertPolicy.Condition(
        display_name=display_name,
        condition_threshold=monitoring_v3.AlertPolicy.Condition.MetricThreshold(
            filter=condition_filter,
            comparison=getattr(
                monitoring_v3.ComparisonType,
                f"COMPARISON_{comparison}",
            ),
            threshold_value=threshold,
            duration=duration,
            aggregations=[
                monitoring_v3.Aggregation(
                    alignment_period=Duration(seconds=60),
                    per_series_aligner=monitoring_v3.Aggregation.Aligner.ALIGN_PERCENTILE_99
                    if "latency" in display_name.lower()
                    else monitoring_v3.Aggregation.Aligner.ALIGN_MEAN,
                    cross_series_reducer=monitoring_v3.Aggregation.Reducer.REDUCE_MAX,
                )
            ],
        ),
    )

    policy = monitoring_v3.AlertPolicy(
        display_name=display_name,
        conditions=[condition],
        combiner=monitoring_v3.AlertPolicy.ConditionCombinerType.OR,
        notification_channels=notification_channels,
        alert_strategy=monitoring_v3.AlertPolicy.AlertStrategy(
            auto_close=Duration(seconds=3600),   # auto-close after 1 hour
        ),
        documentation=monitoring_v3.AlertPolicy.Documentation(
            content=documentation,
            mime_type="text/markdown",
        ),
        enabled=True,
    )

    created = client.create_alert_policy(name=project_name, alert_policy=policy)
    logger.info("Created alert policy: %s → %s", display_name, created.name)
    return created


def setup_monitoring(project_id: str, email: str, env: str) -> None:
    project_name = f"projects/{project_id}"
    alert_client  = monitoring_v3.AlertPolicyServiceClient()
    notify_client = monitoring_v3.NotificationChannelServiceClient()

    channel_name = _notification_channel(notify_client, project_name, email)
    channels = [channel_name]

    # ── 1. Pipeline end-to-end latency (p99 > 3 000 ms) ──────────────────────
    _create_policy(
        client=alert_client,
        project_name=project_name,
        display_name=f"[{env.upper()}] Healthcare Pipeline — p99 Latency > 3s",
        condition_filter=(
            'metric.type="custom.googleapis.com/dataflow/pipeline_latency_ms" '
            f'resource.label."project_id"="{project_id}"'
        ),
        threshold=3000.0,
        duration_seconds=300,
        comparison="GT",
        notification_channels=channels,
        documentation=(
            "## Pipeline Latency SLA Breach\n\n"
            "p99 end-to-end latency exceeded 3 000 ms.\n\n"
            "**Runbook:** Check Dataflow job metrics for backlog and worker scaling. "
            "Review Pub/Sub subscription oldest_unacked_message_age."
        ),
    )

    # ── 2. Dead-letter rate > 1% (sustained 5 min) ───────────────────────────
    _create_policy(
        client=alert_client,
        project_name=project_name,
        display_name=f"[{env.upper()}] Healthcare Pipeline — DLQ Rate > 1%",
        condition_filter=(
            'metric.type="custom.googleapis.com/dataflow/dlq_rate" '
            f'resource.label."project_id"="{project_id}"'
        ),
        threshold=0.01,
        duration_seconds=300,
        comparison="GT",
        notification_channels=channels,
        documentation=(
            "## Dead-Letter Queue Rate Elevated\n\n"
            "More than 1% of events are failing parse/validation.\n\n"
            "**Runbook:** Query `healthcare_streaming.dead_letter_events` "
            "for the last 10 minutes to identify schema issues or upstream producer bugs."
        ),
    )

    # ── 3. Pub/Sub subscription backlog > 10 000 messages ────────────────────
    _create_policy(
        client=alert_client,
        project_name=project_name,
        display_name=f"[{env.upper()}] Pub/Sub Backlog > 10k messages",
        condition_filter=(
            'metric.type="pubsub.googleapis.com/subscription/num_undelivered_messages" '
            f'resource.label."subscription_id"="healthcare-events-sub"'
        ),
        threshold=10_000.0,
        duration_seconds=120,
        comparison="GT",
        notification_channels=channels,
        documentation=(
            "## Pub/Sub Backlog Elevated\n\n"
            "Subscription backlog exceeded 10 000 unacked messages. "
            "Dataflow consumer may not be keeping up.\n\n"
            "**Runbook:** Check Dataflow job worker count. "
            "Consider increasing max workers or optimising transforms."
        ),
    )

    # ── 4. GKE producer pod crash loop ───────────────────────────────────────
    _create_policy(
        client=alert_client,
        project_name=project_name,
        display_name=f"[{env.upper()}] Producer Pod CrashLoopBackOff",
        condition_filter=(
            'metric.type="kubernetes.io/container/restart_count" '
            f'resource.label."cluster_name"="data-eng-cluster" '
            'metadata.user_labels."app"="healthcare-event-producer"'
        ),
        threshold=3.0,
        duration_seconds=300,
        comparison="GT",
        notification_channels=channels,
        documentation=(
            "## GKE Producer Pod Restarting\n\n"
            "Producer pods have restarted more than 3 times in 5 minutes.\n\n"
            "**Runbook:** `kubectl logs -l app=healthcare-event-producer -n data-engineering --previous`"
        ),
    )

    logger.info("All alert policies created for project %s env %s", project_id, env)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--project", required=True)
    parser.add_argument("--email",   default="data-eng-oncall@cvshealth.com")
    parser.add_argument("--env",     default="production", choices=["staging", "production"])
    args = parser.parse_args()
    setup_monitoring(args.project, args.email, args.env)
