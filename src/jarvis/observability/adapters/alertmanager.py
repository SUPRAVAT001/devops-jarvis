"""
Prometheus Alertmanager Webhook Adapter for DevOps Jarvis.

Normalizes Prometheus / Alertmanager webhook alert dictionaries into
typed OperationalEvents.
"""

from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from jarvis.domain.observability import EventSeverity, OperationalEvent, OperationalEventType
from jarvis.observability.adapters.base import BaseSourceAdapter
from jarvis.observability.normalizer import compute_event_fingerprint, sanitize_text


class AlertmanagerAdapter(BaseSourceAdapter):
    """Adapter for Prometheus Alertmanager alerts."""

    @property
    def source_name(self) -> str:
        return "alertmanager"

    def normalize(
        self,
        raw_payload: dict[str, Any],
        *,
        tenant_id: str,
        environment: str = "production",
        cluster_id: str = "minikube",
    ) -> OperationalEvent:
        if not isinstance(raw_payload, dict):
            raise ValueError("Raw alert payload must be a dictionary.")

        labels = raw_payload.get("labels") or {}
        annotations = raw_payload.get("annotations") or {}

        # Message resolution: summary -> description -> message -> alertname
        message = (
            annotations.get("summary")
            or annotations.get("description")
            or annotations.get("message")
            or labels.get("alertname")
            or "Alertmanager Alert"
        )
        sanitized_message = sanitize_text(str(message))

        # Severity resolution
        status = str(raw_payload.get("status", "firing")).lower()
        raw_sev = str(labels.get("severity", "")).lower()

        if status == "resolved":
            severity = EventSeverity.INFO
        elif raw_sev in ("critical", "fatal", "page"):
            severity = EventSeverity.CRITICAL
        elif raw_sev in ("error", "err"):
            severity = EventSeverity.ERROR
        elif raw_sev in ("warning", "warn"):
            severity = EventSeverity.WARNING
        elif raw_sev == "info":
            severity = EventSeverity.INFO
        else:
            severity = EventSeverity.WARNING if status == "firing" else EventSeverity.INFO

        # Timestamp resolution
        starts_at = raw_payload.get("startsAt")
        if isinstance(starts_at, str):
            try:
                timestamp = datetime.fromisoformat(starts_at.replace("Z", "+00:00"))
                if timestamp.tzinfo is None:
                    timestamp = timestamp.replace(tzinfo=timezone.utc)
            except Exception:
                timestamp = datetime.now(timezone.utc)
        elif isinstance(starts_at, datetime):
            timestamp = starts_at if starts_at.tzinfo else starts_at.replace(tzinfo=timezone.utc)
        else:
            timestamp = datetime.now(timezone.utc)

        # Context mapping from labels
        service = labels.get("service") or labels.get("app") or labels.get("job")
        workload = labels.get("workload") or labels.get("deployment") or service
        namespace = labels.get("namespace")
        pod = labels.get("pod") or labels.get("instance")
        env = labels.get("environment") or environment

        source_event_id = raw_payload.get("fingerprint") or labels.get("alertname")

        clean_labels = {str(k): sanitize_text(str(v)) for k, v in labels.items()}
        attributes = {
            "status": status,
            "annotations": {str(k): sanitize_text(str(v)) for k, v in annotations.items()},
            "generatorURL": raw_payload.get("generatorURL", ""),
        }

        fingerprint = compute_event_fingerprint(
            tenant_id=tenant_id,
            source=self.source_name,
            event_type=OperationalEventType.ALERT.value,
            message=sanitized_message,
            source_event_id=source_event_id,
            environment=env,
            namespace=namespace,
            workload=workload,
            service=service,
            pod=pod,
        )

        return OperationalEvent(
            event_id=str(uuid4()),
            tenant_id=tenant_id,
            timestamp=timestamp,
            source=self.source_name,
            event_type=OperationalEventType.ALERT,
            severity=severity,
            environment=env,
            cluster_id=cluster_id,
            namespace=namespace,
            workload=workload,
            service=service,
            pod=pod,
            message=sanitized_message,
            labels=clean_labels,
            attributes=attributes,
            source_event_id=source_event_id,
            fingerprint=fingerprint,
        )
