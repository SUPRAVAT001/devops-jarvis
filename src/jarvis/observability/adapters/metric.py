"""
Metric Anomaly / Threshold Event Adapter for DevOps Jarvis.

Normalizes metric threshold breaches and anomaly events into typed OperationalEvents.
"""

from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from jarvis.domain.observability import EventSeverity, OperationalEvent, OperationalEventType
from jarvis.observability.adapters.base import BaseSourceAdapter
from jarvis.observability.normalizer import compute_event_fingerprint, sanitize_dict, sanitize_text


class MetricAnomalyAdapter(BaseSourceAdapter):
    """Adapter for metric anomaly and threshold events."""

    @property
    def source_name(self) -> str:
        return "metric"

    def normalize(
        self,
        raw_payload: dict[str, Any],
        *,
        tenant_id: str,
        environment: str = "production",
        cluster_id: str = "minikube",
    ) -> OperationalEvent:
        if not isinstance(raw_payload, dict):
            raise ValueError("Raw metric payload must be a dictionary.")

        metric_name = raw_payload.get("metric_name") or raw_payload.get("metric")
        if not metric_name:
            raise ValueError("Metric event requires 'metric_name'.")

        current_value = raw_payload.get("value")
        threshold = raw_payload.get("threshold")
        condition = raw_payload.get("condition", ">")

        default_message = f"Metric {metric_name} breached threshold: {current_value} {condition} {threshold}"
        message = raw_payload.get("message") or default_message
        sanitized_message = sanitize_text(str(message))

        raw_sev = str(raw_payload.get("severity") or "warning").lower()
        if raw_sev in ("critical", "fatal"):
            severity = EventSeverity.CRITICAL
        elif raw_sev in ("error", "err"):
            severity = EventSeverity.ERROR
        elif raw_sev in ("info", "informational"):
            severity = EventSeverity.INFO
        else:
            severity = EventSeverity.WARNING

        ts_raw = raw_payload.get("timestamp") or raw_payload.get("time")
        if isinstance(ts_raw, str):
            try:
                timestamp = datetime.fromisoformat(ts_raw.replace("Z", "+00:00"))
                if timestamp.tzinfo is None:
                    timestamp = timestamp.replace(tzinfo=timezone.utc)
            except Exception:
                timestamp = datetime.now(timezone.utc)
        elif isinstance(ts_raw, (int, float)):
            epoch = ts_raw if ts_raw < 1e11 else ts_raw / 1000.0
            timestamp = datetime.fromtimestamp(epoch, tz=timezone.utc)
        else:
            timestamp = datetime.now(timezone.utc)

        labels = raw_payload.get("labels") or {}
        service = labels.get("service") or raw_payload.get("service")
        workload = labels.get("workload") or raw_payload.get("workload") or service
        namespace = labels.get("namespace") or raw_payload.get("namespace")
        pod = labels.get("pod") or raw_payload.get("pod")

        source_event_id = raw_payload.get("event_id") or raw_payload.get("id")

        attributes = sanitize_dict({
            "metric_name": metric_name,
            "value": current_value,
            "threshold": threshold,
            "condition": condition,
            "unit": raw_payload.get("unit", ""),
        })

        clean_labels = {str(k): sanitize_text(str(v)) for k, v in labels.items()}

        fingerprint = compute_event_fingerprint(
            tenant_id=tenant_id,
            source=self.source_name,
            event_type=OperationalEventType.METRIC.value,
            message=sanitized_message,
            source_event_id=source_event_id,
            environment=environment,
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
            event_type=OperationalEventType.METRIC,
            severity=severity,
            environment=environment,
            cluster_id=cluster_id,
            namespace=namespace,
            workload=workload,
            service=service,
            pod=pod,
            message=sanitized_message,
            labels=clean_labels,
            attributes=attributes,
            source_event_id=str(source_event_id) if source_event_id else None,
            fingerprint=fingerprint,
        )
