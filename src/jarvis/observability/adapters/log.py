"""
Log Event Adapter for DevOps Jarvis (Loki / Structured App Logs).

Normalizes structured log streams into typed OperationalEvents.
"""

from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from jarvis.domain.observability import EventSeverity, OperationalEvent, OperationalEventType
from jarvis.observability.adapters.base import BaseSourceAdapter
from jarvis.observability.normalizer import compute_event_fingerprint, sanitize_dict, sanitize_text


class LogEventAdapter(BaseSourceAdapter):
    """Adapter for structured application and container logs."""

    @property
    def source_name(self) -> str:
        return "log"

    def normalize(
        self,
        raw_payload: dict[str, Any],
        *,
        tenant_id: str,
        environment: str = "production",
        cluster_id: str = "minikube",
    ) -> OperationalEvent:
        if not isinstance(raw_payload, dict):
            raise ValueError("Raw log payload must be a dictionary.")

        message = raw_payload.get("message") or raw_payload.get("log") or raw_payload.get("line")
        if not message:
            raise ValueError("Log payload missing required 'message' or 'log' field.")

        sanitized_message = sanitize_text(str(message))

        # Level mapping
        raw_level = str(raw_payload.get("level") or raw_payload.get("severity") or "info").lower()
        if raw_level in ("fatal", "critical", "emerg", "panic"):
            severity = EventSeverity.CRITICAL
        elif raw_level in ("err", "error"):
            severity = EventSeverity.ERROR
        elif raw_level in ("warn", "warning"):
            severity = EventSeverity.WARNING
        elif raw_level in ("debug", "trace"):
            severity = EventSeverity.DEBUG
        else:
            severity = EventSeverity.INFO

        # Timestamp
        ts_raw = raw_payload.get("timestamp") or raw_payload.get("time") or raw_payload.get("@timestamp")
        if isinstance(ts_raw, str):
            try:
                timestamp = datetime.fromisoformat(ts_raw.replace("Z", "+00:00"))
                if timestamp.tzinfo is None:
                    timestamp = timestamp.replace(tzinfo=timezone.utc)
            except Exception:
                timestamp = datetime.now(timezone.utc)
        elif isinstance(ts_raw, (int, float)):
            # Epoch milliseconds or seconds
            epoch = ts_raw if ts_raw < 1e11 else ts_raw / 1000.0
            timestamp = datetime.fromtimestamp(epoch, tz=timezone.utc)
        else:
            timestamp = datetime.now(timezone.utc)

        stream = raw_payload.get("stream") or {}
        labels = raw_payload.get("labels") or stream

        service = labels.get("service") or labels.get("app") or raw_payload.get("service")
        workload = labels.get("workload") or labels.get("container") or service
        namespace = labels.get("namespace") or raw_payload.get("namespace")
        pod = labels.get("pod") or raw_payload.get("pod")
        trace_id = raw_payload.get("trace_id") or labels.get("trace_id")
        span_id = raw_payload.get("span_id") or labels.get("span_id")

        source_event_id = raw_payload.get("log_id") or raw_payload.get("id")

        clean_labels = {str(k): sanitize_text(str(v)) for k, v in labels.items()}
        clean_attributes = sanitize_dict(
            {k: v for k, v in raw_payload.items() if k not in ("message", "log", "line", "labels", "stream")}
        )

        fingerprint = compute_event_fingerprint(
            tenant_id=tenant_id,
            source=self.source_name,
            event_type=OperationalEventType.LOG.value,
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
            event_type=OperationalEventType.LOG,
            severity=severity,
            environment=environment,
            cluster_id=cluster_id,
            namespace=namespace,
            workload=workload,
            service=service,
            pod=pod,
            message=sanitized_message,
            labels=clean_labels,
            attributes=clean_attributes,
            trace_id=str(trace_id) if trace_id else None,
            span_id=str(span_id) if span_id else None,
            source_event_id=str(source_event_id) if source_event_id else None,
            fingerprint=fingerprint,
        )
