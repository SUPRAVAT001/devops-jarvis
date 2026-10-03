"""
Kubernetes CoreV1 Event Source Adapter for DevOps Jarvis.

Normalizes native Kubernetes events (from watch streams, APIs, or inspectors)
into normalized OperationalEvents.
"""

from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from jarvis.domain.observability import EventSeverity, OperationalEvent, OperationalEventType
from jarvis.observability.adapters.base import BaseSourceAdapter
from jarvis.observability.normalizer import compute_event_fingerprint, sanitize_text


class KubernetesEventAdapter(BaseSourceAdapter):
    """Adapter for Kubernetes CoreV1 Events."""

    @property
    def source_name(self) -> str:
        return "kubernetes"

    def normalize(
        self,
        raw_payload: dict[str, Any],
        *,
        tenant_id: str,
        environment: str = "production",
        cluster_id: str = "minikube",
    ) -> OperationalEvent:
        if not isinstance(raw_payload, dict):
            raise ValueError("Raw Kubernetes event must be a dictionary.")

        metadata = raw_payload.get("metadata") or {}
        involved = raw_payload.get("involvedObject") or raw_payload.get("involved_object") or {}

        message = raw_payload.get("message")
        if not message:
            reason = raw_payload.get("reason", "KubernetesEvent")
            message = f"Kubernetes event: {reason}"

        sanitized_message = sanitize_text(str(message))

        # Determine severity from event type and reason
        k8s_type = str(raw_payload.get("type", "Normal")).lower()
        reason = str(raw_payload.get("reason", "")).lower()

        if k8s_type == "warning" or "fail" in reason or "backoff" in reason or "unhealthy" in reason:
            if "fatal" in reason or "crash" in reason:
                severity = EventSeverity.CRITICAL
            elif "fail" in reason or "backoff" in reason or "error" in reason:
                severity = EventSeverity.ERROR
            else:
                severity = EventSeverity.WARNING
        else:
            severity = EventSeverity.INFO

        # Extract timestamp
        ts_raw = (
            raw_payload.get("lastTimestamp")
            or raw_payload.get("last_timestamp")
            or raw_payload.get("eventTime")
            or raw_payload.get("event_time")
            or raw_payload.get("timestamp")
            or metadata.get("creationTimestamp")
            or metadata.get("creation_timestamp")
        )

        if isinstance(ts_raw, datetime):
            timestamp = ts_raw if ts_raw.tzinfo else ts_raw.replace(tzinfo=timezone.utc)
        elif isinstance(ts_raw, str):
            try:
                # Handle RFC3339 / ISO formats
                cleaned_ts = ts_raw.replace("Z", "+00:00")
                timestamp = datetime.fromisoformat(cleaned_ts)
                if timestamp.tzinfo is None:
                    timestamp = timestamp.replace(tzinfo=timezone.utc)
            except Exception:
                timestamp = datetime.now(timezone.utc)
        else:
            timestamp = datetime.now(timezone.utc)

        # Context mapping from involvedObject and labels
        input_labels = raw_payload.get("labels") or metadata.get("labels") or {}
        kind = str(involved.get("kind", "")).lower()
        inv_name = involved.get("name")
        namespace = involved.get("namespace") or metadata.get("namespace")

        workload = input_labels.get("workload") or input_labels.get("app")
        pod = None
        if kind == "pod":
            pod = inv_name
            if not workload and inv_name:
                if "-" in inv_name:
                    parts = inv_name.rsplit("-", 2)
                    workload = parts[0] if len(parts) >= 2 else inv_name
                else:
                    workload = inv_name
        elif kind in ("deployment", "statefulset", "daemonset", "replicaset", "job"):
            workload = inv_name

        service = input_labels.get("service") or input_labels.get("app") or workload

        source_event_id = str(metadata.get("uid") or metadata.get("name") or "") or None

        labels = {
            "component": str(raw_payload.get("source", {}).get("component") or "k8s-event"),
            "reason": str(raw_payload.get("reason", "Unknown")),
            "kind": involved.get("kind", "Unknown"),
            **{str(k): str(v) for k, v in input_labels.items()},
        }

        attributes = {
            "count": raw_payload.get("count", 1),
            "involved_object": involved,
        }

        fingerprint = compute_event_fingerprint(
            tenant_id=tenant_id,
            source=self.source_name,
            event_type=OperationalEventType.KUBERNETES_EVENT.value,
            message=sanitized_message,
            source_event_id=source_event_id,
            environment=environment,
            namespace=namespace,
            workload=workload,
            pod=pod,
        )

        return OperationalEvent(
            event_id=str(uuid4()),
            tenant_id=tenant_id,
            timestamp=timestamp,
            source=self.source_name,
            event_type=OperationalEventType.KUBERNETES_EVENT,
            severity=severity,
            environment=environment,
            cluster_id=cluster_id,
            namespace=namespace,
            workload=workload,
            service=workload,
            pod=pod,
            message=sanitized_message,
            labels=labels,
            attributes=attributes,
            source_event_id=source_event_id,
            fingerprint=fingerprint,
        )
