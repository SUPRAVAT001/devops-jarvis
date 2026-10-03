"""
Operational Event Domain Models for DevOps Jarvis Milestone 2 (M2).

Represents normalized operational events across telemetry sources (metrics, logs,
alerts, traces, and Kubernetes events) to provide an authoritative foundation for
correlation, incident detection, and root-cause analysis.
"""

from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator


class OperationalEventType(StrEnum):
    """Controlled taxonomy of operational event types in M2."""

    METRIC = "metric"
    LOG = "log"
    ALERT = "alert"
    TRACE = "trace"
    KUBERNETES_EVENT = "kubernetes_event"


class EventSeverity(StrEnum):
    """Controlled severity levels for normalized operational events."""

    CRITICAL = "critical"
    ERROR = "error"
    WARNING = "warning"
    INFO = "info"
    DEBUG = "debug"


class OperationalEvent(BaseModel):
    """
    Normalized operational event schema.

    Independent of telemetry vendor formats, tenant-scoped, and immutable.
    Serves as the structured input to future correlation and RCA engines.
    """

    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique event identifier (UUID).",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant identifier scoping this event.",
    )
    timestamp: datetime = Field(
        ...,
        description="RFC3339 UTC timestamp when the operational event occurred.",
    )
    source: str = Field(
        ...,
        min_length=1,
        description="Originating telemetry source (e.g. kubernetes, alertmanager, loki, prometheus).",
    )
    event_type: OperationalEventType = Field(
        ...,
        description="Normalized operational event category.",
    )
    severity: EventSeverity = Field(
        ...,
        description="Deterministic severity rating.",
    )
    environment: str = Field(
        default="production",
        description="Target deployment environment (e.g. production, staging, development).",
    )
    cluster_id: str = Field(
        default="minikube",
        description="Identifier of the cluster where the event originated.",
    )
    namespace: str | None = Field(
        default=None,
        description="Kubernetes namespace associated with the event.",
    )
    workload: str | None = Field(
        default=None,
        description="Workload or deployment name associated with the event.",
    )
    service: str | None = Field(
        default=None,
        description="Logical service identifier.",
    )
    pod: str | None = Field(
        default=None,
        description="Specific pod name if applicable.",
    )
    message: str = Field(
        ...,
        min_length=1,
        description="Human-readable event message or summary.",
    )
    labels: dict[str, str] = Field(
        default_factory=dict,
        description="Key-value labels from the originating telemetry source.",
    )
    attributes: dict[str, Any] = Field(
        default_factory=dict,
        description="Arbitrary structured context attributes (sanitized).",
    )
    trace_id: str | None = Field(
        default=None,
        description="OpenTelemetry or distributed trace identifier.",
    )
    span_id: str | None = Field(
        default=None,
        description="OpenTelemetry span identifier.",
    )
    correlation_id: str | None = Field(
        default=None,
        description="Task, incident, or pipeline correlation identifier.",
    )
    source_event_id: str | None = Field(
        default=None,
        description="Original identifier assigned by the telemetry source (for deduplication).",
    )
    fingerprint: str = Field(
        default="",
        description="Deterministic hash used for deduplication and duplicate detection.",
    )

    @field_validator("timestamp")
    @classmethod
    def ensure_utc_timestamp(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)
