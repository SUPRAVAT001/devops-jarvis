"""
Incident and Correlation Domain Models for DevOps Jarvis Milestone 2 (M2).

Defines typed, immutable, tenant-scoped Incident entities, Evidence relationships,
and lifecycle states resulting from deterministic operational event correlation.
"""

from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator

from jarvis.domain.observability import EventSeverity, OperationalEventType


class IncidentStatus(StrEnum):
    """Deterministic Incident lifecycle states."""

    OPEN = "open"
    INVESTIGATING = "investigating"
    ROOT_CAUSE_IDENTIFIED = "root_cause_identified"
    REMEDIATION_PROPOSED = "remediation_proposed"
    AWAITING_APPROVAL = "awaiting_approval"
    REMEDIATING = "remediating"
    VERIFYING = "verifying"
    OBSERVING_RECOVERY = "observing_recovery"
    RESOLVED = "resolved"
    ESCALATED = "escalated"
    FAILED = "failed"


class CorrelationReason(StrEnum):
    """Deterministic rationale explaining why events were correlated into an incident."""

    SAME_SERVICE = "same_service"
    SAME_WORKLOAD = "same_workload"
    SAME_POD = "same_pod"
    SAME_NAMESPACE = "same_namespace"
    SAME_TRACE_ID = "same_trace_id"
    SAME_CORRELATION_ID = "same_correlation_id"
    TEMPORAL_PROXIMITY = "temporal_proximity"
    TOPOLOGY_RELATION = "topology_relation"


class EvidenceRelationship(BaseModel):
    """
    Directed relationship between two operational events within an incident evidence graph.
    """

    model_config = ConfigDict(extra="forbid")

    relationship_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this correlation relationship.",
    )
    source_event_id: str = Field(
        ...,
        description="Triggering or primary operational event ID.",
    )
    target_event_id: str = Field(
        ...,
        description="Correlated supporting operational event ID.",
    )
    reasons: list[CorrelationReason] = Field(
        ...,
        min_length=1,
        description="Deterministic reasons supporting the correlation.",
    )
    confidence_score: float = Field(
        ...,
        ge=0.0,
        le=1.0,
        description="Deterministic correlation confidence score (0.0 to 1.0).",
    )
    details: str = Field(
        default="",
        description="Human-readable explanation of the correlation link.",
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when the relationship was synthesized.",
    )

    @field_validator("created_at")
    @classmethod
    def ensure_utc_created_at(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


class IncidentEvidence(BaseModel):
    """
    Structured snapshot of an operational event attached to an incident.
    """

    model_config = ConfigDict(extra="forbid")

    event_id: str
    event_type: OperationalEventType
    severity: EventSeverity
    source: str
    timestamp: datetime
    message: str
    service: str | None = None
    workload: str | None = None
    pod: str | None = None
    namespace: str | None = None
    trace_id: str | None = None
    correlation_id: str | None = None
    role: str = Field(
        default="supporting",
        description="Role in incident (e.g. trigger, supporting_log, k8s_event, metric_anomaly, resolution).",
    )

    @field_validator("timestamp")
    @classmethod
    def ensure_utc_timestamp(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


class Incident(BaseModel):
    """
    Authoritative Incident domain entity.

    Synthesized deterministically from correlated OperationalEvents.
    Provides structured, explainable evidence for future RCA without executing remediation.
    """

    model_config = ConfigDict(extra="forbid")

    incident_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique incident identifier (UUID).",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant identifier scoping this incident.",
    )
    status: IncidentStatus = Field(
        default=IncidentStatus.OPEN,
        description="Current incident lifecycle state.",
    )
    severity: EventSeverity = Field(
        ...,
        description="Highest operational severity observed among correlated events.",
    )
    title: str = Field(
        ...,
        min_length=1,
        description="Deterministic title summarizing the incident.",
    )
    summary: str = Field(
        ...,
        min_length=1,
        description="Structured explanation of the incident condition.",
    )
    started_at: datetime = Field(
        ...,
        description="Earliest timestamp among correlated triggering events.",
    )
    last_observed_at: datetime = Field(
        ...,
        description="Latest timestamp among correlated events.",
    )
    resolved_at: datetime | None = Field(
        default=None,
        description="Timestamp when the incident condition resolved, if applicable.",
    )
    environment: str = Field(
        default="production",
        description="Target deployment environment (e.g. production, staging).",
    )
    cluster_id: str = Field(
        default="minikube",
        description="Cluster identifier where the incident occurred.",
    )
    namespace: str | None = Field(
        default=None,
        description="Target Kubernetes namespace.",
    )
    service: str | None = Field(
        default=None,
        description="Logical service most directly impacted.",
    )
    workload: str | None = Field(
        default=None,
        description="Deployment or workload most directly impacted.",
    )
    affected_resources: list[str] = Field(
        default_factory=list,
        description="List of impacted infrastructure identifiers (e.g. deployment/pay, pod/pay-xyz).",
    )
    event_ids: list[str] = Field(
        default_factory=list,
        description="List of all operational event IDs correlated into this incident.",
    )
    correlation_ids: list[str] = Field(
        default_factory=list,
        description="Task or incident correlation identifiers present across evidence.",
    )
    trace_ids: list[str] = Field(
        default_factory=list,
        description="Distributed trace identifiers present across evidence.",
    )
    evidence: list[IncidentEvidence] = Field(
        default_factory=list,
        description="Structured evidence items attached to this incident.",
    )
    relationships: list[EvidenceRelationship] = Field(
        default_factory=list,
        description="Graph edges connecting evidence items with explainable reasons.",
    )
    dedup_key: str = Field(
        ...,
        min_length=1,
        description="Deterministic signature preventing duplicate incidents for the same ongoing failure.",
    )
    root_cause_status: str = Field(
        default="pending",
        description="State of root-cause analysis (e.g. pending, analyzing, completed).",
    )
    metadata: dict[str, Any] = Field(
        default_factory=dict,
        description="Additional structured context (sanitized).",
    )

    @field_validator("started_at", "last_observed_at")
    @classmethod
    def ensure_utc_timestamps(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)

    @field_validator("resolved_at")
    @classmethod
    def ensure_utc_resolved_at(cls, v: datetime | None) -> datetime | None:
        if v is None:
            return None
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)
