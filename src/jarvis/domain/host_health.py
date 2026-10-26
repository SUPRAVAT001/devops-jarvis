"""
Host Health Intelligence and Dependency-Aware Assessment Domain Models (M10.5).

Provides typed, deterministic, tenant-isolated contracts for evaluating host health,
observation freshness, individual resource signals, dependency blast radius, historical
incident correlation, and explainable recommendations. Strictly read-only: does not
authorize, trigger, or perform any infrastructure mutation.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator


class HostHealthClassification(StrEnum):
    """Authoritative synthesized health classification for a managed host."""

    HEALTHY = "HEALTHY"
    DEGRADED = "DEGRADED"
    UNHEALTHY = "UNHEALTHY"
    UNKNOWN = "UNKNOWN"
    STALE = "STALE"


class SignalStatus(StrEnum):
    """Status classification for an individual health indicator or service signal."""

    OK = "OK"
    WARN = "WARN"
    CRITICAL = "CRITICAL"
    UNKNOWN = "UNKNOWN"


class HostHealthSignal(BaseModel):
    """Individual system or service health signal contributing to assessment."""

    model_config = ConfigDict(extra="ignore")

    signal_name: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="Identifier of the metric or service signal (e.g., 'cpu_utilization', 'service:nginx').",
    )
    status: SignalStatus = Field(
        default=SignalStatus.OK,
        description="Health status of this individual signal.",
    )
    observed_value: Any = Field(
        default=None,
        description="Observed numeric value, state string, or structured measurement.",
    )
    threshold: Any = Field(
        default=None,
        description="Warning or critical boundary value used for deterministic evaluation.",
    )
    unit: str | None = Field(
        default=None,
        description="Unit of measurement (e.g., '%', 'load', 'state').",
    )
    details: str = Field(
        default="",
        description="Explainable rationale supporting this signal's classification.",
    )


class HostDependencyImpact(BaseModel):
    """
    Advisory dependency impact analysis for a host evaluated in context of topology graph.

    Distinguishes confirmed direct dependencies from inferred potential transitive impact.
    Conservative: missing or incomplete topology is explicitly marked and never guessed.
    """

    model_config = ConfigDict(extra="ignore")

    target_host_id: str = Field(
        ...,
        description="Host ID whose health condition could propagate downstream.",
    )
    has_dependencies: bool = Field(
        default=False,
        description="Whether any downstream workloads or services depend on this host.",
    )
    topology_complete: bool = Field(
        default=True,
        description="True if topology was complete; False if topology was missing or incomplete.",
    )
    direct_dependents: list[str] = Field(
        default_factory=list,
        description="Workloads, services, or resources directly running on or pointing to this host (depth=1).",
    )
    transitive_dependents: list[str] = Field(
        default_factory=list,
        description="Workloads or services transitively dependent on resources on this host (depth>1).",
    )
    dependency_paths: list[list[str]] = Field(
        default_factory=list,
        description="Explored structural paths from host to downstream dependents.",
    )
    confirmed_impacts: list[str] = Field(
        default_factory=list,
        description="Confirmed downstream dependents with verified active structural edges.",
    )
    inferred_impacts: list[str] = Field(
        default_factory=list,
        description="Potential or inferred downstream impacts requiring further validation.",
    )
    notes: str = Field(
        default="",
        description="Advisory context explaining blast radius and topology freshness.",
    )


class HostHistoricalIncidentRef(BaseModel):
    """
    Reference to a historical incident relevant to the host or its dependencies.

    Strictly non-causal: records historical correlation without asserting root cause.
    """

    model_config = ConfigDict(extra="ignore")

    incident_id: str = Field(
        ...,
        description="Identifier of the historical incident.",
    )
    title: str = Field(
        ...,
        description="Incident title or summary.",
    )
    severity: str = Field(
        default="medium",
        description="Historical incident severity.",
    )
    status: str = Field(
        default="resolved",
        description="Lifecycle status of the incident.",
    )
    correlation_type: str = Field(
        default="HISTORICAL_CORRELATION",
        description="Correlation nature (e.g., 'SAME_HOST', 'SHARED_SERVICE', 'TOPOLOGY_RELATION').",
    )
    is_verified_root_cause: bool = Field(
        default=False,
        description="Always False unless deterministically established. Avoids speculative causal claims.",
    )
    explanation: str = Field(
        default="",
        description="Non-causal explanation describing the historical association.",
    )
    started_at: datetime | None = Field(
        default=None,
        description="When the historical incident began.",
    )
    resolved_at: datetime | None = Field(
        default=None,
        description="When the historical incident was resolved, if applicable.",
    )

    @field_validator("started_at", "resolved_at", mode="before")
    @classmethod
    def _parse_utc_datetime(cls, v: Any) -> datetime | None:
        if v is None or isinstance(v, datetime):
            if isinstance(v, datetime) and v.tzinfo is None:
                return v.replace(tzinfo=timezone.utc)
            return v
        if isinstance(v, str):
            try:
                dt = datetime.fromisoformat(v)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                return dt
            except ValueError:
                return None
        return None


class HostHealthRecommendation(BaseModel):
    """
    Deterministic, explainable recommendation based on current health evidence.

    Advisory only: does NOT automatically execute any actions or bypass governance.
    """

    model_config = ConfigDict(extra="ignore")

    recommendation_id: str = Field(
        default_factory=lambda: f"rec-{uuid4().hex[:10]}",
        description="Unique identifier for this recommendation.",
    )
    action_type: str = Field(
        ...,
        description="Recommended action category (e.g. 'COLLECT_FRESH_TELEMETRY', 'INVESTIGATE_FAILED_SERVICE', 'INSPECT_DEPENDENCY_HEALTH', 'VERIFY_HOST_REACHABILITY', 'NO_ACTION_REQUIRED').",
    )
    proposed_action: str = Field(
        ...,
        description="Actionable statement of what an operator or automated workflow should review.",
    )
    triggering_evidence: list[str] = Field(
        default_factory=list,
        description="Specific factual observations that triggered this recommendation.",
    )
    affected_host: str = Field(
        ...,
        description="Target host ID.",
    )
    affected_dependencies: list[str] = Field(
        default_factory=list,
        description="Downstream dependent workloads or services potentially affected.",
    )
    severity: str = Field(
        default="MEDIUM",
        description="Advisory urgency level (LOW, MEDIUM, HIGH, CRITICAL).",
    )
    rationale: str = Field(
        ...,
        description="Deterministic justification explaining the recommendation.",
    )
    confidence: float = Field(
        default=1.0,
        ge=0.0,
        le=1.0,
        description="Confidence score in the recommendation.",
    )
    limitations: list[str] = Field(
        default_factory=list,
        description="Known constraints, missing data points, or unverified assumptions.",
    )
    required_role: str = Field(
        default="operator",
        description="Role required to review or act upon this recommendation (operator, admin).",
    )
    requires_approval: bool = Field(
        default=False,
        description="Whether acting on this recommendation requires formal SRE approval.",
    )
    requires_simulation: bool = Field(
        default=False,
        description="Whether a simulation dry-run must precede any remediation.",
    )
    requires_further_observation: bool = Field(
        default=False,
        description="Whether fresh telemetry or additional observation cycles are required first.",
    )


class HostHealthAssessment(BaseModel):
    """
    Comprehensive, tenant-scoped host health intelligence assessment.

    Synthesizes observations, persistent inventory versioning, individual health signals,
    dependency blast radius, and historical incident memory into an explainable,
    strictly read-only assessment.
    """

    model_config = ConfigDict(extra="ignore")

    assessment_id: str = Field(
        default_factory=lambda: f"hha-{uuid4().hex[:12]}",
        description="Unique identifier for this host health assessment.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="Tenant boundary that owns the assessed host.",
    )
    host_id: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="Identifier of the assessed host.",
    )
    hostname: str = Field(
        ...,
        min_length=1,
        max_length=255,
        description="Authoritative DNS / system hostname.",
    )
    environment: str = Field(
        default="PRODUCTION",
        description="Authoritative operational environment of the host.",
    )
    assessed_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp when this assessment was performed.",
    )
    classification: HostHealthClassification = Field(
        ...,
        description="Overall health classification (HEALTHY, DEGRADED, UNHEALTHY, UNKNOWN, STALE).",
    )
    inventory_version: int = Field(
        default=1,
        ge=1,
        description="Authoritative inventory version of the host record at assessment time.",
    )
    is_simulated: bool = Field(
        default=True,
        description="Explicit flag indicating whether assessment relies on simulated observation data.",
    )
    freshness_status: str = Field(
        default="FRESH",
        description="Freshness assessment ('FRESH', 'STALE', 'EXPIRED', 'UNAVAILABLE').",
    )
    observation_provenance: dict[str, Any] = Field(
        default_factory=dict,
        description="Source provenance of the underlying telemetry snapshot.",
    )
    health_signals: list[HostHealthSignal] = Field(
        default_factory=list,
        description="Individual system and service health signals evaluated.",
    )
    evidence: list[str] = Field(
        default_factory=list,
        description="Deterministic factual evidence items supporting the classification.",
    )
    confidence: float = Field(
        default=1.0,
        ge=0.0,
        le=1.0,
        description="Overall assessment confidence level (0.0 to 1.0).",
    )
    limitations: list[str] = Field(
        default_factory=list,
        description="Explicit caveats, missing telemetry items, or simulated conditions.",
    )
    dependency_impact: HostDependencyImpact | None = Field(
        default=None,
        description="Downstream dependency blast radius analysis.",
    )
    historical_incidents: list[HostHistoricalIncidentRef] = Field(
        default_factory=list,
        description="Correlated historical incidents (strictly non-causal).",
    )
    recommendations: list[HostHealthRecommendation] = Field(
        default_factory=list,
        description="Advisory follow-up recommendations for operators.",
    )
    raw_metrics: dict[str, Any] = Field(
        default_factory=dict,
        description="Redacted snapshot of raw metrics for auditing and traceability.",
    )

    @field_validator("assessed_at", mode="before")
    @classmethod
    def _ensure_utc(cls, v: Any) -> datetime:
        if v is None:
            return datetime.now(timezone.utc)
        if isinstance(v, datetime):
            if v.tzinfo is None:
                return v.replace(tzinfo=timezone.utc)
            return v
        if isinstance(v, str):
            dt = datetime.fromisoformat(v)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt
        return datetime.now(timezone.utc)
