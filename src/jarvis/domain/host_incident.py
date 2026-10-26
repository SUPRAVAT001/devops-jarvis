"""
Host Incident Correlation and Root-Cause Intelligence Domain Models (M10.6).

Defines typed, immutable, tenant-scoped entities for:
- Host incident analyses and diagnostic timelines.
- Competing root-cause hypotheses with supporting, contradicting, and missing evidence.
- Correlation of telemetry, health signals, dependency topology, and incident memory.
- Governed investigation and remediation recommendations.

CRITICAL INVARIANTS:
1. RCA IS NOT EXECUTION: Incident analysis produces explainable hypotheses and advisory
   investigation steps. It NEVER directly executes actions, mutates infrastructure, or restarts services.
2. CORRELATION != CAUSATION: Historical similarity informs hypotheses but never establishes
   confirmed root cause on its own.
3. NO FABRICATED CERTAINTY: Missing, stale, or contradictory evidence is explicitly surfaced.
4. STRICT TENANT ISOLATION: All entities, evidence, and historical links are scoped to tenant_id.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator

from jarvis.domain.host_health import HostDependencyImpact, HostHistoricalIncidentRef
from jarvis.domain.rca import FaultCategory


class HostIncidentHypothesisStatus(StrEnum):
    """Lifecycle / verification state of a root-cause hypothesis under RCA contracts."""

    UNVERIFIED = "unverified"
    SUPPORTED = "supported"
    REJECTED = "rejected"
    CONFIRMED = "confirmed"


class HostIncidentAnalysisStatus(StrEnum):
    """Overall diagnostic lifecycle state of a host incident analysis."""

    OPEN = "open"
    INVESTIGATING = "investigating"
    HYPOTHESIS_FORMULATED = "hypothesis_formulated"
    ROOT_CAUSE_IDENTIFIED = "root_cause_identified"
    INCONCLUSIVE = "inconclusive"
    RESOLVED = "resolved"


class HostIncidentEvidenceRef(BaseModel):
    """
    Structured evidence reference supporting, contradicting, or qualifying an incident hypothesis.

    Preserves source provenance, timestamps, relevance reasoning, and quality tier.
    """

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    evidence_id: str = Field(
        default_factory=lambda: f"ev-{uuid4().hex[:10]}",
        description="Unique identifier for this evidence item.",
    )
    source_type: str = Field(
        default="host_observation",
        alias="source",
        description="Originating category (e.g., host_health_signal, host_observation, context_graph, incident_memory, operational_event).",
    )
    source_id: str = Field(
        default="",
        alias="resource_id",
        description="Unique identifier in originating subsystem (e.g. signal name, observation id, incident id).",
    )
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Source event or observation timestamp.",
    )
    summary: str = Field(
        ...,
        min_length=1,
        description="Concise description of the observed fact or signal.",
    )
    relevance_reason: str = Field(
        default="",
        description="Deterministic justification explaining why this evidence is pertinent.",
    )
    quality: str = Field(
        default="VERIFIED_FACT",
        description="Evidence quality tier (VERIFIED_FACT, DERIVED_SIGNAL, TEMPORAL_CORRELATION, HISTORICAL_ADVISORY, STALE, SIMULATED).",
    )
    observed_value: Any = Field(
        default=None,
        description="Raw or normalized value associated with this observation.",
    )
    is_direct: bool = Field(
        default=True,
        description="Whether the evidence directly pertains to the target host.",
    )

    @property
    def source(self) -> str:
        return self.source_type

    @property
    def resource_id(self) -> str:
        return self.source_id

    @field_validator("timestamp")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)



class HostIncidentHypothesis(BaseModel):
    """
    A distinct, explainable root-cause hypothesis competing to explain observed failures.

    Explicitly separates supporting evidence from contradictory evidence and missing data.
    """

    model_config = ConfigDict(extra="ignore")

    hypothesis_id: str = Field(
        default_factory=lambda: f"hyp-{uuid4().hex[:10]}",
        description="Unique identifier for this diagnostic hypothesis.",
    )
    category: FaultCategory | str = Field(
        default=FaultCategory.UNKNOWN,
        description="Taxonomy fault classification (e.g. OOM, NETWORK_PARTITION, APPLICATION_CRASH, DEPENDENCY_FAILURE).",
    )
    title: str = Field(
        ...,
        min_length=1,
        description="Concise hypothesis summary.",
    )
    explanation: str = Field(
        ...,
        min_length=1,
        description="Detailed causal reasoning connecting observed evidence to this hypothesis.",
    )
    confidence: float = Field(
        ...,
        ge=0.0,
        le=1.0,
        description="Diagnostic confidence score (0.0 to 1.0) derived deterministically from evidence.",
    )
    confidence_rationale: str = Field(
        default="",
        description="Explainable breakdown of how confidence was derived from evidence weight and uncertainty.",
    )
    status: HostIncidentHypothesisStatus = Field(
        default=HostIncidentHypothesisStatus.SUPPORTED,
        description="Verification status under RCA governance (unverified, supported, rejected, confirmed).",
    )
    supporting_evidence: list[HostIncidentEvidenceRef] = Field(
        default_factory=list,
        description="Signals, events, or facts directly supporting this hypothesis.",
    )
    contradicting_evidence: list[Any] = Field(
        default_factory=list,
        description="Signals or facts that cast doubt on or refute this hypothesis.",
    )
    missing_evidence: list[str] = Field(
        default_factory=list,
        description="Missing observations or signals needed to verify or refute this hypothesis.",
    )
    affected_resources: list[str] = Field(
        default_factory=list,
        description="Host, service, or dependency resources implicated by this hypothesis.",
    )
    dependency_paths: list[list[str]] = Field(
        default_factory=list,
        description="Context graph dependency paths connecting fault origin to observed symptoms.",
    )
    verification_steps: list[str] = Field(
        default_factory=list,
        alias="recommended_verification_steps",
        description="Deterministic operational steps recommended to prove or disprove this hypothesis.",
    )
    is_confirmed: bool = Field(
        default=False,
        description="Whether this hypothesis meets rigorous criteria to be marked confirmed.",
    )

    @property
    def recommended_verification_steps(self) -> list[str]:
        return self.verification_steps


class HostIncidentTimelineEvent(BaseModel):
    """
    An individual timestamped event in an incident diagnostic chronology.
    """

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    event_id: str = Field(
        default_factory=lambda: f"tl-{uuid4().hex[:10]}",
        description="Unique identifier for this timeline entry.",
    )
    source: str = Field(
        default="host_telemetry",
        description="Subsystem emitting or recording the event (e.g., telemetry_probe, supervisor, context_graph, health_assessment).",
    )
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        alias="source_timestamp",
        description="Timestamp when the event occurred in the target environment.",
    )
    event_type: str = Field(
        default="OBSERVATION",
        description="Type category (e.g., HEALTH_TRANSITION, REACHABILITY_CHANGE, METRIC_ANOMALY, SERVICE_STATE, INCIDENT_OBSERVED).",
    )
    summary: str = Field(
        default="",
        alias="description",
        description="Readable description of what occurred.",
    )
    severity: str = Field(
        default="info",
        description="Severity of this timeline event (info, warn, error, critical).",
    )
    resource_id: str = Field(
        default="",
        description="Affected host, workload, or service identifier.",
    )
    details: dict[str, Any] = Field(
        default_factory=dict,
        description="Sanitized non-sensitive event details.",
    )

    @property
    def source_timestamp(self) -> datetime:
        return self.timestamp

    @property
    def description(self) -> str:
        return self.summary

    @field_validator("timestamp")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


class HostIncidentInvestigationStep(BaseModel):
    """
    Governed, explainable next-step operational recommendation for investigating an incident.

    Advisory only: does NOT directly trigger infrastructure mutation.
    """

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    step_id: str = Field(
        default_factory=lambda: f"step-{uuid4().hex[:10]}",
        description="Unique recommendation step identifier.",
    )
    action: str = Field(
        default="INVESTIGATE",
        alias="action_type",
        description="Proposed investigative action (e.g. collect_fresh_telemetry, inspect_dependency, validate_resource_pressure).",
    )
    title: str = Field(
        default="",
        description="Concise action title.",
    )
    target_resource: str = Field(
        default="",
        alias="target_host_id",
        description="Specific host, service, or dependency resource to inspect.",
    )
    reason: str = Field(
        default="",
        alias="description",
        description="Diagnostic rationale explaining why this step is recommended.",
    )
    motivating_evidence: list[str] = Field(
        default_factory=list,
        alias="triggering_evidence",
        description="Specific observed evidence items prompting this recommendation.",
    )
    uncertainty: str | None = Field(
        default=None,
        description="Material uncertainty or diagnostic gap motivating this step.",
    )
    uncertainties: list[str] = Field(
        default_factory=list,
        description="List of material uncertainties.",
    )
    affected_resources: list[str] = Field(
        default_factory=list,
        description="Affected resources.",
    )
    required_role: str = Field(
        default="operator",
        description="Minimum RBAC role required to authorize or perform this step.",
    )
    requires_approval: bool = Field(
        default=True,
        description="Whether this action requires human-in-the-loop approval before execution.",
    )
    requires_simulation: bool = Field(
        default=True,
        description="Whether pre-execution simulation is required.",
    )
    is_governed_action: bool = Field(
        default=True,
        description="Whether this recommendation is a governed action.",
    )
    governance_note: str = Field(
        default="",
        description="Governance policy note.",
    )

    @property
    def action_type(self) -> str:
        return self.action

    @property
    def description(self) -> str:
        return self.reason

    @property
    def triggering_evidence(self) -> list[str]:
        return self.motivating_evidence



class HostIncidentAnalysis(BaseModel):
    """
    Complete tenant-scoped host incident correlation and root-cause analysis aggregate.

    Gathers telemetry timeline, health assessments, dependency paths, competing hypotheses,
    and governed recommendations into an immutable, versioned diagnostic record.
    """

    model_config = ConfigDict(extra="ignore")

    analysis_id: str = Field(
        default_factory=lambda: f"hia-{uuid4().hex[:12]}",
        description="Unique identifier for this host incident correlation analysis.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="Authoritative tenant owning the target host and incident analysis.",
    )
    host_id: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="Target host identifier being investigated.",
    )
    incident_id: str | None = Field(
        default=None,
        description="Correlated platform incident ID if linked to an active incident.",
    )
    hostname: str = Field(
        ...,
        description="Human-readable hostname within tenant infrastructure.",
    )
    environment: str = Field(
        default="PRODUCTION",
        description="Authoritative operational environment (e.g. production, staging).",
    )
    status: HostIncidentAnalysisStatus = Field(
        default=HostIncidentAnalysisStatus.HYPOTHESIS_FORMULATED,
        description="Overall diagnostic lifecycle status.",
    )
    primary_category: FaultCategory | str = Field(
        default=FaultCategory.UNKNOWN,
        description="Primary fault category identified among competing hypotheses.",
    )
    confidence: float = Field(
        default=0.0,
        ge=0.0,
        le=1.0,
        description="Overall diagnostic confidence score for the primary hypothesis (0.0 to 1.0).",
    )
    severity: str = Field(
        default="medium",
        description="Severity classification of the incident condition.",
    )
    summary: str = Field(
        ...,
        min_length=1,
        description="Executive summary of correlation findings and diagnostic conclusions.",
    )
    confidence_rationale: str = Field(
        default="",
        description="Detailed explanation of confidence calculations and uncertainty factors.",
    )
    timeline: list[HostIncidentTimelineEvent] = Field(
        default_factory=list,
        description="Chronological event sequence observed across telemetry, health, and topology.",
    )
    hypotheses: list[HostIncidentHypothesis] = Field(
        default_factory=list,
        description="Competing root-cause hypotheses evaluated for this incident.",
    )
    selected_hypothesis: HostIncidentHypothesis | None = Field(
        default=None,
        description="Top-ranked hypothesis currently supported as most plausible root cause.",
    )
    affected_resources: list[str] = Field(
        default_factory=list,
        description="All infrastructure and application resources directly or transitively affected.",
    )
    dependency_paths: list[list[str]] = Field(
        default_factory=list,
        description="Observed dependency paths connecting affected resources.",
    )
    dependency_impact: HostDependencyImpact | None = Field(
        default=None,
        description="Engineering context graph blast-radius assessment.",
    )
    observation_refs: list[HostIncidentEvidenceRef | str] = Field(
        default_factory=list,
        description="Telemetry observation collection IDs or evidence refs correlated in this analysis.",
    )

    health_assessment_ids: list[str] = Field(
        default_factory=list,
        description="Host health assessment IDs evaluated during correlation.",
    )
    historical_incidents: list[HostHistoricalIncidentRef] = Field(
        default_factory=list,
        description="Historical incident correlations retrieved non-causally within tenant scope.",
    )
    recommended_actions: list[HostIncidentInvestigationStep] = Field(
        default_factory=list,
        description="Governed investigation and remediation recommendation steps.",
    )
    is_simulated: bool = Field(
        default=False,
        description="Flag indicating if underlying telemetry originates from simulated providers.",
    )
    analyzed_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when this analysis was executed.",
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when record was created.",
    )
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp of last update.",
    )

    @field_validator("analyzed_at", "created_at", "updated_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)
