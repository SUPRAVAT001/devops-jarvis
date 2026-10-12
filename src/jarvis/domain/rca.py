"""
Root-Cause Analysis (RCA) Domain Models for DevOps Jarvis Milestone 2 (M2).

Defines typed, immutable, tenant-scoped RCA entities, diagnostic hypotheses,
evidence references, root-cause proposals, and remediation proposals.

IMPORTANT ARCHITECTURAL INVARIANT:
RCA IS NOT EXECUTION.
RCA produces explainable diagnostic hypotheses and optional remediation proposals
synthesized as typed IntentSchema. RCA NEVER directly executes actions, mutates
Kubernetes, or calls the ExecutionController.
"""

from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from jarvis.domain.intent import IntentSchema


class FaultCategory(StrEnum):
    """Authoritative taxonomy of operational fault classes."""

    OOM = "OOM"
    DATABASE_DEADLOCK = "DATABASE_DEADLOCK"
    CONFIGURATION_DRIFT = "CONFIGURATION_DRIFT"
    NETWORK_PARTITION = "NETWORK_PARTITION"
    DISK_PRESSURE = "DISK_PRESSURE"
    APPLICATION_CRASH = "APPLICATION_CRASH"
    DEPENDENCY_FAILURE = "DEPENDENCY_FAILURE"
    UNKNOWN = "UNKNOWN"


class RootCauseStatus(StrEnum):
    """Lifecycle / confidence state of the RCA conclusion."""

    INCONCLUSIVE = "inconclusive"
    HYPOTHESIS_FORMULATED = "hypothesis_formulated"
    CONFIRMED = "confirmed"
    RESOLVED = "resolved"


class RemediationStatus(StrEnum):
    """Deterministic remediation proposal lifecycle and governance states."""

    PROPOSED = "proposed"
    ELIGIBLE = "eligible"
    UNSUPPORTED = "unsupported"
    REJECTED = "rejected"
    AWAITING_APPROVAL = "awaiting_approval"
    APPROVED = "approved"
    SIMULATING = "simulating"
    SIMULATION_FAILED = "simulation_failed"
    EXECUTING = "executing"
    VERIFYING = "verifying"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    ROLLED_BACK = "rolled_back"
    EXPIRED = "expired"


class EvidenceSourceType(StrEnum):
    """Authoritative taxonomy of evidence sources feeding RCA reasoning."""

    OPERATIONAL_EVENT = "operational_event"
    CHANGE_RECORD = "change_record"
    HEALTH_FINDING = "health_finding"
    DRIFT_FINDING = "drift_finding"
    TOPOLOGY_RELATION = "topology_relation"
    HISTORICAL_INCIDENT = "historical_incident"
    REMEDIATION_OUTCOME = "remediation_outcome"


class EvidenceQuality(StrEnum):
    """Confidence and provenance tier for an evidence item."""

    VERIFIED_FACT = "VERIFIED_FACT"
    DERIVED_SIGNAL = "DERIVED_SIGNAL"
    TEMPORAL_CORRELATION = "TEMPORAL_CORRELATION"
    HISTORICAL_ADVISORY = "HISTORICAL_ADVISORY"
    STALE = "STALE"
    PARTIAL = "PARTIAL"


class EvidenceConflict(BaseModel):
    """
    Explicit representation of conflicting or inconsistent platform facts.

    CRITICAL INVARIANT:
    The system must NOT silently resolve contradictions.
    Contradictions are preserved explicitly so operators and diagnostic
    reasoning evaluate both facts under uncertainty.
    """

    model_config = ConfigDict(extra="forbid")

    conflict_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this observed conflict.",
    )
    subject_resource: str = Field(
        ...,
        description="Target infrastructure resource where conflict was detected.",
    )
    dimension: str = Field(
        ...,
        description="Dimension of inconsistency (e.g. image, replicas, configuration, health).",
    )
    fact_a: str = Field(
        ...,
        description="First observed platform fact.",
    )
    fact_b: str = Field(
        ...,
        description="Second, contradictory observed platform fact.",
    )
    description: str = Field(
        ...,
        description="Explainable description of the conflict.",
    )
    detected_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when the conflict was identified.",
    )

    @field_validator("detected_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


class EvidenceReference(BaseModel):
    """
    Direct pointer to an underlying operational event supporting or refuting a hypothesis.
    """

    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(
        ...,
        description="Operational event identifier providing evidence.",
    )
    event_type: str = Field(
        ...,
        description="Type of the operational event (e.g. alert, log, k8s_event).",
    )
    source: str = Field(
        ...,
        description="Originating source adapter (e.g. alertmanager, loki, kubernetes).",
    )
    timestamp: datetime = Field(
        ...,
        description="Timestamp when the evidence event occurred.",
    )
    summary: str = Field(
        ...,
        min_length=1,
        description="Concise description of the specific evidence signal.",
    )
    relevance_score: float = Field(
        default=1.0,
        ge=0.0,
        le=1.0,
        description="Relative strength/weight of this evidence item (0.0 to 1.0).",
    )
    source_type: str = Field(
        default="operational_event",
        description="Originating evidence category.",
    )
    relevance_reason: str = Field(
        default="",
        description="Deterministic justification for why this evidence was selected.",
    )
    quality: str = Field(
        default="VERIFIED_FACT",
        description="Evidence quality / confidence classification.",
    )

    @field_validator("timestamp")
    @classmethod
    def ensure_utc_timestamp(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


class RCAEvidenceItem(BaseModel):
    """
    A typed, structured evidence item selected deterministically for RCA reasoning.

    Preserves source provenance, relevance reason, quality tier, and conflict links.
    """

    model_config = ConfigDict(extra="forbid")

    evidence_id: str = Field(
        ...,
        description="Unique identifier for this structured evidence item.",
    )
    source_type: EvidenceSourceType = Field(
        ...,
        description="Originating source type of this evidence.",
    )
    source_id: str = Field(
        ...,
        description="ID in originating system (event_id, change_id, finding_id, etc.).",
    )
    timestamp: datetime | None = Field(
        default=None,
        description="Timestamp associated with this evidence item, if applicable.",
    )
    relevance_score: float = Field(
        default=1.0,
        ge=0.0,
        le=1.0,
        description="Deterministic relevance score (0.0 to 1.0).",
    )
    relevance_reason: str = Field(
        ...,
        description="Explainable, non-causal reason why this item was selected.",
    )
    summary: str = Field(
        ...,
        min_length=1,
        description="Concise, sanitized summary of the evidence.",
    )
    details: dict[str, Any] = Field(
        default_factory=dict,
        description="Sanitized structured details (credentials strictly excluded).",
    )
    quality: EvidenceQuality = Field(
        default=EvidenceQuality.VERIFIED_FACT,
        description="Quality and provenance tier.",
    )
    is_conflicting: bool = Field(
        default=False,
        description="True if this evidence contradicts another observed fact.",
    )
    conflict_id: str | None = Field(
        default=None,
        description="Linked EvidenceConflict ID if conflicting.",
    )

    @field_validator("timestamp")
    @classmethod
    def ensure_utc_opt(cls, v: datetime | None) -> datetime | None:
        if v is None:
            return None
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


class DiagnosticHypothesis(BaseModel):
    """
    An explainable diagnostic explanation for the incident failure.
    """

    model_config = ConfigDict(extra="forbid")

    hypothesis_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this diagnostic hypothesis.",
    )
    incident_id: str = Field(
        ...,
        description="Incident under analysis.",
    )
    category: FaultCategory = Field(
        ...,
        description="Controlled fault taxonomy category.",
    )
    title: str = Field(
        ...,
        min_length=1,
        description="Concise diagnostic title.",
    )
    explanation: str = Field(
        ...,
        min_length=1,
        description="Detailed causal reasoning explaining the observed failure.",
    )
    confidence: float = Field(
        ...,
        ge=0.0,
        le=1.0,
        description="Diagnostic confidence score (0.0 to 1.0). NOT risk level or authorization.",
    )
    supporting_evidence: list[EvidenceReference] = Field(
        default_factory=list,
        description="Evidence items supporting this hypothesis.",
    )
    contradicting_evidence: list[EvidenceReference] = Field(
        default_factory=list,
        description="Evidence items that cast doubt or contradict this hypothesis.",
    )
    affected_resources: list[str] = Field(
        default_factory=list,
        description="Infrastructure components implicated by this hypothesis.",
    )
    reasoning_summary: str = Field(
        default="",
        description="Summary of chain-of-thought or rule-based deduction.",
    )
    uncertainty: str | None = Field(
        default=None,
        description="Explicit documentation of diagnostic uncertainty for this hypothesis.",
    )
    missing_evidence: list[str] = Field(
        default_factory=list,
        description="Explicit missing signals that would help prove or disprove this hypothesis.",
    )
    recommended_next_evidence: list[str] = Field(
        default_factory=list,
        description="Recommended diagnostic observations to distinguish hypotheses.",
    )
    historical_support: str | None = Field(
        default=None,
        description="Advisory note on historical incident similarities supporting this hypothesis.",
    )
    historical_conflict: str | None = Field(
        default=None,
        description="Advisory note on historical precedent contradicting this hypothesis.",
    )


class RootCauseProposal(BaseModel):
    """
    Synthesized root cause conclusion derived from diagnostic hypotheses.
    """

    model_config = ConfigDict(extra="forbid")

    proposal_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this root cause proposal.",
    )
    incident_id: str = Field(
        ...,
        description="Target incident ID.",
    )
    selected_hypothesis: DiagnosticHypothesis = Field(
        ...,
        description="Primary hypothesis selected as the most probable root cause.",
    )
    status: RootCauseStatus = Field(
        default=RootCauseStatus.HYPOTHESIS_FORMULATED,
        description="Status of the root cause determination.",
    )
    confidence: float = Field(
        ...,
        ge=0.0,
        le=1.0,
        description="Overall root-cause confidence score (0.0 to 1.0).",
    )
    explanation: str = Field(
        ...,
        min_length=1,
        description="Comprehensive explanation of the root cause.",
    )
    unresolved_uncertainty: str | None = Field(
        default=None,
        description="Explicit documentation of remaining unknowns or missing telemetry.",
    )
    supporting_evidence: list[EvidenceReference] = Field(
        default_factory=list,
        description="Primary evidence supporting the selected root cause.",
    )


class RemediationProposal(BaseModel):
    """
    Proposed remediation strategy bridging RCA to the M1 deterministic control plane.

    RCA proposes WHAT should be changed, never executing the change.
    When applicable, maps into a typed IntentSchema for M1 safety evaluation.
    """

    model_config = ConfigDict(extra="forbid")

    remediation_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this remediation proposal.",
    )
    incident_id: str = Field(
        ...,
        description="Associated incident ID.",
    )
    tenant_id: str = Field(
        default="",
        description="Authoritative tenant identifier scoping this remediation proposal.",
    )
    hypothesis_id: str = Field(
        ...,
        description="Hypothesis ID motivating this remediation.",
    )
    action_type: str = Field(
        ...,
        description="High-level operation type (e.g. restart, rollback, scale, investigate).",
    )
    target_service: str = Field(
        ...,
        description="Logical service targeted by the proposal.",
    )
    target_environment: str = Field(
        default="production",
        description="Target environment.",
    )
    target_workload: str | None = Field(
        default=None,
        description="Specific workload or deployment, if known.",
    )
    target_namespace: str | None = Field(
        default=None,
        description="Target Kubernetes namespace, if known.",
    )
    description: str = Field(
        ...,
        min_length=1,
        description="Human-readable description of the proposed operational change.",
    )
    rationale: str = Field(
        ...,
        min_length=1,
        description="Causal justification linking root cause to this remediation.",
    )
    reversibility: str = Field(
        default="reversible",
        description="Reversibility classification (reversible, partially_reversible, irreversible).",
    )
    affected_scope: list[str] = Field(
        default_factory=list,
        description="List of resources that will be touched if this remediation is executed.",
    )
    uncertainty: str | None = Field(
        default=None,
        description="Caveats or preconditions required before execution.",
    )
    requires_human_review: bool = Field(
        default=True,
        description="Safety flag: true if human approval is recommended prior to execution.",
    )
    status: RemediationStatus = Field(
        default=RemediationStatus.PROPOSED,
        description="Current remediation governance lifecycle status.",
    )
    task_id: str | None = Field(
        default=None,
        description="Linked M1 Task ID once submitted to the M1 control plane.",
    )
    generated_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when the proposal was generated.",
    )
    proposed_intent: IntentSchema | None = Field(
        default=None,
        description="Typed M1 IntentSchema, if remediation can be formulated as a standard M1 intent.",
    )

    @property
    def proposal_id(self) -> str:
        """Alias for remediation_id matching Phase 1 contract."""
        return self.remediation_id

    @model_validator(mode="before")
    @classmethod
    def handle_proposal_id_alias(cls, data: Any) -> Any:
        if isinstance(data, dict):
            if "proposal_id" in data and "remediation_id" not in data:
                data["remediation_id"] = data["proposal_id"]
            if "proposal_id" in data:
                data.pop("proposal_id", None)
        return data

    @field_validator("generated_at")
    @classmethod
    def ensure_utc_generated_at(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


class RCAAnalysis(BaseModel):
    """
    Authoritative, immutable RCA Analysis record.
    Preserves versioned diagnostic history for an incident without overwriting past analyses.
    """

    model_config = ConfigDict(extra="forbid")

    analysis_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this RCA analysis run.",
    )
    incident_id: str = Field(
        ...,
        description="Target incident ID.",
    )
    tenant_id: str = Field(
        ...,
        description="Authoritative tenant scoping this analysis.",
    )
    version: int = Field(
        default=1,
        ge=1,
        description="Monotonically increasing version number for this incident's RCA runs.",
    )
    status: RootCauseStatus = Field(
        default=RootCauseStatus.HYPOTHESIS_FORMULATED,
        description="Overall analysis status.",
    )
    primary_category: FaultCategory = Field(
        default=FaultCategory.UNKNOWN,
        description="Primary fault category identified.",
    )
    confidence: float = Field(
        ...,
        ge=0.0,
        le=1.0,
        description="Confidence score for the primary finding (0.0 to 1.0).",
    )
    summary: str = Field(
        ...,
        min_length=1,
        description="High-level executive summary of diagnostic findings.",
    )
    hypotheses: list[DiagnosticHypothesis] = Field(
        default_factory=list,
        description="All evaluated diagnostic hypotheses.",
    )
    root_cause_proposal: RootCauseProposal | None = Field(
        default=None,
        description="Selected root-cause conclusion, if evidence is sufficient.",
    )
    remediation_proposal: RemediationProposal | None = Field(
        default=None,
        description="Proposed remediation action, if applicable.",
    )
    deterministic_signals: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Deterministic pattern detector signals computed prior to or alongside LLM reasoning.",
    )
    evidence_snapshot: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Snapshot of operational evidence events evaluated during this analysis run.",
    )
    provider_metadata: dict[str, Any] = Field(
        default_factory=dict,
        description="Metadata regarding the LLM provider, model name, and prompt metrics.",
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when the analysis was completed.",
    )

    @field_validator("created_at")
    @classmethod
    def ensure_utc_created_at(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)
