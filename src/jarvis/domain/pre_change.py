"""
M5 Phase 5 — Predictive Change Risk & Pre-Change Engineering Intelligence Domain Models.

Defines typed, immutable, tenant-scoped domain models for:
- ProvenanceTier & ArtifactProvenance: Cryptographic container image digest provenance
- ForecastConcernLevel & ChangeRiskForecast: Advisory risk concern levels and factors
- PredictedImpact: Blast-radius and dependency impact prediction
- HistoricalChangePattern: Grounding in historical failure/remediation memory
- ChangeEvidence: Epistemically classified supporting facts
- PreChangeSimulationContext: Preconditions and verifications for SimulationService
- PreChangeAssessment: Aggregate root combining all pre-change intelligence

CRITICAL ARCHITECTURAL RULES:
1. ADVISORY ONLY: M5.5 is informational forecasting intelligence.
   It NEVER authorizes, approves, rejects, executes, promotes, or rolls back changes.
2. NOT A RISK ENGINE: M5.5 MUST NOT become a second RiskEngine.
   Concern levels (INFORMATIONAL..CRITICAL_CONCERN) are NOT M1 RiskLevels.
3. DETERMINISTIC FACTS FIRST: Inferences explicitly separated from observed facts.
4. CORRELATION != CAUSATION: Correlated events must not assert causality.
5. NO CREDENTIALS: All secrets, tokens, keys, and credentials are scrubbed.
6. TENANT ISOLATION: Strictly enforced on every model and query.
7. UNKNOWN != SAFE: Missing telemetry is explicitly marked UNKNOWN or STALE.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator

from jarvis.domain.cross_environment import EvidenceClassification
from jarvis.domain.graph import (
    BlastRadiusClassification,
    validate_image_digest,
)

# ---------------------------------------------------------------------------
# Mandatory Advisory Disclaimer
# ---------------------------------------------------------------------------

M5_5_ADVISORY_DISCLAIMER: str = (
    "ADVISORY ONLY: This pre-change engineering assessment does not authorize, "
    "approve, reject, execute, promote, or rollback infrastructure changes. "
    "All actions remain subject to the governed M1 execution pipeline."
)


# ---------------------------------------------------------------------------
# Enumerations
# ---------------------------------------------------------------------------


class ProvenanceTier(StrEnum):
    """
    Cryptographic container image artifact provenance classification.
    Builds on M5.4 GAP-4 image digest provenance.
    """

    IMMUTABLE_DIGEST_VERIFIED = "IMMUTABLE_DIGEST_VERIFIED"  # Matching sha256 + confirmed promotion
    MUTABLE_TAG_MATCH = "MUTABLE_TAG_MATCH"                  # Matching tag but unverified digest
    DIGEST_DIVERGENCE = "DIGEST_DIVERGENCE"                  # Same tag, different digest (tag collision)
    UNVERIFIED_ARTIFACT = "UNVERIFIED_ARTIFACT"              # Missing digest, unpromoted tag
    UNKNOWN = "UNKNOWN"                                      # Missing or unverifiable telemetry


class ForecastConcernLevel(StrEnum):
    """
    Advisory pre-change engineering concern level.

    CRITICAL ARCHITECTURAL INVARIANT:
    These are ADVISORY concern levels, NOT M1 RiskLevel (LOW, MEDIUM, HIGH, CRITICAL).
    M5.5 does NOT make authoritative risk decisions; M1 RiskEngine remains sole authority.
    """

    INFORMATIONAL = "INFORMATIONAL"
    LOW_CONCERN = "LOW_CONCERN"
    MODERATE_CONCERN = "MODERATE_CONCERN"
    ELEVATED_CONCERN = "ELEVATED_CONCERN"
    CRITICAL_CONCERN = "CRITICAL_CONCERN"


class AssessmentStatus(StrEnum):
    """Lifecycle status of a PreChangeAssessment."""

    PENDING = "PENDING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


# ---------------------------------------------------------------------------
# Helper Functions
# ---------------------------------------------------------------------------


def _ensure_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# Change Evidence
# ---------------------------------------------------------------------------


class ChangeEvidence(BaseModel):
    """
    Concrete supporting evidence item for pre-change engineering assessments.
    Epistemically classified (OBSERVED, CORRELATED, INFERRED, UNKNOWN).
    """

    model_config = ConfigDict(extra="forbid")

    evidence_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this evidence item.",
    )
    evidence_type: str = Field(
        ...,
        description=(
            "Type of evidence: image_digest_match, critical_dependency_unhealthy, "
            "environment_drift, past_incident, etc."
        ),
    )
    classification: EvidenceClassification = Field(
        default=EvidenceClassification.OBSERVED,
        description="Epistemic tier of this evidence item (OBSERVED, CORRELATED, INFERRED, UNKNOWN).",
    )
    source_reference: str = Field(
        ...,
        description="Source subsystem or external reference (e.g. context_graph, dependency_safety, health, memory).",
    )
    description: str = Field(
        ...,
        description="Factual, human-readable description of the observed evidence.",
    )
    confidence: float = Field(
        default=1.0,
        ge=0.0,
        le=1.0,
        description="Confidence in this evidence observation.",
    )
    observed_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Authoritative timestamp when this evidence was observed.",
    )
    is_stale: bool = Field(
        default=False,
        description="True if evidence exceeds freshness threshold.",
    )
    is_unknown: bool = Field(
        default=False,
        description="True if evidence represents an unknown or missing state.",
    )
    properties: dict[str, Any] = Field(
        default_factory=dict,
        description="Sanitized metadata properties.",
    )

    @field_validator("observed_at")
    @classmethod
    def validate_utc(cls, v: datetime) -> datetime:
        return _ensure_utc(v) or datetime.now(timezone.utc)


# ---------------------------------------------------------------------------
# Artifact Provenance
# ---------------------------------------------------------------------------


class ArtifactProvenance(BaseModel):
    """
    Cryptographic artifact provenance assessment.
    Reuses M5.4 image digest validation contract (sha256:<64 hex>).
    Never fabricates a digest.
    """

    model_config = ConfigDict(extra="forbid")

    image_repository: str = Field(
        ...,
        min_length=1,
        description="Container image repository name.",
    )
    image_tag: str = Field(
        ...,
        min_length=1,
        description="Target image tag.",
    )
    image_digest: str | None = Field(
        default=None,
        description="Target immutable OCI image digest (sha256:<64 hex characters>).",
    )
    provenance_tier: ProvenanceTier = Field(
        ...,
        description="Provenance classification tier.",
    )
    upstream_environment: str | None = Field(
        default=None,
        description="Source environment of prior deployment if known.",
    )
    upstream_digest: str | None = Field(
        default=None,
        description="Upstream deployment image digest if known.",
    )
    promotion_lineage_id: str | None = Field(
        default=None,
        description="Identifier of verified cross-environment promotion lineage if available.",
    )
    is_divergent: bool = Field(
        default=False,
        description="True if tag collision or digest divergence was detected.",
    )
    confidence: float = Field(
        default=1.0,
        ge=0.0,
        le=1.0,
        description="Confidence in provenance assessment.",
    )
    source_references: list[str] = Field(
        default_factory=list,
        description="References to backing evidence items.",
    )
    verification_notes: str = Field(
        ...,
        description="Human-readable explanation of provenance verification.",
    )

    @field_validator("image_digest", "upstream_digest")
    @classmethod
    def validate_digests(cls, v: str | None) -> str | None:
        return validate_image_digest(v)


# ---------------------------------------------------------------------------
# Change Risk Forecast & Factors
# ---------------------------------------------------------------------------


class ChangeRiskFactor(BaseModel):
    """
    Individual advisory risk or concern factor identified during pre-change analysis.
    """

    model_config = ConfigDict(extra="forbid")

    factor_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this risk factor.",
    )
    category: str = Field(
        ...,
        description="Category: artifact, dependency, health, drift, historical, etc.",
    )
    severity: ForecastConcernLevel = Field(
        ...,
        description="Advisory concern level for this individual factor.",
    )
    summary: str = Field(
        ...,
        description="Concise description of the identified risk factor.",
    )
    evidence_refs: list[str] = Field(
        default_factory=list,
        description="IDs of backing ChangeEvidence items.",
    )
    escalation_recommendation: str | None = Field(
        default=None,
        description="Advisory note recommending escalation to M1 RiskEngine.",
    )


class ChangeRiskForecast(BaseModel):
    """
    Composite advisory risk forecast for a planned change.
    """

    model_config = ConfigDict(extra="forbid")

    overall_concern: ForecastConcernLevel = Field(
        ...,
        description="Overall advisory concern level.",
    )
    risk_factors: list[ChangeRiskFactor] = Field(
        default_factory=list,
        description="Identified risk factors.",
    )
    confidence: float = Field(
        default=1.0,
        ge=0.0,
        le=1.0,
        description="Confidence score in the forecast (0.0 to 1.0).",
    )
    summary: str = Field(
        ...,
        description="Concise summary of pre-change risk forecast.",
    )


# ---------------------------------------------------------------------------
# Predicted Impact
# ---------------------------------------------------------------------------


class PredictedImpact(BaseModel):
    """
    Advisory blast-radius and dependency impact prediction.
    Reuses existing BlastRadiusClassification.
    """

    model_config = ConfigDict(extra="forbid")

    blast_radius_classification: BlastRadiusClassification = Field(
        ...,
        description="Advisory blast radius classification.",
    )
    affected_workloads: list[str] = Field(
        default_factory=list,
        description="Workloads directly or indirectly affected.",
    )
    affected_environments: list[str] = Field(
        default_factory=list,
        description="Environments potentially affected.",
    )
    affected_namespaces: list[str] = Field(
        default_factory=list,
        description="Namespaces potentially affected.",
    )
    upstream_dependencies: list[str] = Field(
        default_factory=list,
        description="Direct upstream dependencies of the target workload.",
    )
    downstream_dependents: list[str] = Field(
        default_factory=list,
        description="Transitive downstream dependents of the target workload.",
    )
    unhealthy_dependencies_count: int = Field(
        default=0,
        ge=0,
        description="Number of unhealthy upstream dependencies detected.",
    )
    degraded_dependents_count: int = Field(
        default=0,
        ge=0,
        description="Number of degraded downstream dependents detected.",
    )
    confidence: float = Field(
        default=1.0,
        ge=0.0,
        le=1.0,
        description="Confidence in impact prediction.",
    )
    uncertainty: list[str] = Field(
        default_factory=list,
        description="Areas of missing topology or uncertain propagation.",
    )
    evidence_refs: list[str] = Field(
        default_factory=list,
        description="References to supporting ChangeEvidence items.",
    )
    impact_summary: str = Field(
        ...,
        description="Human-readable summary of predicted impact.",
    )


# ---------------------------------------------------------------------------
# Historical Change Pattern
# ---------------------------------------------------------------------------


class HistoricalChangePattern(BaseModel):
    """
    Historical change or failure pattern matched against organizational memory.
    """

    model_config = ConfigDict(extra="forbid")

    pattern_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this pattern record.",
    )
    pattern_type: str = Field(
        ...,
        description="Pattern classification: similar_workload_failure, rollback_recurrence, version_defect, etc.",
    )
    workload: str = Field(
        ...,
        min_length=1,
        description="Workload name associated with the historical pattern.",
    )
    environment: str = Field(
        ...,
        min_length=1,
        description="Environment name associated with the historical pattern.",
    )
    similarity_score: float = Field(
        default=1.0,
        ge=0.0,
        le=1.0,
        description="Similarity or relevance score to the current planned change.",
    )
    incident_id: str | None = Field(
        default=None,
        description="Matching historical incident identifier if applicable.",
    )
    change_id: str | None = Field(
        default=None,
        description="Matching historical change record identifier if applicable.",
    )
    title: str = Field(
        ...,
        description="Title or summary of the historical pattern.",
    )
    root_cause_summary: str | None = Field(
        default=None,
        description="Root cause summary from historical post-mortem if known.",
    )
    previous_outcome: str | None = Field(
        default=None,
        description="Outcome of the previous change/incident (e.g. rolled_back, degraded, resolved).",
    )
    recurrence_indicator: bool = Field(
        default=False,
        description="True if recurrence probability is evaluated as elevated.",
    )
    evidence_refs: list[str] = Field(
        default_factory=list,
        description="References to supporting ChangeEvidence items.",
    )
    lessons_learned: list[str] = Field(
        default_factory=list,
        description="Historical remediation or post-mortem lessons learned.",
    )


# ---------------------------------------------------------------------------
# Pre-Change Simulation Context
# ---------------------------------------------------------------------------


class PreChangeSimulationContext(BaseModel):
    """
    Enriched pre-change context passed to SimulationService.
    """

    model_config = ConfigDict(extra="forbid")

    predicted_blast_radius: str = Field(
        ...,
        description="Blast radius classification string for simulation input.",
    )
    precondition_warnings: list[str] = Field(
        default_factory=list,
        description="Specific precondition warnings to check during dry run.",
    )
    required_post_verifications: list[str] = Field(
        default_factory=list,
        description="Post-execution telemetry checks required if executed.",
    )
    provenance_verified: bool = Field(
        default=False,
        description="True if immutable digest provenance was verified.",
    )


# ---------------------------------------------------------------------------
# Pre-Change Assessment (Aggregate Root)
# ---------------------------------------------------------------------------


class PreChangeAssessment(BaseModel):
    """
    Aggregate root for Pre-Change Engineering Intelligence.

    Preserves comprehensive pre-change intelligence:
    - Artifact cryptographic provenance
    - Advisory risk forecast & concern factors
    - Predicted blast radius and dependency impact
    - Historical failure patterns and organizational memory
    - Supporting epistemic evidence
    - Simulation context

    IMMUTABLE INVARIANT:
    Must contain the mandatory advisory disclaimer.
    Does not authorize, approve, or execute changes.
    """

    model_config = ConfigDict(extra="forbid")

    assessment_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this pre-change assessment.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant scope.",
    )
    task_id: str | None = Field(
        default=None,
        description="Associated execution task identifier if available.",
    )
    action_id: str | None = Field(
        default=None,
        description="Associated ActionSchema identifier if available.",
    )
    intent_reference: str | None = Field(
        default=None,
        description="Originating intent reference or text.",
    )
    workload_name: str = Field(
        ...,
        min_length=1,
        description="Target workload name.",
    )
    target_environment: str = Field(
        ...,
        min_length=1,
        description="Target deployment environment (e.g. production, staging).",
    )
    target_namespace: str | None = Field(
        default=None,
        description="Target Kubernetes namespace.",
    )
    target_cluster: str | None = Field(
        default=None,
        description="Target cluster identifier.",
    )
    action_type: str | None = Field(
        default=None,
        description="Action type evaluated (e.g. kubernetes.deploy_workload).",
    )

    # Core Subsystem Intelligence
    artifact_provenance: ArtifactProvenance = Field(
        ...,
        description="Cryptographic container image artifact provenance.",
    )
    risk_forecast: ChangeRiskForecast = Field(
        ...,
        description="Advisory risk forecast and concern factors.",
    )
    predicted_impact: PredictedImpact = Field(
        ...,
        description="Predicted blast radius and dependency impact.",
    )
    historical_patterns: list[HistoricalChangePattern] = Field(
        default_factory=list,
        description="Historical failure and change patterns.",
    )
    evidence_items: list[ChangeEvidence] = Field(
        default_factory=list,
        description="Epistemically classified supporting evidence items.",
    )
    simulation_context: PreChangeSimulationContext = Field(
        ...,
        description="Enriched context for SimulationService.",
    )

    # Uncertainty & Telemetry Freshness
    uncertainty: list[str] = Field(
        default_factory=list,
        description="Identified areas of uncertainty or missing state.",
    )
    is_unknown: bool = Field(
        default=False,
        description="True if critical telemetry or topology was missing.",
    )
    is_stale: bool = Field(
        default=False,
        description="True if telemetry exceeded the freshness threshold.",
    )

    # Authoritative M1 Governance Context (if evaluated)
    authoritative_m1_plan_risk: str | None = Field(
        default=None,
        description="Authoritative M1 Plan Risk level if evaluated by M1 RiskEngine.",
    )

    # Lifecycle & Governance
    status: AssessmentStatus = Field(
        default=AssessmentStatus.COMPLETED,
        description="Assessment status.",
    )
    schema_version: str = Field(
        default="1.0",
        description="Pre-change assessment schema version.",
    )
    advisory_disclaimer: str = Field(
        default=M5_5_ADVISORY_DISCLAIMER,
        description="Mandatory immutable advisory disclaimer.",
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when assessment was initialized.",
    )
    completed_at: datetime | None = Field(
        default=None,
        description="Timestamp when assessment was completed.",
    )

    @field_validator("advisory_disclaimer")
    @classmethod
    def validate_advisory_disclaimer(cls, v: str) -> str:
        if not v or "ADVISORY ONLY" not in v:
            raise ValueError(
                "PreChangeAssessment must preserve the mandatory advisory disclaimer."
            )
        return v

    @field_validator("created_at", "completed_at")
    @classmethod
    def validate_utc(cls, v: datetime | None) -> datetime | None:
        return _ensure_utc(v)

    @property
    def workload(self) -> str:
        """Alias for workload_name."""
        return self.workload_name

    @property
    def evidence(self) -> list[ChangeEvidence]:
        """Alias for evidence_items."""
        return self.evidence_items
