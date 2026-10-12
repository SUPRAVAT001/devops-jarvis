"""
M5 Phase 4 — Cross-Environment Change Impact & Engineering Reasoning Domain Models.

Defines typed, immutable, tenant-scoped domain models for:
- EnvironmentIdentity & EnvironmentType
- ChangeLineage: Deterministic detection of artifact and workload lineage across environments
- LineageEvidence: Concrete evidence backing lineage and promotion detection
- CrossEnvironmentCorrelation: Deterministic temporal and structural correlation between environments
- EnvironmentDrift: Structured representation of differences (image, replica, config) between environments
- CrossEnvironmentImpactForecast: Advisory forecast of cross-environment change impact
- CrossEnvironmentContext: Unified composite context for cross-environment reasoning

SAFETY INVARIANTS:
1. DETERMINISTIC FACTS FIRST: Inferences explicitly separated from observed facts.
2. CORRELATION != CAUSATION: Temporal correlations must never assert causality without deterministic proof.
3. ADVISORY ONLY: Change intelligence is informational; it NEVER executes, promotes, or approves actions.
4. NO CREDENTIALS: All secrets, tokens, keys, and credentials are scrubbed.
5. TENANT ISOLATION: Enforced on every model and query.
6. UNKNOWN != NO IMPACT: Missing telemetry is explicitly marked UNKNOWN or STALE, never assumed safe.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator

from jarvis.domain.graph import (
    BlastRadiusClassification,
    ChangeKind,
    NodeType,
    validate_image_digest,
)


# ---------------------------------------------------------------------------
# Enumerations
# ---------------------------------------------------------------------------


class EnvironmentType(StrEnum):
    """Authoritative deployment environment tiers."""

    DEVELOPMENT = "development"
    STAGING = "staging"
    PRODUCTION = "production"
    TESTING = "testing"
    UNKNOWN = "unknown"


class LineageRelationType(StrEnum):
    """
    Deterministic classification of relationship between changes across environments.
    """

    PROMOTION = "promotion"                  # Proven promotion via matching artifact + temporal sequence + metadata
    CORRELATED_ARTIFACT = "correlated_artifact"  # Same workload and version/image observed without explicit promotion ID
    DRIFTED_VERSION = "drifted_version"      # Same workload with divergent version across environments
    INDEPENDENT_CHANGE = "independent_change" # Unrelated change on same resource
    UNKNOWN = "unknown"                      # Insufficient evidence to classify


class EvidenceClassification(StrEnum):
    """Epistemic quality of cross-environment evidence."""

    OBSERVED = "OBSERVED"        # Authoritatively observed from system logs, tasks, or k8s state
    CORRELATED = "CORRELATED"    # Temporal or structural correlation with mathematical proof
    INFERRED = "INFERRED"        # Derived via deterministic heuristic (e.g. version tag progression)
    UNKNOWN = "UNKNOWN"          # Missing or unverifiable observation


class DriftClassification(StrEnum):
    """Semantic classification of environment drift."""

    EXPECTED = "EXPECTED"        # Expected operational variance (e.g., staging testing newer version)
    OBSERVED = "OBSERVED"        # Divergence observed without verified rollout intent
    CRITICAL_DRIFT = "CRITICAL_DRIFT"  # Severe divergence (e.g., config mismatch causing failure)
    UNKNOWN = "UNKNOWN"          # Telemetry missing or incomplete


# ---------------------------------------------------------------------------
# Evidence & Lineage Models
# ---------------------------------------------------------------------------


class LineageEvidence(BaseModel):
    """
    Concrete evidence item supporting a cross-environment relationship or promotion.
    """

    model_config = ConfigDict(extra="forbid")

    evidence_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this evidence item.",
    )
    evidence_type: str = Field(
        ...,
        description="Type of evidence: matching_image_digest, matching_image_tag, matching_workload, temporal_sequence, pipeline_correlation_id.",
    )
    classification: EvidenceClassification = Field(
        default=EvidenceClassification.OBSERVED,
        description="Epistemic tier of this evidence item.",
    )
    description: str = Field(
        ...,
        description="Human-readable factual description of the observed evidence.",
    )
    observed_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Authoritative timestamp when this evidence was observed.",
    )
    source_change_id: str | None = Field(
        default=None,
        description="Change ID from the originating environment, if applicable.",
    )
    target_change_id: str | None = Field(
        default=None,
        description="Change ID from the target environment, if applicable.",
    )
    properties: dict[str, Any] = Field(
        default_factory=dict,
        description="Sanitized metadata attributes (zero credentials).",
    )

    @field_validator("observed_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


class ChangeLineage(BaseModel):
    """
    Deterministic tracking of change progression between environments.
    """

    model_config = ConfigDict(extra="forbid")

    lineage_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this change lineage record.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant identifier.",
    )
    workload_name: str = Field(
        ...,
        description="Name of the workload tracked across environments.",
    )
    source_environment: str = Field(
        ...,
        description="Upstream source environment (e.g. development, staging).",
    )
    target_environment: str = Field(
        ...,
        description="Downstream target environment (e.g. staging, production).",
    )
    source_change_id: str | None = Field(
        default=None,
        description="Change ID in the source environment.",
    )
    target_change_id: str | None = Field(
        default=None,
        description="Change ID in the target environment.",
    )
    source_cluster: str | None = Field(
        default=None,
        description="Source cluster ID.",
    )
    target_cluster: str | None = Field(
        default=None,
        description="Target cluster ID.",
    )
    source_version: str | None = Field(
        default=None,
        description="Artifact or image version in source environment.",
    )
    target_version: str | None = Field(
        default=None,
        description="Artifact or image version in target environment.",
    )
    source_digest: str | None = Field(
        default=None,
        description="Immutable cryptographic OCI/container image digest in source environment.",
    )
    target_digest: str | None = Field(
        default=None,
        description="Immutable cryptographic OCI/container image digest in target environment.",
    )
    relationship_type: LineageRelationType = Field(
        default=LineageRelationType.UNKNOWN,
        description="Classified relationship type.",
    )
    temporal_delta_seconds: float | None = Field(
        default=None,
        description="Seconds elapsed from source change to target change. Positive = source preceded target.",
    )
    confidence: float = Field(
        default=0.0,
        ge=0.0,
        le=1.0,
        description="Deterministic confidence score based on evidence strength.",
    )
    is_promotion: bool = Field(
        default=False,
        description="True if evidence confirms sequential promotion of the same artifact.",
    )
    evidence: list[LineageEvidence] = Field(
        default_factory=list,
        description="Concrete evidence items substantiating this lineage.",
    )
    lineage_notes: str = Field(
        default="",
        description="Summary explanation of the lineage determination.",
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when this lineage record was generated.",
    )

    @field_validator("created_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)

    @field_validator("source_digest", "target_digest")
    @classmethod
    def validate_digests(cls, v: str | None) -> str | None:
        return validate_image_digest(v)


# ---------------------------------------------------------------------------
# Cross-Environment Correlation
# ---------------------------------------------------------------------------


class CrossEnvironmentCorrelation(BaseModel):
    """
    Deterministic temporal and structural correlation between an upstream change
    and a downstream environment observation (incident, health finding, or change).

    IMPORTANT: This represents CORRELATION, NEVER CAUSATION.
    """

    model_config = ConfigDict(extra="forbid")

    correlation_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this cross-environment correlation.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant identifier.",
    )
    source_environment: str = Field(
        ...,
        description="Environment where the originating change occurred.",
    )
    target_environment: str = Field(
        ...,
        description="Environment where the correlated observation occurred.",
    )
    source_change_id: str = Field(
        ...,
        description="Originating change record ID.",
    )
    source_change_kind: ChangeKind = Field(
        ...,
        description="Classification of originating change.",
    )
    target_observation_id: str = Field(
        ...,
        description="Target incident ID, health finding ID, or change ID.",
    )
    target_observation_type: str = Field(
        ...,
        description="Classification: incident, health_finding, or change.",
    )
    workload_name: str = Field(
        ...,
        description="Workload associated with the correlation.",
    )
    source_version: str | None = Field(
        default=None,
        description="Artifact or version involved in source change.",
    )
    target_version: str | None = Field(
        default=None,
        description="Artifact or version involved in target observation.",
    )
    time_delta_seconds: float = Field(
        ...,
        description="Seconds elapsed between source change and target observation.",
    )
    evidence_classification: EvidenceClassification = Field(
        default=EvidenceClassification.CORRELATED,
        description="Classification of the correlation signal.",
    )
    shared_attributes: list[str] = Field(
        default_factory=list,
        description="Attributes shared between source and target (e.g. workload, image_tag, dependency).",
    )
    description: str = Field(
        ...,
        description="Non-causal summary of the temporal correlation.",
    )
    evidence_strength: float = Field(
        default=0.5,
        ge=0.0,
        le=1.0,
        description="Normalized correlation strength based on attribute overlap and temporal proximity.",
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when correlation was computed.",
    )

    @field_validator("created_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# Environment Drift
# ---------------------------------------------------------------------------


class EnvironmentDrift(BaseModel):
    """
    Deterministic evaluation of configuration, version, and replica drift between environments.
    """

    model_config = ConfigDict(extra="forbid")

    drift_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this drift record.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant identifier.",
    )
    workload_name: str = Field(
        ...,
        description="Workload evaluated for cross-environment drift.",
    )
    source_environment: str = Field(
        ...,
        description="Reference environment (typically staging or development).",
    )
    target_environment: str = Field(
        ...,
        description="Target environment (typically production).",
    )
    source_cluster: str | None = Field(
        default=None,
        description="Source cluster ID.",
    )
    target_cluster: str | None = Field(
        default=None,
        description="Target cluster ID.",
    )
    image_drift: bool = Field(
        default=False,
        description="True if container image or version differs.",
    )
    source_image: str | None = Field(
        default=None,
        description="Observed image in source environment.",
    )
    target_image: str | None = Field(
        default=None,
        description="Observed image in target environment.",
    )
    replica_drift: bool = Field(
        default=False,
        description="True if replica counts differ.",
    )
    source_replicas: int | None = Field(
        default=None,
        description="Observed replicas in source environment.",
    )
    target_replicas: int | None = Field(
        default=None,
        description="Observed replicas in target environment.",
    )
    config_drift: bool = Field(
        default=False,
        description="True if other configuration properties differ.",
    )
    drift_details: list[str] = Field(
        default_factory=list,
        description="Itemized explanations of detected differences.",
    )
    classification: DriftClassification = Field(
        default=DriftClassification.OBSERVED,
        description="Semantic classification of the drift.",
    )
    is_stale: bool = Field(
        default=False,
        description="True if source or target topology observations are older than freshness threshold.",
    )
    is_unknown: bool = Field(
        default=False,
        description="True if either environment lacks topology records for this workload.",
    )
    observed_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when drift was evaluated.",
    )

    @field_validator("observed_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# Change Impact Forecast & Composite Context
# ---------------------------------------------------------------------------


class CrossEnvironmentImpactForecast(BaseModel):
    """
    Advisory forecast of cross-environment change impact based on deterministic graph
    topology, dependency blast radius, and historical incident intelligence.

    MANDATORY INVARIANT: This is ADVISORY INTELLIGENCE only.
    It does NOT authorize, approve, or execute deployments or promotions.
    """

    model_config = ConfigDict(extra="forbid")

    forecast_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this impact forecast.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant identifier.",
    )
    source_change_id: str | None = Field(
        default=None,
        description="Source change record ID being analyzed for promotion impact.",
    )
    source_workload: str = Field(
        ...,
        description="Source workload name.",
    )
    source_environment: str = Field(
        ...,
        description="Originating environment (e.g. staging).",
    )
    source_version: str | None = Field(
        default=None,
        description="Artifact version in the source change.",
    )
    target_environment: str = Field(
        default="production",
        description="Prospective target environment for impact assessment.",
    )
    related_production_workloads: list[str] = Field(
        default_factory=list,
        description="Direct and transitive workloads in target environment related to this change.",
    )
    related_production_resources: list[str] = Field(
        default_factory=list,
        description="Underlying services, namespaces, or infrastructure resources in target environment.",
    )
    blast_radius_classification: BlastRadiusClassification = Field(
        default=BlastRadiusClassification.UNKNOWN,
        description="Advisory blast-radius classification in target environment.",
    )
    recent_source_health: str = Field(
        default="UNKNOWN",
        description="Recent health status of source workload in source environment.",
    )
    historical_incident_count: int = Field(
        default=0,
        ge=0,
        description="Count of past similar incidents associated with this workload or change.",
    )
    confidence: float = Field(
        default=0.5,
        ge=0.0,
        le=1.0,
        description="Deterministic confidence score of the forecast based on evidence availability.",
    )
    reasoning: list[str] = Field(
        default_factory=list,
        description="Itemized deterministic rationale supporting the forecast.",
    )
    advisory_disclaimer: str = Field(
        default=(
            "ADVISORY ONLY: This cross-environment impact forecast is informational engineering "
            "intelligence. It does not authorize, approve, or execute deployments or promotions. "
            "All actions require governed M1 execution pipeline evaluation."
        ),
        description="Mandatory disclaimer affirming bounded autonomy.",
    )
    is_unknown: bool = Field(
        default=False,
        description="True if topology or health data is incomplete.",
    )
    is_stale: bool = Field(
        default=False,
        description="True if source data exceeds freshness threshold.",
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when forecast was assembled.",
    )

    @field_validator("created_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


class CrossEnvironmentContext(BaseModel):
    """
    Composite cross-environment intelligence package for an incident, workload, or change.
    """

    model_config = ConfigDict(extra="forbid")

    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant identifier.",
    )
    target_workload: str = Field(
        ...,
        description="Workload analyzed.",
    )
    lineages: list[ChangeLineage] = Field(
        default_factory=list,
        description="Detected change lineages across environments.",
    )
    correlations: list[CrossEnvironmentCorrelation] = Field(
        default_factory=list,
        description="Pre-incident or inter-environment temporal correlations.",
    )
    drifts: list[EnvironmentDrift] = Field(
        default_factory=list,
        description="Configuration and version drifts between environments.",
    )
    forecast: CrossEnvironmentImpactForecast | None = Field(
        default=None,
        description="Advisory impact forecast for prospective promotion.",
    )
    recent_cross_environment_changes: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Recent changes across all environments for this workload.",
    )
    summary_notes: list[str] = Field(
        default_factory=list,
        description="Factual summary notes highlighting key findings.",
    )
    is_unknown: bool = Field(
        default=False,
        description="True if multi-environment topology is missing.",
    )
    is_stale: bool = Field(
        default=False,
        description="True if source observations are stale.",
    )
    assembled_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp of context assembly.",
    )

    @field_validator("assembled_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)
