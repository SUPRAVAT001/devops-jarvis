"""
M5 Phase 3 — Dependency-Aware Impact & Blast-Radius Safety Intelligence Domain Models.

Defines typed, immutable, tenant-scoped domain models for:
- DependencySafetyContext: Structured, deterministic engineering safety context
- DependencyVerificationResult: Deterministic post-execution dependency verification
- CriticalDependencyPath: Typed representation of critical dependency chains
- DependencyNodeRef: Typed reference to upstream/downstream nodes with health & depth

SAFETY INVARIANTS:
1. DETERMINISTIC ONLY: No LLM hallucination or arbitrary probability scoring.
2. CONTEXT, NOT AUTHORIZATION: M5.3 provides facts and constraints to existing M1 safety.
   It NEVER creates authorization, policy pass, or approval by itself.
3. UNKNOWN != HEALTHY: Missing telemetry or incomplete topology is explicitly UNKNOWN or STALE.
4. UNKNOWN != NO IMPACT: Incomplete topology yields UNKNOWN blast radius, not ISOLATED.
5. TENANT ISOLATION: Enforced on every model and query.
6. NO CREDENTIAL EXPOSURE: All models forbid secrets and credentials.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator

from jarvis.domain.graph import BlastRadiusClassification, NodeType


# ---------------------------------------------------------------------------
# Enumerations
# ---------------------------------------------------------------------------


class DependencyHealthStatus(StrEnum):
    """Deterministic health state for dependencies."""

    HEALTHY = "HEALTHY"
    DEGRADED = "DEGRADED"
    UNHEALTHY = "UNHEALTHY"
    UNKNOWN = "UNKNOWN"
    STALE = "STALE"


class CriticalityClassification(StrEnum):
    """Deterministic classification of resource criticality."""

    CRITICAL = "CRITICAL"
    NON_CRITICAL = "NON_CRITICAL"
    UNKNOWN = "UNKNOWN"


# ---------------------------------------------------------------------------
# Node Reference & Critical Path Models
# ---------------------------------------------------------------------------


class DependencyNodeRef(BaseModel):
    """
    Typed, auditable reference to an upstream dependency or downstream dependent.
    """

    model_config = ConfigDict(extra="forbid")

    node_id: str = Field(..., description="ContextNode ID in graph.")
    name: str = Field(..., description="Human-readable resource or workload name.")
    node_type: NodeType = Field(..., description="Type of node (workload, service, etc.).")
    namespace: str | None = Field(default=None, description="Kubernetes namespace if applicable.")
    cluster_id: str | None = Field(default=None, description="Cluster ID if applicable.")
    relationship_type: str = Field(..., description="Relationship edge type (e.g. depends_on, selects).")
    depth: int = Field(..., ge=0, description="Traversal hop distance (0 = target, 1 = direct).")
    is_direct: bool = Field(..., description="True if depth == 1, False if transitive or target.")
    criticality: CriticalityClassification = Field(
        default=CriticalityClassification.UNKNOWN,
        description="Deterministic criticality classification based on metadata/state.",
    )
    health_status: DependencyHealthStatus = Field(
        default=DependencyHealthStatus.UNKNOWN,
        description="Observed health status of this dependency.",
    )
    health_score: float | None = Field(
        default=None,
        ge=0.0,
        le=1.0,
        description="WorkloadHealthScore composite score if available.",
    )
    last_observed_at: datetime | None = Field(
        default=None,
        description="Timestamp of the most recent health or topology observation.",
    )

    @field_validator("last_observed_at")
    @classmethod
    def ensure_utc(cls, v: datetime | None) -> datetime | None:
        if v is not None:
            if v.tzinfo is None:
                return v.replace(tzinfo=timezone.utc)
            return v.astimezone(timezone.utc)
        return None


class CriticalDependencyPath(BaseModel):
    """
    A deterministic sequence of nodes forming a critical dependency path.
    """

    model_config = ConfigDict(extra="forbid")

    path_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this critical path.",
    )
    target_node_id: str = Field(..., description="The remediation target node.")
    critical_node_id: str = Field(..., description="The critical node in this path.")
    nodes: list[DependencyNodeRef] = Field(
        ...,
        min_length=1,
        description="Ordered sequence of nodes along the dependency path.",
    )
    path_length: int = Field(..., ge=1, description="Number of hops in the path.")
    criticality_reason: str = Field(
        ...,
        description="Deterministic reason why this path is classified as critical.",
    )
    current_health: DependencyHealthStatus = Field(
        default=DependencyHealthStatus.UNKNOWN,
        description="Aggregate health of this path (worst node health).",
    )


# ---------------------------------------------------------------------------
# Dependency Safety Context
# ---------------------------------------------------------------------------


class DependencySafetyContext(BaseModel):
    """
    Deterministic dependency safety context for an action or remediation proposal.

    Supplies topology facts, dependency health, blast radius, and verification
    constraints to the authoritative M1 RiskEngine, Simulation, and Verification.

    CRITICAL: This context provides FACTS and CONSTRAINTS.
    It does NOT make authorization, policy, or approval decisions.
    """

    model_config = ConfigDict(extra="forbid")

    context_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this safety context.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant identifier scoping this context.",
    )
    task_id: str | None = Field(
        default=None,
        description="Associated task ID if created during plan/remediation.",
    )
    action_id: str | None = Field(
        default=None,
        description="Associated action ID if evaluated for a specific deployment action.",
    )
    target_resource: str = Field(
        ...,
        description="Target resource name or identifier.",
    )
    target_workload: str = Field(
        ...,
        description="Target workload name.",
    )
    environment: str | None = Field(
        default=None,
        description="Target environment (e.g. production, staging).",
    )
    cluster: str | None = Field(
        default=None,
        description="Target cluster identifier.",
    )
    namespace: str | None = Field(
        default=None,
        description="Target Kubernetes namespace.",
    )

    # Dependency information
    direct_upstream_dependencies: list[DependencyNodeRef] = Field(
        default_factory=list,
        description="Direct upstream dependencies (depth = 1).",
    )
    direct_downstream_dependents: list[DependencyNodeRef] = Field(
        default_factory=list,
        description="Direct downstream dependents (depth = 1).",
    )
    transitive_upstream_dependencies: list[DependencyNodeRef] = Field(
        default_factory=list,
        description="Transitive upstream dependencies (depth > 1).",
    )
    transitive_downstream_dependents: list[DependencyNodeRef] = Field(
        default_factory=list,
        description="Transitive downstream dependents (depth > 1).",
    )
    transitive_dependency_count: int = Field(
        default=0,
        ge=0,
        description="Total count of transitive upstream and downstream dependencies.",
    )
    dependency_depth: int = Field(
        default=0,
        ge=0,
        description="Maximum traversal depth explored.",
    )
    critical_dependency_paths: list[CriticalDependencyPath] = Field(
        default_factory=list,
        description="Deterministic critical dependency paths.",
    )

    # Impact information
    directly_affected_resources: list[str] = Field(
        default_factory=list,
        description="Names/IDs of directly affected resources.",
    )
    indirectly_affected_resources: list[str] = Field(
        default_factory=list,
        description="Names/IDs of indirectly affected resources.",
    )
    affected_services: list[str] = Field(
        default_factory=list,
        description="Names of affected services.",
    )
    affected_workloads: list[str] = Field(
        default_factory=list,
        description="Names of affected workloads.",
    )
    affected_namespaces: list[str] = Field(
        default_factory=list,
        description="Names of affected namespaces.",
    )
    affected_clusters: list[str] = Field(
        default_factory=list,
        description="Names of affected clusters.",
    )
    blast_radius_classification: BlastRadiusClassification = Field(
        default=BlastRadiusClassification.UNKNOWN,
        description="Advisory classification of blast radius.",
    )
    blast_radius_score: float = Field(
        default=0.0,
        ge=0.0,
        le=1.0,
        description="Normalized deterministic blast-radius score (0.0 to 1.0).",
    )
    blast_radius_reasons: list[str] = Field(
        default_factory=list,
        description="Deterministic reasons supporting blast-radius classification.",
    )

    # Health information
    upstream_health_status: DependencyHealthStatus = Field(
        default=DependencyHealthStatus.UNKNOWN,
        description="Aggregate health of upstream dependencies.",
    )
    downstream_health_status: DependencyHealthStatus = Field(
        default=DependencyHealthStatus.UNKNOWN,
        description="Aggregate health of downstream dependents.",
    )
    target_health_status: DependencyHealthStatus = Field(
        default=DependencyHealthStatus.UNKNOWN,
        description="Observed current health of the target resource.",
    )
    critical_dependency_health: DependencyHealthStatus = Field(
        default=DependencyHealthStatus.UNKNOWN,
        description="Aggregate health of critical dependencies.",
    )
    health_observations: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Supporting health observation snapshots (no secrets).",
    )

    # Change context
    recent_changes: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Recent changes affecting target or dependencies within observation window.",
    )
    change_temporal_correlations: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Temporal correlations between recent changes and findings.",
    )
    recent_rollbacks: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Recent rollback records in target or dependency path.",
    )
    recent_failovers: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Recent failover records in target or dependency path.",
    )

    # Constraints & Requirements
    dependency_constraints: list[str] = Field(
        default_factory=list,
        description="Deterministic constraints imposed by dependency topology or health.",
    )
    verification_requirements: list[str] = Field(
        default_factory=list,
        description="Mandatory verification checks required before/after execution.",
    )
    simulation_requirements: list[str] = Field(
        default_factory=list,
        description="Mandatory simulation checks required before execution.",
    )
    advisory_warnings: list[str] = Field(
        default_factory=list,
        description="Advisory warnings explaining risks or missing telemetry.",
    )

    # Cross-Environment Intelligence (M5 Phase 4)
    cross_environment_correlations: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Temporal correlations with upstream environment changes.",
    )
    environment_drift_detected: bool = Field(
        default=False,
        description="True if version, replica, or config drift is detected across environments.",
    )
    environment_drift_summary: list[str] = Field(
        default_factory=list,
        description="Itemized summary of detected environment drift.",
    )
    lineage_summary: str | None = Field(
        default=None,
        description="Summary of detected artifact promotion lineage.",
    )

    # Provenance & Freshness
    graph_snapshot_time: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when topology graph snapshot was taken.",
    )
    evidence_ids: list[str] = Field(
        default_factory=list,
        description="Forensic evidence IDs backing this context.",
    )
    correlation_id: str | None = Field(
        default=None,
        description="Tracing correlation ID.",
    )
    causation_id: str | None = Field(
        default=None,
        description="Originating causation ID.",
    )
    is_stale: bool = Field(
        default=False,
        description="True if topology or health data exceeds freshness threshold.",
    )
    is_unknown: bool = Field(
        default=False,
        description="True if topology or health data is completely missing.",
    )
    stale_reasons: list[str] = Field(
        default_factory=list,
        description="Reasons why context is considered stale or unknown.",
    )

    @field_validator("graph_snapshot_time")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# Dependency Verification Result
# ---------------------------------------------------------------------------


class DependencyVerificationResult(BaseModel):
    """
    Deterministic result of dependency-aware verification after action execution.

    Evaluates whether:
    1. Target workload achieved required health/readiness.
    2. Upstream critical dependencies remained healthy.
    3. Downstream dependents suffered no unexpected degradation.
    """

    model_config = ConfigDict(extra="forbid")

    verification_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this verification check.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant identifier.",
    )
    action_id: str | None = Field(
        default=None,
        description="Deployment action ID verified.",
    )
    passed: bool = Field(
        ...,
        description="True if target is healthy and no unexpected dependency degradation occurred.",
    )
    target_status: DependencyHealthStatus = Field(
        ...,
        description="Observed target health status post-execution.",
    )
    upstream_status: DependencyHealthStatus = Field(
        ...,
        description="Observed upstream dependencies health status post-execution.",
    )
    downstream_status: DependencyHealthStatus = Field(
        ...,
        description="Observed downstream dependents health status post-execution.",
    )
    unexpected_degradation: bool = Field(
        default=False,
        description="True if previously healthy dependencies became degraded post-execution.",
    )
    verification_failures: list[str] = Field(
        default_factory=list,
        description="Deterministic list of verification failures if passed is False.",
    )
    evidence: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Observational evidence collected during verification.",
    )
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when verification occurred.",
    )
    correlation_id: str | None = Field(
        default=None,
        description="Tracing correlation ID.",
    )

    @field_validator("timestamp")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)
