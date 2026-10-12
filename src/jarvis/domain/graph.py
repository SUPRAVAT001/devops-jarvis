"""
M5 Phase 1 — Engineering Context Graph Domain Models.

Defines typed, immutable, tenant-scoped domain models for:
- ContextNode: A typed infrastructure resource node in the engineering graph
- ContextEdge: A typed relationship between two nodes
- ChangeRecord: A deterministic record of an observed change event
- ImpactAnalysis: Advisory blast-radius analysis for a resource or change
- EngineeringContext: Structured context assembled from existing authoritative data

CORE INVARIANTS:
1. Graph construction is DETERMINISTIC — no LLM-generated topology.
2. Tenant isolation is enforced on every entity.
3. FACT vs INFERENCE is explicitly tracked on every relationship.
4. No credentials, kubeconfig, or secrets may appear in any graph field.
5. "caused_by" relationships are FORBIDDEN without deterministic causal evidence.
6. Prefer: associated_with, correlated_with, affected_by over causal claims.
7. Graph is ADVISORY ONLY — it does not bypass Risk, Policy, Approval, or Execution.
8. Unknown/missing topology is explicitly represented, not fabricated.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
import re
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator


# ---------------------------------------------------------------------------
# Enumerations
# ---------------------------------------------------------------------------


class NodeType(StrEnum):
    """Typed taxonomy of engineering context node types."""

    TENANT = "tenant"
    ENVIRONMENT = "environment"
    CLUSTER = "cluster"
    NAMESPACE = "namespace"
    WORKLOAD = "workload"
    POD = "pod"
    SERVICE = "service"
    DEPLOYMENT = "deployment"
    CONFIGURATION = "configuration"
    DEPENDENCY = "dependency"
    INFRASTRUCTURE_RESOURCE = "infrastructure_resource"
    OPERATIONAL_EVENT = "operational_event"
    INCIDENT = "incident"
    HEALTH_FINDING = "health_finding"
    DRIFT_FINDING = "drift_finding"
    REMEDIATION_PROPOSAL = "remediation_proposal"
    TASK = "task"
    CHANGE = "change"


class EdgeType(StrEnum):
    """
    Typed taxonomy of engineering context relationship types.

    IMPORTANT: 'caused_by' is intentionally absent.
    Use associated_with, correlated_with, or affected_by for non-deterministic associations.
    """

    CONTAINS = "contains"
    RUNS_ON = "runs_on"
    SELECTS = "selects"
    ROUTES_TO = "routes_to"
    DEPENDS_ON = "depends_on"
    CONFIGURED_BY = "configured_by"
    CHANGED_BY = "changed_by"
    AFFECTED_BY = "affected_by"
    CORRELATED_WITH = "correlated_with"
    ASSOCIATED_WITH = "associated_with"
    GENERATED_FROM = "generated_from"
    REMEDIATION_FOR = "remediation_for"
    OBSERVED_ON = "observed_on"


class ConfidenceLevel(StrEnum):
    """Confidence level for relationships and inferences."""

    FACT = "FACT"          # Deterministically observed/proven
    HIGH = "HIGH"          # Strong structural or temporal evidence
    MEDIUM = "MEDIUM"      # Moderate evidence, plausible
    LOW = "LOW"            # Weak signal, speculative
    UNKNOWN = "UNKNOWN"    # Insufficient evidence to classify


class ChangeKind(StrEnum):
    """Deterministic taxonomy of observed change types."""

    WORKLOAD_DEPLOYED = "workload_deployed"
    WORKLOAD_UPDATED = "workload_updated"
    IMAGE_CHANGED = "image_changed"
    REPLICA_CHANGED = "replica_changed"
    CONFIGURATION_CHANGED = "configuration_changed"
    RESOURCE_LIMIT_CHANGED = "resource_limit_changed"
    LABEL_ANNOTATION_CHANGED = "label_annotation_changed"
    TASK_EXECUTED = "task_executed"
    REMEDIATION_EXECUTED = "remediation_executed"
    FAILOVER_EXECUTED = "failover_executed"
    ROLLBACK_EXECUTED = "rollback_executed"
    SCALING_EVENT = "scaling_event"
    OTHER = "other"


class BlastRadiusClassification(StrEnum):
    """Advisory classification of potential blast radius."""

    ISOLATED = "ISOLATED"      # Affects only the directly targeted resource
    NAMESPACE = "NAMESPACE"    # Could affect multiple resources in the namespace
    CLUSTER = "CLUSTER"        # Could affect multiple namespaces or the whole cluster
    MULTI_CLUSTER = "MULTI_CLUSTER"  # Could propagate across clusters
    UNKNOWN = "UNKNOWN"        # Insufficient topology data to classify


# ---------------------------------------------------------------------------
# ContextNode
# ---------------------------------------------------------------------------


class ContextNode(BaseModel):
    """
    A typed infrastructure resource node in the engineering context graph.

    Represents any entity in the system that can have relationships.
    Primarily contains FACT-level deterministic information observed from
    existing authoritative data sources.
    """

    model_config = ConfigDict(extra="forbid")

    node_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this graph node.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant identifier scoping this node.",
    )
    node_type: NodeType = Field(
        ...,
        description="Typed classification of this node.",
    )
    external_id: str = Field(
        ...,
        min_length=1,
        description=(
            "The authoritative identifier from the originating system "
            "(e.g., incident_id, task_id, scan_id, workload name)."
        ),
    )
    name: str = Field(
        ...,
        min_length=1,
        description="Human-readable name for display and indexing.",
    )
    namespace: str | None = Field(
        default=None,
        description="Kubernetes namespace this node belongs to, if applicable.",
    )
    cluster_id: str | None = Field(
        default=None,
        description="Cluster identifier this node belongs to, if applicable.",
    )
    environment: str | None = Field(
        default=None,
        description="Deployment environment (production, staging, etc.).",
    )
    labels: dict[str, str] = Field(
        default_factory=dict,
        description="Structured labels from the originating system (no secrets).",
    )
    properties: dict[str, Any] = Field(
        default_factory=dict,
        description=(
            "Additional sanitized properties from the source system. "
            "MUST NOT contain credentials, kubeconfig, tokens, or secrets."
        ),
    )
    observed_at: datetime = Field(
        ...,
        description="Timestamp when this node was last observed/verified from the source.",
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when this node was created in the graph.",
    )
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when this node was last updated.",
    )
    is_active: bool = Field(
        default=True,
        description="Whether this node is currently considered active.",
    )

    @field_validator("observed_at", "created_at", "updated_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# ContextEdge
# ---------------------------------------------------------------------------


class ContextEdge(BaseModel):
    """
    A typed, directed relationship between two ContextNodes.

    CRITICAL INVARIANT:
    - 'caused_by' is not a valid EdgeType. Use 'correlated_with' or 'associated_with'.
    - Confidence level must be explicitly stated.
    - FACT edges require deterministic structural evidence.
    - INFERENCE edges must state their reasoning.
    """

    model_config = ConfigDict(extra="forbid")

    edge_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this graph edge.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant identifier scoping this edge.",
    )
    source_node_id: str = Field(
        ...,
        description="ID of the source ContextNode.",
    )
    target_node_id: str = Field(
        ...,
        description="ID of the target ContextNode.",
    )
    edge_type: EdgeType = Field(
        ...,
        description="Typed relationship category.",
    )
    confidence: ConfidenceLevel = Field(
        default=ConfidenceLevel.FACT,
        description="Confidence in this relationship. FACT = deterministically proven.",
    )
    rationale: str = Field(
        default="",
        description=(
            "Human-readable explanation of why this relationship exists. "
            "Required for INFERENCE-level relationships."
        ),
    )
    temporal_offset_seconds: float | None = Field(
        default=None,
        description=(
            "If this edge represents a temporal correlation, the time difference "
            "in seconds between source and target events. Positive = source came first."
        ),
    )
    properties: dict[str, Any] = Field(
        default_factory=dict,
        description="Additional sanitized metadata about this relationship.",
    )
    observed_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when this relationship was established.",
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when this edge was created in the graph.",
    )

    @field_validator("observed_at", "created_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# Image Digest Provenance
# ---------------------------------------------------------------------------

IMAGE_DIGEST_REGEX = re.compile(r"^sha256:[a-fA-F0-9]{64}$")


def validate_image_digest(digest: str | None) -> str | None:
    """
    Validate and normalize an immutable OCI/container image digest.

    Format must strictly match: sha256:<64 hexadecimal characters>.
    Rejects malformed values, non-hex characters, URLs, and potential secrets.
    Returns normalized digest with lowercase hex characters, or None if input is None.
    """
    if digest is None:
        return None
    if not isinstance(digest, str):
        raise ValueError("Image digest must be a string or None.")
    trimmed = digest.strip()
    if not IMAGE_DIGEST_REGEX.match(trimmed):
        raise ValueError(
            f"Invalid image digest format: '{digest}'. Expected immutable OCI digest 'sha256:<64 hex characters>'."
        )
    return f"sha256:{trimmed[7:].lower()}"


# ---------------------------------------------------------------------------
# ChangeRecord
# ---------------------------------------------------------------------------


class ChangeRecord(BaseModel):
    """
    A deterministic record of an observed change to an engineering resource.

    Changes are recorded from authoritative data sources (Tasks, Incidents,
    HealthFindings, Drift, etc.) and NEVER fabricated.

    The correlation with health/incident events is TEMPORAL and STRUCTURAL,
    never asserted as causal without deterministic evidence.
    """

    model_config = ConfigDict(extra="forbid")

    change_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this change record.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant identifier scoping this change.",
    )
    change_kind: ChangeKind = Field(
        ...,
        description="Typed classification of the change that occurred.",
    )
    source_type: NodeType = Field(
        ...,
        description="The node type of the authoritative source for this change.",
    )
    source_id: str = Field(
        ...,
        min_length=1,
        description="The external ID of the authoritative source (task_id, incident_id, etc.).",
    )
    target_resource_id: str | None = Field(
        default=None,
        description="The node ID of the resource that was changed, if known.",
    )
    cluster_id: str | None = Field(
        default=None,
        description="Cluster where the change occurred.",
    )
    namespace: str | None = Field(
        default=None,
        description="Kubernetes namespace where the change occurred.",
    )
    workload_name: str | None = Field(
        default=None,
        description="Name of the workload affected by this change.",
    )
    environment: str | None = Field(
        default=None,
        description="Deployment environment where the change occurred.",
    )
    description: str = Field(
        ...,
        min_length=1,
        description="Human-readable description of what changed.",
    )
    previous_value: str | None = Field(
        default=None,
        description="The value before the change, if deterministically known.",
    )
    new_value: str | None = Field(
        default=None,
        description="The value after the change, if deterministically known.",
    )
    image_digest: str | None = Field(
        default=None,
        description="Immutable cryptographic OCI/container image digest (e.g. sha256:<64 hex characters>).",
    )
    changed_at: datetime = Field(
        ...,
        description="Authoritative timestamp when the change occurred.",
    )
    correlation_id: str | None = Field(
        default=None,
        description="Task/incident correlation ID linking this change to a pipeline.",
    )
    causation_id: str | None = Field(
        default=None,
        description="Causation ID from the originating pipeline, if present.",
    )
    metadata: dict[str, Any] = Field(
        default_factory=dict,
        description="Additional sanitized structured context.",
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when this change record was created in the graph.",
    )

    @field_validator("changed_at", "created_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)

    @field_validator("image_digest")
    @classmethod
    def validate_digest(cls, v: str | None) -> str | None:
        return validate_image_digest(v)


# ---------------------------------------------------------------------------
# TemporalCorrelation
# ---------------------------------------------------------------------------


class TemporalCorrelation(BaseModel):
    """
    A deterministic temporal correlation between a change and an observation.

    This is NOT a causal claim. It records that Change X occurred N seconds
    before/after Observation Y on Resource Z.
    """

    model_config = ConfigDict(extra="forbid")

    correlation_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this temporal correlation.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant identifier.",
    )
    change_id: str = Field(
        ...,
        description="The change record involved in this correlation.",
    )
    observation_id: str = Field(
        ...,
        description="The observation (finding/incident/event) ID correlated with the change.",
    )
    observation_type: NodeType = Field(
        ...,
        description="Type of the observed entity (e.g., health_finding, incident).",
    )
    time_delta_seconds: float = Field(
        ...,
        description=(
            "Seconds between the change and the observation. "
            "Positive = change happened before observation. "
            "Negative = observation happened before change."
        ),
    )
    shared_resources: list[str] = Field(
        default_factory=list,
        description=(
            "Resources (workload names, namespaces) shared between the change "
            "and the observation, establishing structural correlation."
        ),
    )
    description: str = Field(
        default="",
        description=(
            "Human-readable summary of the correlation. "
            "Must NOT claim causality unless deterministically established."
        ),
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when this correlation was computed.",
    )

    @field_validator("created_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# ImpactAnalysis
# ---------------------------------------------------------------------------


class ImpactAnalysis(BaseModel):
    """
    Advisory blast-radius analysis for a resource or change.

    CRITICAL INVARIANT:
    - This is ADVISORY ONLY.
    - It does NOT authorize, approve, or risk-classify any action.
    - The existing RiskEngine remains authoritative.
    - Results should be consumed as CONTEXT, not as risk decisions.
    """

    model_config = ConfigDict(extra="forbid")

    analysis_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this impact analysis.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant identifier.",
    )
    subject_node_id: str = Field(
        ...,
        description="The node ID being analyzed for impact.",
    )
    subject_type: NodeType = Field(
        ...,
        description="Type of the subject node.",
    )
    blast_radius_classification: BlastRadiusClassification = Field(
        ...,
        description="Advisory classification of the potential blast radius.",
    )
    directly_affected_node_ids: list[str] = Field(
        default_factory=list,
        description="Node IDs of resources directly affected (depth=1).",
    )
    transitively_affected_node_ids: list[str] = Field(
        default_factory=list,
        description="Node IDs of resources transitively affected (depth>1).",
    )
    affected_namespaces: list[str] = Field(
        default_factory=list,
        description="Namespaces potentially affected.",
    )
    affected_clusters: list[str] = Field(
        default_factory=list,
        description="Clusters potentially affected.",
    )
    total_potentially_affected: int = Field(
        default=0,
        ge=0,
        description="Total count of potentially affected resources (advisory).",
    )
    max_dependency_depth: int = Field(
        default=0,
        ge=0,
        description="Maximum traversal depth of the dependency graph explored.",
    )
    topology_complete: bool = Field(
        default=False,
        description=(
            "True if the topology information was complete enough to produce "
            "a reliable analysis. False if data was missing."
        ),
    )
    unknown_dependencies: list[str] = Field(
        default_factory=list,
        description=(
            "Resource identifiers that appear to have dependencies but for which "
            "full topology data was unavailable."
        ),
    )
    analysis_notes: str = Field(
        default="",
        description=(
            "Advisory notes about the analysis, including limitations. "
            "Must NOT assert risk classification."
        ),
    )
    analyzed_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when this analysis was computed.",
    )

    @field_validator("analyzed_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# EngineeringContext
# ---------------------------------------------------------------------------


class EngineeringContext(BaseModel):
    """
    Structured engineering context assembled for a specific resource/event.

    Composes existing authoritative data from M2/M3/M4 systems.
    Does NOT duplicate large event payloads — uses references and summaries.

    This is the primary artifact of M5 Phase 1. It provides structured
    context that can be consumed by operators, future AI reasoning phases,
    and RCA systems WITHOUT bypassing any safety controls.

    ADVISORY ONLY — does not authorize or execute anything.
    """

    model_config = ConfigDict(extra="forbid")

    context_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this engineering context snapshot.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant identifier.",
    )
    subject_node_id: str | None = Field(
        default=None,
        description="The primary node this context is assembled for.",
    )
    subject_type: NodeType | None = Field(
        default=None,
        description="Type of the primary subject node.",
    )
    subject_external_id: str | None = Field(
        default=None,
        description="External ID of the subject (e.g., incident_id, task_id).",
    )

    # Resource identity
    resource_name: str | None = Field(default=None)
    namespace: str | None = Field(default=None)
    cluster_id: str | None = Field(default=None)
    environment: str | None = Field(default=None)
    workload_name: str | None = Field(default=None)

    # Related nodes (references, not full payloads)
    related_service_ids: list[str] = Field(
        default_factory=list,
        description="External IDs of related services.",
    )
    dependency_node_ids: list[str] = Field(
        default_factory=list,
        description="Node IDs of dependencies of the subject.",
    )

    # Operational context (summaries and reference IDs, not full events)
    recent_change_ids: list[str] = Field(
        default_factory=list,
        description="Change record IDs for recent changes affecting this resource.",
    )
    recent_operational_event_ids: list[str] = Field(
        default_factory=list,
        description="Operational event IDs recently associated with this resource.",
    )
    current_health_finding_ids: list[str] = Field(
        default_factory=list,
        description="Health finding IDs currently active for this resource.",
    )
    current_drift_finding_ids: list[str] = Field(
        default_factory=list,
        description="Drift finding IDs currently active for this resource.",
    )
    related_incident_ids: list[str] = Field(
        default_factory=list,
        description="Incident IDs related to this resource.",
    )
    remediation_proposal_ids: list[str] = Field(
        default_factory=list,
        description="Remediation proposal IDs associated with this resource.",
    )
    task_ids: list[str] = Field(
        default_factory=list,
        description="Task IDs associated with this resource.",
    )
    learning_record_ids: list[str] = Field(
        default_factory=list,
        description="Post-incident learning record IDs (advisory historical context).",
    )
    evidence_reference_ids: list[str] = Field(
        default_factory=list,
        description="Evidence snapshot IDs for forensic reference.",
    )

    # Advisory impact
    impact_analysis: ImpactAnalysis | None = Field(
        default=None,
        description="Advisory blast-radius analysis for this resource.",
    )

    # Temporal correlations
    temporal_correlations: list[TemporalCorrelation] = Field(
        default_factory=list,
        description="Temporal correlations between changes and observations.",
    )

    # Metadata
    correlation_id: str | None = Field(
        default=None,
        description="Correlation ID for tracing this context assembly.",
    )
    causation_id: str | None = Field(
        default=None,
        description="Causation ID linking this context to an upstream event.",
    )
    topology_snapshot_version: str = Field(
        default="unknown",
        description="Version/timestamp of the topology data used to assemble this context.",
    )
    topology_completeness: str = Field(
        default="partial",
        description="Indicator of topology data completeness: complete, partial, or unknown.",
    )
    assembled_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when this context was assembled.",
    )
    context_notes: list[str] = Field(
        default_factory=list,
        description=(
            "Advisory notes about limitations, missing data, or important context. "
            "Unknown/missing data is explicitly represented here."
        ),
    )

    @field_validator("assembled_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)
