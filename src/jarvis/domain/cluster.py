"""
Cluster domain model for DevOps Jarvis M3 Phase 1.

Represents typed Kubernetes clusters with tenant isolation, deterministic
governance, and strict credential boundaries.
Raw credentials and kubeconfig files are NEVER stored in this model.
"""

from datetime import datetime, timezone
from enum import StrEnum
import re
from typing import Any
from uuid import UUID, uuid4
from pydantic import BaseModel, Field, field_validator


class ClusterHealthStatus(StrEnum):
    """Health status of a registered Kubernetes cluster."""

    HEALTHY = "HEALTHY"
    DEGRADED = "DEGRADED"
    UNHEALTHY = "UNHEALTHY"
    UNAVAILABLE = "UNAVAILABLE"
    UNKNOWN = "UNKNOWN"


class ClusterEnvironment(StrEnum):
    """Allowed operational environments for a cluster."""

    DEVELOPMENT = "development"
    STAGING = "staging"
    PRODUCTION = "production"
    TEST = "jarvis-test"


class ClusterError(Exception):
    """Base error for cluster domain operations."""


class ClusterNotFoundError(ClusterError):
    """Raised when a requested cluster is not found for a tenant."""


class ClusterUnauthorizedError(ClusterError):
    """Raised when a tenant or action is not authorized on a cluster."""


class ClusterDisabledError(ClusterError):
    """Raised when an operation targets a disabled cluster."""


class ClusterUnhealthyError(ClusterError):
    """Raised when an operation targets an unhealthy cluster."""


class AmbiguousClusterError(ClusterError):
    """Raised when multiple clusters match resolution rules and no default is configured."""


class InvalidClusterConfigurationError(ClusterError):
    """Raised when cluster configuration violates security or operational invariants."""


class Cluster(BaseModel):
    """
    Domain model for a registered Kubernetes cluster.

    Enforces:
    - Tenant isolation (cluster belongs to exactly one tenant).
    - No raw credentials or kubeconfig stored (credential_ref only).
    - Deterministic namespace and environment policies.
    """

    cluster_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier (UUID) for this cluster.",
    )

    tenant_id: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="Tenant that owns this cluster registration.",
    )

    name: str = Field(
        ...,
        min_length=1,
        max_length=64,
        pattern=r"^[a-z0-9][a-z0-9_.-]{0,63}$",
        description="Unique human-readable cluster name within tenant.",
    )

    provider: str = Field(
        default="minikube",
        max_length=32,
        description="Kubernetes provider (e.g. minikube, kind, k8s, eks, gke, aks).",
    )

    environment: str = Field(
        ...,
        description="Environment tier (development, staging, production, jarvis-test).",
    )

    region: str = Field(
        default="local",
        max_length=32,
        description="Geographic region or cloud region.",
    )

    project_id: str | None = Field(
        default=None,
        max_length=64,
        description="Cloud project identifier (e.g. GCP project ID or cloud account ID).",
    )

    subscription_id: str | None = Field(
        default=None,
        max_length=64,
        description="Cloud subscription identifier (e.g. Azure subscription ID).",
    )

    resource_group: str | None = Field(
        default=None,
        max_length=64,
        description="Cloud resource group identifier (e.g. Azure resource group).",
    )

    endpoint_ref: str = Field(
        ...,
        max_length=255,
        description="Validated endpoint reference (e.g. local://minikube, context://development). Raw arbitrary URLs prohibited.",
    )

    telemetry_endpoint_ref: str | None = Field(
        default=None,
        max_length=255,
        description="Validated telemetry endpoint reference or URL for cluster metrics (e.g. http://192.168.49.2:30090, http://localhost:9090, or prometheus://...).",
    )

    credential_ref: str = Field(
        ...,
        max_length=255,
        description="Opaque reference to credentials in vault or local kubeconfig context. Raw secret material prohibited.",
    )

    namespace_policy: list[str] = Field(
        default_factory=list,
        description="Allowed namespaces on this cluster. Empty list means environment name only.",
    )

    enabled: bool = Field(
        default=True,
        description="Whether this cluster is active and eligible for execution.",
    )

    health_status: ClusterHealthStatus = Field(
        default=ClusterHealthStatus.HEALTHY,
        description="Current health evaluation of the cluster.",
    )

    is_default: bool = Field(
        default=False,
        description="Whether this cluster is the tenant default for its environment.",
    )

    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when the cluster was registered.",
    )

    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when the cluster was last updated.",
    )

    @field_validator("endpoint_ref")
    @classmethod
    def validate_endpoint_ref(cls, value: str) -> str:
        """Reject arbitrary raw remote URLs and shell injection patterns."""
        v = value.strip()
        if not v:
            raise ValueError("Endpoint reference cannot be empty.")
        # Check for suspicious shell characters or directory traversals
        if any(char in v for char in (";", "&", "|", "`", "$", "\n", "\r")):
            raise ValueError(f"Endpoint reference '{v}' contains prohibited characters.")
        allowed_schemes = ("local://", "context://", "k8s://", "eks://", "gke://", "aks://", "https://127.0.0.1", "https://localhost")
        is_allowed = any(v.startswith(prefix) for prefix in allowed_schemes)
        if not is_allowed and v.startswith("https://"):
            import re
            # Permit validated AWS EKS endpoints: *.eks.amazonaws.com
            eks_pattern = re.compile(r"^https://[A-Za-z0-9_.-]+\.eks\.amazonaws\.com(:[0-9]+)?(/.*)?$")
            if eks_pattern.match(v):
                is_allowed = True
            # Permit validated Google Cloud GKE endpoints: *.gke.goog and *.container.googleapis.com
            gke_pattern = re.compile(r"^https://([A-Za-z0-9_.-]+\.)?(gke\.goog|container\.googleapis\.com)(:[0-9]+)?(/.*)?$")
            if gke_pattern.match(v):
                is_allowed = True
            # Permit validated Azure AKS endpoints: *.azmk8s.io
            aks_pattern = re.compile(r"^https://[A-Za-z0-9_.-]+\.azmk8s\.io(:[0-9]+)?(/.*)?$")
            if aks_pattern.match(v):
                is_allowed = True
        if not is_allowed:
            raise ValueError(f"Endpoint reference '{v}' must start with an authorized scheme.")
        return v

    @field_validator("telemetry_endpoint_ref")
    @classmethod
    def validate_telemetry_endpoint_ref(cls, value: str | None) -> str | None:
        """Reject shell injection and enforce valid telemetry endpoint schemes."""
        if value is None:
            return None
        v = value.strip()
        if not v:
            return None
        if any(char in v for char in (";", "&", "|", "`", "$", "\n", "\r", " ")):
            raise ValueError(f"Telemetry endpoint reference '{v}' contains prohibited characters.")
        allowed_schemes = ("http://", "https://", "prometheus://", "victoriametrics://")
        if not any(v.startswith(prefix) for prefix in allowed_schemes):
            raise ValueError(
                f"Telemetry endpoint reference '{v}' must start with an authorized scheme ({', '.join(allowed_schemes)})."
            )
        return v

    @field_validator("credential_ref")
    @classmethod
    def validate_credential_ref(cls, value: str) -> str:
        """Reject raw kubeconfig, tokens, private keys, or file paths outside allowed contexts."""
        v = value.strip()
        if not v:
            raise ValueError("Credential reference cannot be empty.")
        # Reject obvious raw secrets
        forbidden_markers = ("apiVersion:", "kind: Config", "-----BEGIN", "bearer ", "token:")
        if any(marker in v for marker in forbidden_markers):
            raise ValueError("Raw credentials or kubeconfig content cannot be stored in credential_ref.")
        # Reject absolute file paths to arbitrary files (must use kubeconfig:context or vault:key)
        if v.startswith("/") or v.startswith("\\") or ".." in v:
            raise ValueError(f"Direct filesystem path '{v}' is prohibited as credential_ref. Use 'kubeconfig:<context>' or 'vault:<ref>'.")
        return v

    def is_namespace_permitted(self, namespace: str) -> bool:
        """Check if a namespace is permitted on this cluster."""
        if not self.namespace_policy:
            # Default to matching the cluster environment name
            return namespace == self.environment
        return namespace in self.namespace_policy


# =========================================================================
# M3 PHASE 3A: CAPACITY FOUNDATION & DETERMINISTIC HEALTH STATES
# =========================================================================


class CapacityStatus(StrEnum):
    """Provider-neutral capacity state."""

    CAPACITY_AVAILABLE = "capacity_available"
    CAPACITY_UNKNOWN = "capacity_unknown"
    CAPACITY_EXHAUSTED = "capacity_exhausted"


class CapacitySummary(BaseModel):
    """
    Provider-neutral capacity abstraction.

    Security & Truthfulness:
    - Never invents capacity numbers when metrics are unavailable.
    - If metrics are unavailable, status must explicitly be capacity_unknown.
    """

    status: CapacityStatus = Field(
        default=CapacityStatus.CAPACITY_UNKNOWN,
        description="Whether capacity is known available, exhausted, or unknown.",
    )
    allocatable_cpu: str | None = Field(
        default=None,
        description="Allocatable CPU cores/units if known (e.g. '8', '32000m').",
    )
    allocatable_memory: str | None = Field(
        default=None,
        description="Allocatable memory if known (e.g. '32Gi').",
    )
    allocatable_pods: int | None = Field(
        default=None,
        description="Allocatable pod capacity if known.",
    )
    capacity_score: float = Field(
        default=1.0,
        ge=0.0,
        le=1.0,
        description="Normalized capacity score between 0.0 and 1.0.",
    )
    notes: str | None = Field(
        default=None,
        description="Diagnostic notes explaining capacity evaluation.",
    )


class ClusterHealthThresholds(BaseModel):
    """
    Configurable operational thresholds for deterministic health evaluation.

    Avoids magic numbers throughout the codebase.
    """

    latency_degraded_threshold_ms: float = Field(
        default=500.0,
        description="Round-trip API latency threshold in milliseconds above which cluster is DEGRADED.",
    )
    latency_unhealthy_threshold_ms: float = Field(
        default=2000.0,
        description="Round-trip API latency threshold in milliseconds above which cluster is UNHEALTHY.",
    )
    critical_incidents_unhealthy_threshold: int = Field(
        default=1,
        description="Number of active critical incidents at or above which cluster is UNHEALTHY.",
    )
    active_incidents_degraded_threshold: int = Field(
        default=2,
        description="Number of active non-critical incidents at or above which cluster is DEGRADED.",
    )
    error_rate_degraded_threshold: float = Field(
        default=0.05,
        description="Recent operational error rate at or above which cluster is DEGRADED.",
    )
    error_rate_unhealthy_threshold: float = Field(
        default=0.20,
        description="Recent operational error rate at or above which cluster is UNHEALTHY.",
    )
    recent_failures_degraded_threshold: int = Field(
        default=1,
        description="Number of recent remediation/deployment failures above which cluster is DEGRADED.",
    )
    recovery_flapping_unhealthy: bool = Field(
        default=True,
        description="Whether active recovery flapping/recurrence marks cluster UNHEALTHY.",
    )


class ClusterHealthSnapshot(BaseModel):
    """
    Safe, typed, append-only snapshot of cluster health and telemetry.

    Security Invariants:
    - Never stores credentials or raw authentication material.
    - Never accepts arbitrary unvalidated user inputs.
    - Strictly scoped by tenant and cluster.
    """

    snapshot_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this health evaluation snapshot.",
    )
    cluster_id: str = Field(
        ...,
        description="Unique identifier of the target Kubernetes cluster.",
    )
    tenant_id: str = Field(
        ...,
        description="Tenant isolation boundary.",
    )
    provider: str = Field(
        ...,
        description="Cluster provider type (e.g. minikube, aws-eks, gcp-gke, azure-aks).",
    )
    environment: str = Field(
        ...,
        description="Operational environment (e.g. development, staging, production).",
    )
    region: str = Field(
        default="local",
        description="Geographic region of the cluster.",
    )
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when health was evaluated.",
    )
    health_status: ClusterHealthStatus = Field(
        default=ClusterHealthStatus.HEALTHY,
        description="Deterministic health evaluation status.",
    )
    api_latency_ms: float = Field(
        default=0.0,
        ge=0.0,
        description="Measured round-trip Kubernetes API response latency in milliseconds.",
    )
    availability: float = Field(
        default=1.0,
        ge=0.0,
        le=1.0,
        description="Measured availability ratio (0.0 to 1.0).",
    )
    capacity_summary: CapacitySummary = Field(
        default_factory=CapacitySummary,
        description="Structured capacity evaluation.",
    )
    active_incident_count: int = Field(
        default=0,
        ge=0,
        description="Count of currently open or active incidents on this cluster.",
    )
    active_critical_incident_count: int = Field(
        default=0,
        ge=0,
        description="Count of currently active CRITICAL incidents on this cluster.",
    )
    recent_failure_count: int = Field(
        default=0,
        ge=0,
        description="Count of recent operational/remediation failures.",
    )
    recent_recovery_count: int = Field(
        default=0,
        ge=0,
        description="Count of successful recovery cycles.",
    )
    error_rate: float | None = Field(
        default=None,
        ge=0.0,
        le=1.0,
        description="Observed error rate ratio if telemetry is available.",
    )
    workload_health_summary: dict[str, Any] = Field(
        default_factory=dict,
        description="Safe summary of pod/workload status (e.g. ready_replicas/total_replicas).",
    )
    reason_codes: list[str] = Field(
        default_factory=list,
        description="Structured reason codes explaining the health evaluation.",
    )
    message: str = Field(
        default="",
        description="Diagnostic summary message.",
    )
    metadata: dict[str, Any] = Field(
        default_factory=dict,
        description="Safe diagnostic metadata (no raw secrets).",
    )


# =========================================================================
# M3 PHASE 3A: DETERMINISTIC ROUTING INTELLIGENCE
# =========================================================================


class RoutingReasonCode(StrEnum):
    """Structured deterministic reason codes explaining routing evaluations."""

    # Eligibility & Inclusions
    ELIGIBLE = "ELIGIBLE"
    HEALTHY = "HEALTHY"
    DEGRADED = "DEGRADED"
    LOW_LATENCY = "LOW_LATENCY"
    HIGH_LATENCY = "HIGH_LATENCY"
    AVAILABLE_CAPACITY = "AVAILABLE_CAPACITY"
    CAPACITY_UNKNOWN = "CAPACITY_UNKNOWN"
    REGION_MATCH = "REGION_MATCH"
    POLICY_ALLOWED = "POLICY_ALLOWED"
    TIE_BREAKER_CLUSTER_ID = "TIE_BREAKER_CLUSTER_ID"
    SELECTED = "SELECTED"

    # Exclusions & Penalties
    TENANT_MISMATCH = "TENANT_MISMATCH"
    ENVIRONMENT_MISMATCH = "ENVIRONMENT_MISMATCH"
    CLUSTER_DISABLED = "CLUSTER_DISABLED"
    UNAVAILABLE = "UNAVAILABLE"
    UNHEALTHY = "UNHEALTHY"
    ACTIVE_CRITICAL_INCIDENT = "ACTIVE_CRITICAL_INCIDENT"
    RECENT_RECOVERY_FAILURE = "RECENT_RECOVERY_FAILURE"
    RECURRENCE_FLAPPING = "RECURRENCE_FLAPPING"
    INSUFFICIENT_CAPACITY = "INSUFFICIENT_CAPACITY"
    REQUIRED_CAPABILITY_MISSING = "REQUIRED_CAPABILITY_MISSING"
    REGION_NOT_ALLOWED = "REGION_NOT_ALLOWED"
    NO_ELIGIBLE_CLUSTER = "NO_ELIGIBLE_CLUSTER"
    AMBIGUOUS_ROUTING = "AMBIGUOUS_ROUTING"


class RoutingCandidate(BaseModel):
    """
    Evaluated routing candidate representing an authorized cluster.

    Includes deterministic scoring breakdown and structured reason codes.
    """

    cluster_id: str
    tenant_id: str
    environment: str
    region: str
    provider: str
    health_status: ClusterHealthStatus
    capacity_score: float = Field(default=1.0, ge=0.0, le=1.0)
    latency_score: float = Field(default=1.0, ge=0.0, le=1.0)
    reliability_score: float = Field(default=1.0, ge=0.0, le=1.0)
    policy_eligible: bool = Field(default=True)
    incident_penalty: float = Field(default=0.0, ge=0.0)
    availability: float = Field(default=1.0, ge=0.0, le=1.0)
    composite_score: float = Field(default=0.0)
    reason_codes: list[str] = Field(default_factory=list)
    eligible: bool = Field(default=True)
    exclusion_reason: str | None = Field(default=None)


class RoutingDecisionStatus(StrEnum):
    """Lifecycle status of a routing decision."""

    SELECTED = "SELECTED"
    NO_ELIGIBLE_CLUSTER = "NO_ELIGIBLE_CLUSTER"
    AMBIGUOUS_ROUTING = "AMBIGUOUS_ROUTING"


class RoutingDecision(BaseModel):
    """
    Durable, explainable, deterministic routing decision.

    Security Invariants:
    - Never mutates cluster or infrastructure state.
    - Produced deterministically; never relies on LLM heuristics.
    - Confines scope strictly to the requesting tenant.
    """

    decision_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this routing decision.",
    )
    tenant_id: str = Field(
        ...,
        description="Tenant boundary.",
    )
    requested_environment: str = Field(
        ...,
        description="Environment requested for routing (e.g. development, staging).",
    )
    selected_cluster_id: str | None = Field(
        default=None,
        description="Selected preferred cluster ID if an eligible cluster was found.",
    )
    status: RoutingDecisionStatus = Field(
        default=RoutingDecisionStatus.SELECTED,
        description="Outcome of the deterministic routing evaluation.",
    )
    candidate_cluster_ids: list[str] = Field(
        default_factory=list,
        description="List of all evaluated candidate cluster IDs.",
    )
    candidates: list[RoutingCandidate] = Field(
        default_factory=list,
        description="Detailed evaluated candidate models.",
    )
    decision_reasons: list[str] = Field(
        default_factory=list,
        description="Deterministic reason codes explaining the outcome.",
    )
    decision_timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when the decision was computed.",
    )
    policy_constraints: dict[str, Any] = Field(
        default_factory=dict,
        description="Constraints applied during filtering (region, capability, etc.).",
    )
    metadata: dict[str, Any] = Field(
        default_factory=dict,
        description="Descriptive metadata only (never used as authorization).",
    )


class RoutingError(ClusterError):
    """Base error for cluster routing operations."""


class NoEligibleClusterError(RoutingError):
    """Raised when no eligible cluster matches routing requirements."""


class AmbiguousRoutingError(RoutingError):
    """Raised when multiple clusters tie under deterministic rules without a resolution."""

