"""
M4 Phase 3 — Health Intelligence Domain Models.

Defines typed, immutable, tenant-scoped domain models for:
- WorkloadHealthScore: Composite deterministic score for a single workload
- HealthFinding: Structured finding from a health scan (anomaly, resource pressure, etc.)
- DriftFinding: Detected divergence between desired-state and observed-state
- ResourcePressure: Node/namespace resource saturation signals
- CapacityHeadroom: Remaining capacity margins for scaling/scheduling decisions
- HealthScanResult: Container for all findings produced by a single scan cycle

CORE INVARIANTS:
1. Health Intelligence is OBSERVATION ONLY. No execution, no mutation.
2. HealthFinding → IncidentCandidate feeds the existing pipeline but does NOT
   bypass Risk, Policy, Approval, or ExecutionController.
3. All scores are deterministic (no randomness, no ML black-box).
4. Tenant isolation is enforced on every entity.
5. Credentials and cluster kubeconfig are strictly excluded from these models.
6. HealthFinding severity uses the same EventSeverity enum as OperationalEvent.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator


# ---------------------------------------------------------------------------
# Enumerations
# ---------------------------------------------------------------------------


class HealthFindingKind(StrEnum):
    """Typed taxonomy of health finding categories."""

    # Workload health
    WORKLOAD_UNAVAILABLE = "workload_unavailable"
    WORKLOAD_DEGRADED = "workload_degraded"
    POD_CRASH_LOOP = "pod_crash_loop"
    POD_OOMKILLED = "pod_oomkilled"
    POD_PENDING_STUCK = "pod_pending_stuck"
    CONTAINER_RESTART_SURGE = "container_restart_surge"

    # Drift detection
    REPLICA_DRIFT = "replica_drift"          # observed replicas != desired replicas
    IMAGE_DRIFT = "image_drift"              # container image != desired image
    CONFIG_DRIFT = "config_drift"            # env vars / labels diverged from desired
    RESOURCE_LIMIT_DRIFT = "resource_limit_drift"  # resource requests/limits changed

    # Resource pressure
    CPU_PRESSURE = "cpu_pressure"            # CPU utilisation approaching limit
    MEMORY_PRESSURE = "memory_pressure"      # Memory approaching limit
    DISK_PRESSURE = "disk_pressure"          # Node disk / PVC pressure
    NODE_NOT_READY = "node_not_ready"        # Node status != Ready

    # Capacity headroom
    LOW_CAPACITY_HEADROOM = "low_capacity_headroom"
    NAMESPACE_QUOTA_PRESSURE = "namespace_quota_pressure"

    # Trend and Anomaly signals
    ANOMALY_DETECTED = "anomaly_detected"
    TREND_DEGRADATION = "trend_degradation"


class HeadroomClassification(StrEnum):
    """Deterministic classification of capacity headroom."""

    HEALTHY_HEADROOM = "HEALTHY_HEADROOM"
    LOW_HEADROOM = "LOW_HEADROOM"
    CRITICAL_HEADROOM = "CRITICAL_HEADROOM"
    UNKNOWN = "UNKNOWN"


class DriftSeverity(StrEnum):
    """Deterministic severity for drift findings."""

    CRITICAL = "critical"    # Service impacted now
    HIGH = "high"            # Service likely impacted soon
    MEDIUM = "medium"        # Deviation detected, monitoring required
    LOW = "low"              # Minor deviation, informational


class HealthScanStatus(StrEnum):
    """Overall status of a completed health scan."""

    CLEAN = "clean"          # No findings produced
    FINDINGS_PRODUCED = "findings_produced"
    SCAN_FAILED = "scan_failed"


# ---------------------------------------------------------------------------
# WorkloadHealthScore
# ---------------------------------------------------------------------------


class WorkloadHealthScore(BaseModel):
    """
    Deterministic composite health score for a single workload (Deployment, StatefulSet, etc.).

    Score is computed from observed state only — no inference or ML.
    score=1.0 means fully healthy; score=0.0 means completely unavailable.
    """

    model_config = ConfigDict(extra="forbid")

    score_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this health score snapshot.",
    )
    scan_id: str = Field(
        default="",
        description="Identifier of the scan cycle that produced this score.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant identifier.",
    )
    cluster_id: str = Field(
        ...,
        min_length=1,
        description="Cluster this score was taken from.",
    )
    namespace: str = Field(
        ...,
        min_length=1,
        description="Kubernetes namespace.",
    )
    workload_name: str = Field(
        ...,
        min_length=1,
        description="Workload (Deployment / StatefulSet / DaemonSet) name.",
    )
    workload_kind: str = Field(
        default="Deployment",
        description="Kubernetes workload kind.",
    )
    score: float = Field(
        ...,
        ge=0.0,
        le=1.0,
        description="Composite health score (0.0 = failed, 1.0 = fully healthy).",
    )
    desired_replicas: int = Field(
        default=0,
        ge=0,
        description="Desired replica count from the workload spec.",
    )
    ready_replicas: int = Field(
        default=0,
        ge=0,
        description="Currently ready replicas from status.",
    )
    available_replicas: int = Field(
        default=0,
        ge=0,
        description="Currently available replicas.",
    )
    crash_loop_pods: int = Field(
        default=0,
        ge=0,
        description="Number of pods in CrashLoopBackOff.",
    )
    oom_killed_pods: int = Field(
        default=0,
        ge=0,
        description="Number of pods OOMKilled in the last observation window.",
    )
    pending_pods: int = Field(
        default=0,
        ge=0,
        description="Number of pods stuck in Pending.",
    )
    total_restarts: int = Field(
        default=0,
        ge=0,
        description="Sum of container restarts across all pods in this workload.",
    )
    contributing_factors: list[str] = Field(
        default_factory=list,
        description="Deterministic human-readable reasons that lowered the score.",
    )
    observed_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp when this score was computed.",
    )
    metadata: dict[str, Any] = Field(
        default_factory=dict,
        description="Sanitized additional context (no credentials).",
    )

    @field_validator("observed_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# HealthFinding
# ---------------------------------------------------------------------------


class HealthFinding(BaseModel):
    """
    A structured finding produced by a health intelligence scan.

    Analogous to OperationalEvent in the observability pipeline, but
    produced internally by the health scanner (not external telemetry).

    HealthFindings are the authoritative output of Phase 3 health intelligence.
    They may be promoted to IncidentCandidates by the control loop worker,
    which then feeds the existing Incident → RCA → Remediation pipeline.

    NEVER use a HealthFinding to directly authorize or execute a remediation.
    """

    model_config = ConfigDict(extra="forbid")

    finding_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this health finding.",
    )
    scan_id: str = Field(
        ...,
        min_length=1,
        description="Identifier of the health scan that produced this finding.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant identifier.",
    )
    cluster_id: str = Field(
        ...,
        min_length=1,
        description="Cluster this finding concerns.",
    )
    namespace: str | None = Field(
        default=None,
        description="Kubernetes namespace, if applicable.",
    )
    workload_name: str | None = Field(
        default=None,
        description="Workload name, if applicable.",
    )
    workload_kind: str | None = Field(
        default=None,
        description="Kubernetes workload kind (Deployment, StatefulSet, etc.).",
    )
    node_name: str | None = Field(
        default=None,
        description="Node name, if this finding concerns a node.",
    )
    kind: HealthFindingKind = Field(
        ...,
        description="Typed finding category.",
    )
    severity: str = Field(
        ...,
        description="Severity: critical | error | warning | info.",
    )
    title: str = Field(
        ...,
        min_length=1,
        description="Concise deterministic title for the finding.",
    )
    description: str = Field(
        ...,
        min_length=1,
        description="Structured explanation of the finding with observed values.",
    )
    observed_value: float | None = Field(
        default=None,
        description="Primary numeric observation (e.g. ready_replicas, CPU%).",
    )
    threshold_value: float | None = Field(
        default=None,
        description="Threshold that the observation exceeded or fell below.",
    )
    evidence: dict[str, Any] = Field(
        default_factory=dict,
        description="Sanitized structured evidence (observed state, timestamps). No credentials.",
    )
    fingerprint: str = Field(
        default="",
        description="Deterministic deduplication key for this finding type + resource.",
    )
    promoted_to_incident_id: str | None = Field(
        default=None,
        description="Set if this finding was promoted to an Incident.",
    )
    incident_candidate: bool = Field(
        default=False,
        description="True if deterministic thresholds promote this finding to an incident candidate.",
    )
    candidate_reason: str | None = Field(
        default=None,
        description="Deterministic explanation of why this finding is an incident candidate.",
    )
    priority_score: float | None = Field(
        default=None,
        ge=0.0,
        le=100.0,
        description="Deterministic priority score (0.0 to 100.0).",
    )
    priority_reasons: list[str] = Field(
        default_factory=list,
        description="Deterministic factors contributing to the priority score.",
    )
    historical_pattern: dict[str, Any] | None = Field(
        default=None,
        description="Advisory historical memory pattern (strictly advisory, non-authoritative).",
    )
    observed_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp of the health observation.",
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp when the finding was persisted.",
    )

    @field_validator("severity")
    @classmethod
    def validate_severity(cls, v: str) -> str:
        allowed = {"critical", "error", "warning", "info", "debug"}
        if v.lower() not in allowed:
            raise ValueError(f"severity must be one of {allowed}, got '{v}'")
        return v.lower()

    @field_validator("observed_at", "created_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# DriftFinding
# ---------------------------------------------------------------------------


class DriftFinding(BaseModel):
    """
    A structured finding describing divergence between desired-state and observed-state.

    Drift detection is deterministic: it compares two authoritative snapshots
    (what Kubernetes says is desired vs. what is currently running).
    No heuristics, no ML.

    Examples:
    - Desired replicas: 3, Observed: 1  → REPLICA_DRIFT
    - Desired image: app:v2, Observed: app:v1 → IMAGE_DRIFT
    - Desired CPU limit: 500m, Observed: 250m → RESOURCE_LIMIT_DRIFT
    """

    model_config = ConfigDict(extra="forbid")

    drift_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this drift finding.",
    )
    scan_id: str = Field(
        ...,
        min_length=1,
        description="Identifier of the health scan that produced this drift finding.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant identifier.",
    )
    cluster_id: str = Field(
        ...,
        min_length=1,
        description="Cluster where drift was detected.",
    )
    namespace: str = Field(
        ...,
        min_length=1,
        description="Kubernetes namespace.",
    )
    workload_name: str = Field(
        ...,
        min_length=1,
        description="Name of the workload with drift.",
    )
    workload_kind: str = Field(
        default="Deployment",
        description="Kubernetes workload kind.",
    )
    drift_kind: HealthFindingKind = Field(
        ...,
        description="Typed drift category (replica_drift, image_drift, etc.).",
    )
    severity: DriftSeverity = Field(
        ...,
        description="Deterministic severity based on drift magnitude.",
    )
    field_path: str = Field(
        ...,
        min_length=1,
        description="Dot-notation path to the diverging field (e.g. spec.replicas).",
    )
    desired_value: str = Field(
        ...,
        description="Expected value (from desired state / spec).",
    )
    observed_value: str = Field(
        ...,
        description="Currently observed value.",
    )
    drift_magnitude: float | None = Field(
        default=None,
        ge=0.0,
        description="Numeric magnitude of drift (e.g. |desired - observed| / desired).",
    )
    explanation: str = Field(
        default="",
        description="Deterministic, human-readable explanation of the drift.",
    )
    fingerprint: str = Field(
        default="",
        description="Deterministic deduplication key for this drift finding.",
    )
    promoted_to_incident_id: str | None = Field(
        default=None,
        description="Set if this drift finding was promoted to an Incident.",
    )
    detected_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp when drift was detected.",
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp when the finding was persisted.",
    )

    @field_validator("detected_at", "created_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# ResourcePressure
# ---------------------------------------------------------------------------


class ResourcePressure(BaseModel):
    """
    Resource saturation observation for a node or namespace.

    Pure observation: contains no remediation advice.
    """

    model_config = ConfigDict(extra="forbid")

    pressure_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this resource pressure observation.",
    )
    scan_id: str = Field(
        ...,
        min_length=1,
        description="Identifier of the health scan that produced this observation.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant identifier.",
    )
    cluster_id: str = Field(
        ...,
        min_length=1,
        description="Cluster this pressure concerns.",
    )
    scope: str = Field(
        ...,
        description="'node' or 'namespace'.",
    )
    scope_name: str = Field(
        ...,
        min_length=1,
        description="Node name or namespace name.",
    )
    cpu_utilisation_pct: float | None = Field(
        default=None,
        ge=0.0,
        le=100.0,
        description="CPU utilisation as a percentage of allocatable capacity.",
    )
    memory_utilisation_pct: float | None = Field(
        default=None,
        ge=0.0,
        le=100.0,
        description="Memory utilisation as a percentage of allocatable capacity.",
    )
    disk_utilisation_pct: float | None = Field(
        default=None,
        ge=0.0,
        le=100.0,
        description="Disk/PVC utilisation as a percentage of capacity.",
    )
    pressure_threshold_pct: float = Field(
        default=80.0,
        ge=0.0,
        le=100.0,
        description="Threshold above which pressure is considered elevated.",
    )
    is_under_pressure: bool = Field(
        default=False,
        description="True if any resource utilisation exceeds pressure_threshold_pct.",
    )
    node_conditions: list[str] = Field(
        default_factory=list,
        description="Node condition types that are not True/Ready (e.g. DiskPressure, MemoryPressure).",
    )
    observed_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp of this observation.",
    )

    @field_validator("scope")
    @classmethod
    def validate_scope(cls, v: str) -> str:
        allowed = {"node", "namespace"}
        if v.lower() not in allowed:
            raise ValueError(f"scope must be one of {allowed}, got '{v}'")
        return v.lower()

    @field_validator("observed_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# CapacityHeadroom
# ---------------------------------------------------------------------------


class CapacityHeadroom(BaseModel):
    """
    Remaining capacity margins for a cluster or namespace.

    Used to inform scheduling and scaling decisions, NOT to trigger automatic scaling.
    Headroom observation → HealthFinding → IncidentCandidate → existing pipeline.
    """

    model_config = ConfigDict(extra="forbid")

    headroom_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this headroom snapshot.",
    )
    scan_id: str = Field(
        ...,
        min_length=1,
        description="Identifier of the health scan that produced this snapshot.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant identifier.",
    )
    cluster_id: str = Field(
        ...,
        min_length=1,
        description="Cluster this headroom measurement is for.",
    )
    namespace: str | None = Field(
        default=None,
        description="Namespace scope (None = cluster-wide).",
    )
    schedulable_cpu_cores: float | None = Field(
        default=None,
        ge=0.0,
        description="Unallocated CPU cores available for new workloads.",
    )
    schedulable_memory_bytes: int | None = Field(
        default=None,
        ge=0,
        description="Unallocated memory bytes available for new workloads.",
    )
    total_cpu_cores: float | None = Field(
        default=None,
        ge=0.0,
        description="Total allocatable CPU cores.",
    )
    total_memory_bytes: int | None = Field(
        default=None,
        ge=0,
        description="Total allocatable memory bytes.",
    )
    cpu_headroom_pct: float | None = Field(
        default=None,
        ge=0.0,
        le=100.0,
        description="Remaining CPU capacity as percentage.",
    )
    memory_headroom_pct: float | None = Field(
        default=None,
        ge=0.0,
        le=100.0,
        description="Remaining memory capacity as percentage.",
    )
    ready_node_count: int = Field(
        default=0,
        ge=0,
        description="Number of Ready nodes in the cluster.",
    )
    total_node_count: int = Field(
        default=0,
        ge=0,
        description="Total registered node count.",
    )
    is_low_headroom: bool = Field(
        default=False,
        description="True if any headroom metric falls below the configured low-headroom threshold.",
    )
    low_headroom_threshold_pct: float = Field(
        default=20.0,
        ge=0.0,
        le=100.0,
        description="Threshold below which headroom is considered 'low'.",
    )
    classification: HeadroomClassification = Field(
        default=HeadroomClassification.UNKNOWN,
        description="Deterministic capacity headroom classification.",
    )
    observed_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp of this headroom snapshot.",
    )

    @field_validator("observed_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# HealthScanResult — container for one full scan cycle
# ---------------------------------------------------------------------------


class HealthScanResult(BaseModel):
    """
    Container for all intelligence produced by a single health scan cycle.

    One scan_id links all findings, scores, pressures, and headroom
    observations from a single scan cycle to their common cause.
    """

    model_config = ConfigDict(extra="forbid")

    scan_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this scan cycle.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Authoritative tenant identifier.",
    )
    cluster_id: str = Field(
        ...,
        min_length=1,
        description="Cluster this scan targeted.",
    )
    status: HealthScanStatus = Field(
        default=HealthScanStatus.CLEAN,
        description="Outcome of this scan cycle.",
    )
    scanned_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp when the scan was executed.",
    )
    duration_seconds: float = Field(
        default=0.0,
        ge=0.0,
        description="Wall-clock seconds taken for the scan.",
    )
    workload_scores: list[WorkloadHealthScore] = Field(
        default_factory=list,
        description="Health score for each scanned workload.",
    )
    health_findings: list[HealthFinding] = Field(
        default_factory=list,
        description="Health findings (anomalies, crashes, etc.) produced by this scan.",
    )
    drift_findings: list[DriftFinding] = Field(
        default_factory=list,
        description="Drift findings (desired-vs-observed divergence) produced by this scan.",
    )
    resource_pressures: list[ResourcePressure] = Field(
        default_factory=list,
        description="Resource pressure observations produced by this scan.",
    )
    capacity_headroom: list[CapacityHeadroom] = Field(
        default_factory=list,
        description="Capacity headroom snapshots produced by this scan.",
    )
    error_message: str | None = Field(
        default=None,
        description="If scan failed, a sanitized error description.",
    )
    metadata: dict[str, Any] = Field(
        default_factory=dict,
        description="Sanitized scan context (no credentials, no kubeconfig).",
    )

    @field_validator("scanned_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)

    @property
    def total_findings(self) -> int:
        return len(self.health_findings) + len(self.drift_findings)

    @property
    def critical_finding_count(self) -> int:
        hf = sum(1 for f in self.health_findings if f.severity in {"critical", "error"})
        df = sum(1 for d in self.drift_findings if d.severity in {DriftSeverity.CRITICAL, DriftSeverity.HIGH})
        return hf + df


# ---------------------------------------------------------------------------
# TrendObservation & AnomalySignal & IncidentCandidate
# ---------------------------------------------------------------------------


class TrendObservation(BaseModel):
    """
    Deterministic trend detection across historical observation windows.

    Identifies directional degradation (e.g. steadily increasing restart rate,
    gradually decreasing headroom, recurring health score decay).
    """

    model_config = ConfigDict(extra="forbid")

    trend_id: str = Field(default_factory=lambda: str(uuid4()))
    tenant_id: str = Field(..., min_length=1)
    cluster_id: str = Field(..., min_length=1)
    namespace: str = Field(..., min_length=1)
    workload_name: str = Field(..., min_length=1)
    metric_name: str = Field(..., min_length=1)
    direction: str = Field(..., description="'increasing', 'decreasing', or 'stable'")
    rate_of_change: float = Field(default=0.0)
    baseline_value: float | None = Field(default=None)
    current_value: float | None = Field(default=None)
    sample_count: int = Field(default=0, ge=0)
    window_seconds: float = Field(default=0.0, ge=0.0)
    explanation: str = Field(default="")
    observed_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("observed_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


class AnomalySignal(BaseModel):
    """
    Deterministic anomaly signal comparing current observation to a baseline.

    IMPORTANT: An anomaly is a SIGNAL, not a root cause.
    """

    model_config = ConfigDict(extra="forbid")

    signal_id: str = Field(default_factory=lambda: str(uuid4()))
    tenant_id: str = Field(..., min_length=1)
    cluster_id: str = Field(..., min_length=1)
    namespace: str = Field(..., min_length=1)
    workload_name: str = Field(..., min_length=1)
    metric_name: str = Field(..., min_length=1)
    baseline: float = Field(...)
    current_observation: float = Field(...)
    deviation: float = Field(..., description="Absolute or relative deviation from baseline.")
    time_window: str = Field(default="15m")
    evidence: dict[str, Any] = Field(default_factory=dict)
    explanation: str = Field(...)
    detected_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("detected_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


class IncidentCandidate(BaseModel):
    """
    Deterministic promotion candidate for an incident.

    IMPORTANT: Incident candidate != confirmed incident.
    Must pass through CorrelationService and existing pipeline.
    """

    model_config = ConfigDict(extra="forbid")

    candidate_id: str = Field(default_factory=lambda: str(uuid4()))
    finding_id: str = Field(..., min_length=1)
    tenant_id: str = Field(..., min_length=1)
    cluster_id: str = Field(..., min_length=1)
    namespace: str = Field(..., min_length=1)
    workload_name: str = Field(..., min_length=1)
    reason: str = Field(..., min_length=1)
    recommended_severity: str = Field(default="error")
    priority_score: float = Field(default=50.0, ge=0.0, le=100.0)
    contributing_factors: list[str] = Field(default_factory=list)
    historical_pattern_reference: dict[str, Any] | None = Field(default=None)
    promoted: bool = Field(default=False)
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("created_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)
