from datetime import datetime
from uuid import uuid4
from sqlalchemy import JSON

from sqlalchemy import Boolean, DateTime, Float, ForeignKey, Index, Integer, String, Text, UniqueConstraint
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    """Base class for all Jarvis database models."""


class TaskModel(Base):
    """Persistent representation of a Jarvis task."""

    __tablename__ = "tasks"

    task_id: Mapped[str] = mapped_column(
        String(36),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    user_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
    )

    state: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
    )

    current_step: Mapped[str | None] = mapped_column(
        String(100),
        nullable=True,
    )

    attempt: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
    )

    error: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )

    execution_context: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )


class TaskStateTransitionModel(Base):
    """Persistent history of task state transitions."""

    __tablename__ = "task_state_transitions"

    transition_id: Mapped[str] = mapped_column(
        String(36),
        primary_key=True,
        default=lambda: str(uuid4()),
    )

    task_id: Mapped[str] = mapped_column(
        String(36),
        ForeignKey("tasks.task_id"),
        nullable=False,
        index=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    from_state: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
    )

    to_state: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
    )

    reason: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

class RollbackStateModel(Base):
    """Persistent pre-execution state used for deterministic rollback."""

    __tablename__ = "rollback_states"

    state_ref: Mapped[str] = mapped_column(
        String(255),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    workload_existed: Mapped[bool] = mapped_column(
        nullable=False,
    )

    deployment: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

class IdempotencyRecordModel(Base):
    """Persistent execution result used to prevent duplicate actions."""

    __tablename__ = "idempotency_records"

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        primary_key=True,
    )

    idempotency_key: Mapped[str] = mapped_column(
        String(255),
        primary_key=True,
    )

    task_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
    )

    action_id: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
    )

    action_type: Mapped[str] = mapped_column(
        String(100),
        nullable=False,
    )

    result: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

class ApprovalModel(Base):
    """Persistent human approval request."""

    __tablename__ = "approvals"

    approval_id: Mapped[str] = mapped_column(
        String(255),
        primary_key=True,
    )

    task_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    action_id: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    requester_id: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
    )

    reason: Mapped[str] = mapped_column(
        Text,
        nullable=False,
    )

    status: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
    )

    expires_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    decided_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    approver_id: Mapped[str | None] = mapped_column(
        String(255),
        nullable=True,
    )

    decision_comment: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )


class OperationalEventModel(Base):
    """Persistent representation of an M2 normalized operational event."""

    __tablename__ = "operational_events"

    event_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        index=True,
    )

    source: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        index=True,
    )

    event_type: Mapped[str] = mapped_column(
        String(30),
        nullable=False,
        index=True,
    )

    severity: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        index=True,
    )

    environment: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default="production",
    )

    cluster_id: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default="minikube",
    )

    namespace: Mapped[str | None] = mapped_column(
        String(100),
        nullable=True,
        index=True,
    )

    workload: Mapped[str | None] = mapped_column(
        String(100),
        nullable=True,
        index=True,
    )

    service: Mapped[str | None] = mapped_column(
        String(100),
        nullable=True,
        index=True,
    )

    pod: Mapped[str | None] = mapped_column(
        String(100),
        nullable=True,
    )

    message: Mapped[str] = mapped_column(
        Text,
        nullable=False,
    )

    labels: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
    )

    attributes: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
    )

    trace_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        index=True,
    )

    span_id: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
    )

    correlation_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        index=True,
    )

    source_event_id: Mapped[str | None] = mapped_column(
        String(255),
        nullable=True,
    )

    fingerprint: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    __table_args__ = (
        UniqueConstraint("tenant_id", "fingerprint", name="uq_tenant_event_fingerprint"),
        Index("ix_operational_events_tenant_time", "tenant_id", "timestamp"),
    )


class IncidentModel(Base):
    """Persistent representation of an operational incident."""

    __tablename__ = "incidents"

    incident_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    status: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        index=True,
    )

    severity: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        index=True,
    )

    title: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
    )

    summary: Mapped[str] = mapped_column(
        Text,
        nullable=False,
    )

    environment: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default="production",
    )

    cluster_id: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default="minikube",
    )

    namespace: Mapped[str | None] = mapped_column(
        String(100),
        nullable=True,
        index=True,
    )

    service: Mapped[str | None] = mapped_column(
        String(100),
        nullable=True,
        index=True,
    )

    workload: Mapped[str | None] = mapped_column(
        String(100),
        nullable=True,
        index=True,
    )

    dedup_key: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    root_cause_status: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default="pending",
    )

    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        index=True,
    )

    last_observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    resolved_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    affected_resources: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    event_ids: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    correlation_ids: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    trace_ids: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    metadata_json: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    __table_args__ = (
        Index("ix_incidents_tenant_status", "tenant_id", "status"),
        Index("ix_incidents_tenant_dedup", "tenant_id", "dedup_key"),
    )


class IncidentEvidenceModel(Base):
    """Normalized evidence record attached to an incident."""

    __tablename__ = "incident_evidence"

    id: Mapped[int] = mapped_column(
        Integer,
        primary_key=True,
        autoincrement=True,
    )

    incident_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("incidents.incident_id"),
        nullable=False,
        index=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    event_id: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    role: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default="supporting",
    )

    evidence_data: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )


class IncidentRelationshipModel(Base):
    """Directed graph relationship between correlated events within an incident."""

    __tablename__ = "incident_relationships"

    relationship_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    incident_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("incidents.incident_id"),
        nullable=False,
        index=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    source_event_id: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )

    target_event_id: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )

    reasons: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    confidence_score: Mapped[float] = mapped_column(
        nullable=False,
    )

    details: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        default="",
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )


class RCAAnalysisModel(Base):
    """Persistent representation of an RCA analysis run."""

    __tablename__ = "rca_analyses"

    analysis_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    incident_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("incidents.incident_id"),
        nullable=False,
        index=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    version: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=1,
    )

    status: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        index=True,
    )

    primary_category: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        index=True,
    )

    confidence: Mapped[float] = mapped_column(
        nullable=False,
    )

    summary: Mapped[str] = mapped_column(
        Text,
        nullable=False,
    )

    hypotheses_json: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    root_cause_proposal_json: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    remediation_proposal_json: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    deterministic_signals: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    evidence_snapshot: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    provider_metadata: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    __table_args__ = (
        Index("ix_rca_analyses_tenant_incident", "tenant_id", "incident_id"),
        Index("ix_rca_analyses_incident_version", "incident_id", "version"),
    )


class RecoveryObservationModel(Base):
    """
    Persistent post-remediation recovery observation state (M2 Phase 5).

    Tracks the observation window, pre/post remediation telemetry evidence,
    deterministic evaluations, attempt counts, and escalation state.
    """

    __tablename__ = "recovery_observations"

    observation_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    incident_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("incidents.incident_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    proposal_id: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )

    task_id: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )

    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        index=True,
    )

    attempt_number: Mapped[int] = mapped_column(
        nullable=False,
        default=1,
    )

    max_attempts: Mapped[int] = mapped_column(
        nullable=False,
        default=3,
    )

    observation_window_seconds: Mapped[int] = mapped_column(
        nullable=False,
        default=300,
    )

    cooldown_seconds: Mapped[int] = mapped_column(
        nullable=False,
        default=60,
    )

    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    deadline: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    cooldown_deadline: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    recurrence_fingerprint: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    expected_recovery_signals: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    baseline_evidence: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    post_remediation_evidence: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    last_evaluated_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    evaluation_summary: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )

    escalation_reason: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )

    metadata_json: Mapped[dict] = mapped_column(
        "metadata",
        JSON,
        nullable=False,
        default=dict,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    __table_args__ = (
        Index("ix_recovery_obs_tenant_incident", "tenant_id", "incident_id"),
        Index("ix_recovery_obs_tenant_fingerprint", "tenant_id", "recurrence_fingerprint"),
    )


class ClusterModel(Base):
    """Persistent representation of a registered Kubernetes cluster."""

    __tablename__ = "clusters"

    cluster_id: Mapped[str] = mapped_column(
        String(36),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    name: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )

    provider: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="minikube",
    )

    environment: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        index=True,
    )

    region: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="local",
    )

    endpoint_ref: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
    )

    credential_ref: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
    )

    namespace_policy: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    enabled: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
        index=True,
    )

    health_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="HEALTHY",
    )

    is_default: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    __table_args__ = (
        UniqueConstraint("tenant_id", "name", name="uq_clusters_tenant_name"),
        Index("ix_clusters_tenant_env", "tenant_id", "environment"),
        Index("ix_clusters_tenant_enabled", "tenant_id", "enabled"),
    )


class ClusterHealthSnapshotModel(Base):
    """Persistent append-only history of cluster health evaluations."""

    __tablename__ = "cluster_health_snapshots"

    snapshot_id: Mapped[str] = mapped_column(
        String(36),
        primary_key=True,
    )

    cluster_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    provider: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
    )

    environment: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        index=True,
    )

    region: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="local",
    )

    timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        index=True,
    )

    health_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="HEALTHY",
    )

    api_latency_ms: Mapped[float] = mapped_column(
        Float,
        nullable=False,
        default=0.0,
    )

    availability: Mapped[float] = mapped_column(
        Float,
        nullable=False,
        default=1.0,
    )

    capacity_summary: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
    )

    active_incident_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
    )

    active_critical_incident_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
    )

    recent_failure_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
    )

    recent_recovery_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
    )

    error_rate: Mapped[float | None] = mapped_column(
        Float,
        nullable=True,
    )

    workload_health_summary: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    reason_codes: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    message: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )

    metadata_json: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
    )

    __table_args__ = (
        Index("ix_cluster_health_tenant_cluster_ts", "tenant_id", "cluster_id", "timestamp"),
        Index("ix_cluster_health_tenant_ts", "tenant_id", "timestamp"),
    )


class ClusterRoutingDecisionModel(Base):
    """Persistent audit history of deterministic cluster routing decisions."""

    __tablename__ = "cluster_routing_decisions"

    decision_id: Mapped[str] = mapped_column(
        String(36),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    requested_environment: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        index=True,
    )

    selected_cluster_id: Mapped[str | None] = mapped_column(
        String(36),
        nullable=True,
        index=True,
    )

    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="SELECTED",
    )

    candidate_cluster_ids: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    candidates: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    decision_reasons: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    decision_timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        index=True,
    )

    policy_constraints: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
    )

    metadata_json: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
    )

    __table_args__ = (
        Index("ix_routing_decisions_tenant_ts", "tenant_id", "decision_timestamp"),
        Index("ix_routing_decisions_tenant_env_ts", "tenant_id", "requested_environment", "decision_timestamp"),
    )


class WorkloadFailoverProposalModel(Base):
    """Persistent representation of a governed cross-cluster failover proposal."""

    __tablename__ = "workload_failover_proposals"

    proposal_id: Mapped[str] = mapped_column(
        String(36),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    source_cluster_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    target_cluster_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    source_environment: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
    )

    target_environment: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
    )

    target_provider: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="minikube",
    )

    namespace: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )

    workload_name: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )

    workload_kind: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="Deployment",
    )

    workload_identity: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
    )

    reason_codes: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    triggering_incident_id: Mapped[str | None] = mapped_column(
        String(36),
        nullable=True,
        index=True,
    )

    routing_decision_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    source_health_snapshot: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    target_health_snapshot: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    reversibility: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
    )

    requires_approval: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
    )

    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="PROPOSED",
        index=True,
    )

    task_id: Mapped[str | None] = mapped_column(
        String(36),
        nullable=True,
        index=True,
    )

    rejection_reason: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )

    metadata_json: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        index=True,
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    __table_args__ = (
        Index("ix_failover_tenant_created", "tenant_id", "created_at"),
        Index("ix_failover_tenant_workload", "tenant_id", "namespace", "workload_name"),
    )


class ControlLoopEventModel(Base):
    """Durable control-loop event record for the M3 Phase 4 OperationalWorkQueue.

    Implements the transactional outbox pattern:
    - Events are written atomically alongside business state changes
    - Workers claim events with SELECT FOR UPDATE SKIP LOCKED
    - Retry count and backoff schedule are tracked here
    - Dead-lettered events remain queryable for operator visibility
    """

    __tablename__ = "control_loop_events"

    event_id: Mapped[str] = mapped_column(
        String(36),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    event_type: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    aggregate_id: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
        index=True,
    )

    correlation_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    causation_id: Mapped[str | None] = mapped_column(
        String(36),
        nullable=True,
    )

    timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        index=True,
    )

    schema_version: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=1,
    )

    payload: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
    )

    status: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        default="PENDING",
        index=True,
    )

    retry_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
    )

    worker_id: Mapped[str | None] = mapped_column(
        String(255),
        nullable=True,
    )

    claimed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    next_retry_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        index=True,
    )

    last_error: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        index=True,
    )

    __table_args__ = (
        UniqueConstraint("tenant_id", "event_id", name="uq_control_loop_tenant_event"),
        Index("ix_cl_events_status_created", "status", "created_at"),
        Index("ix_cl_events_tenant_status", "tenant_id", "status"),
        Index("ix_cl_events_tenant_aggregate", "tenant_id", "aggregate_id"),
        Index("ix_cl_events_tenant_correlation", "tenant_id", "correlation_id"),
    )