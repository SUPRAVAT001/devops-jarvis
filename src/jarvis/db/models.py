from datetime import datetime, timezone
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
    """Persistent execution result and distributed lease lock."""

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

    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="COMPLETED",
        server_default="COMPLETED",
    )

    owner_id: Mapped[str | None] = mapped_column(
        String(255),
        nullable=True,
    )

    fencing_token: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=1,
        server_default="1",
    )

    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    payload_hash: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )

    result: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    updated_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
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
        String(50),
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
    """Durable control-loop event record for the M4 Phase 1 OperationalWorkQueue.

    M4 additions (lease, heartbeat, SLO, priority, dead-letter hardening):
    - lease_expires_at: hard expiry for work ownership (crash recovery)
    - heartbeat_at: last heartbeat from the processing worker
    - processing_attempt: monotonic attempt counter for this lease epoch
    - priority: scheduling priority (CRITICAL/HIGH/MEDIUM/LOW)
    - dead_lettered_at: timestamp when event was dead-lettered
    - completed_at: timestamp when event was successfully completed
    - slo_breach_at: timestamp when processing exceeded SLO threshold
    - enqueued_at: immutable ingestion timestamp (for queue-wait SLO)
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

    # -----------------------------------------------------------------------
    # M4 Phase 1 additions
    # -----------------------------------------------------------------------

    #: Hard expiry for the current work lease (crash recovery boundary)
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        index=True,
    )

    #: Last heartbeat timestamp from the claiming worker
    heartbeat_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    #: Monotonic attempt counter — incremented on each reclaim
    processing_attempt: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
    )

    #: Scheduling priority: CRITICAL=0, HIGH=1, MEDIUM=2, LOW=3
    priority: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=2,
        index=True,
    )

    #: Timestamp when this event was dead-lettered (null if not)
    dead_lettered_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    #: Timestamp when this event was successfully completed
    completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    #: Timestamp when processing first exceeded the SLO threshold
    slo_breach_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    #: Immutable ingestion timestamp (set at enqueue, never updated)
    #: Used for queue-wait SLO measurement
    enqueued_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        index=True,
    )

    __table_args__ = (
        UniqueConstraint("tenant_id", "event_id", name="uq_control_loop_tenant_event"),
        Index("ix_cl_events_status_created", "status", "created_at"),
        Index("ix_cl_events_tenant_status", "tenant_id", "status"),
        Index("ix_cl_events_tenant_aggregate", "tenant_id", "aggregate_id"),
        Index("ix_cl_events_tenant_correlation", "tenant_id", "correlation_id"),
        # M4: Lease expiry index for stale-work recovery
        Index("ix_cl_events_lease_expires", "status", "lease_expires_at"),
        # M4: Priority + creation ordering for scheduling
        Index("ix_cl_events_priority_created", "priority", "created_at"),
        # M4: Dead-letter query index
        Index("ix_cl_events_dead_lettered_at", "tenant_id", "dead_lettered_at"),
    )


# ===========================================================================
# M4 Phase 2 — Production Incident Management & Post-Incident Learning / Memory
# ===========================================================================


class IncidentTimelineEventModel(Base):
    """Persistent structured event in an incident timeline."""

    __tablename__ = "incident_timeline_events"

    timeline_id: Mapped[str] = mapped_column(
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

    event_type: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    source: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        default="control_plane",
    )

    timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        index=True,
    )

    correlation_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        index=True,
    )

    causation_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )

    task_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )

    proposal_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )

    rca_analysis_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )

    payload: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    __table_args__ = (
        Index("ix_timeline_tenant_incident_ts", "tenant_id", "incident_id", "timestamp"),
        Index("ix_timeline_tenant_event_type", "tenant_id", "event_type"),
    )


class RemediationOutcomeModel(Base):
    """Persistent record tracking the full lifecycle and real-world outcome of a remediation proposal."""

    __tablename__ = "remediation_outcomes"

    outcome_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    incident_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("incidents.incident_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )

    proposal_id: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    rca_analysis_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )

    action_type: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
    )

    target_service: Mapped[str] = mapped_column(
        String(100),
        nullable=False,
    )

    target_workload: Mapped[str | None] = mapped_column(
        String(100),
        nullable=True,
    )

    target_environment: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default="production",
    )

    target_namespace: Mapped[str | None] = mapped_column(
        String(100),
        nullable=True,
    )

    target_cluster_id: Mapped[str | None] = mapped_column(
        String(50),
        nullable=True,
    )

    proposed_intent: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    risk_level: Mapped[str | None] = mapped_column(
        String(50),
        nullable=True,
    )

    risk_assessment: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    policy_status: Mapped[str | None] = mapped_column(
        String(50),
        nullable=True,
    )

    policy_evaluation: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    requires_approval: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
    )

    approval_status: Mapped[str | None] = mapped_column(
        String(50),
        nullable=True,
    )

    simulation_passed: Mapped[bool | None] = mapped_column(
        Boolean,
        nullable=True,
    )

    simulation_result: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    task_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        index=True,
    )

    execution_status: Mapped[str | None] = mapped_column(
        String(50),
        nullable=True,
    )

    execution_result: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    verification_status: Mapped[str | None] = mapped_column(
        String(50),
        nullable=True,
    )

    verification_result: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    rollback_occurred: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
    )

    rollback_result: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    final_outcome: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default="PROPOSED",
        index=True,
    )

    recovery_duration_seconds: Mapped[float | None] = mapped_column(
        Float,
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

    __table_args__ = (
        Index("ix_rem_outcomes_tenant_incident", "tenant_id", "incident_id"),
        Index("ix_rem_outcomes_tenant_proposal", "tenant_id", "proposal_id"),
        Index("ix_rem_outcomes_tenant_outcome", "tenant_id", "final_outcome"),
    )


class PostIncidentLearningModel(Base):
    """Persistent organizational memory record synthesized upon incident resolution."""

    __tablename__ = "post_incident_learning_records"

    learning_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    incident_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("incidents.incident_id", ondelete="CASCADE"),
        nullable=False,
        unique=True,
        index=True,
    )

    incident_signature: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    signature_summary: Mapped[str] = mapped_column(
        String(255),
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

    fault_category: Mapped[str | None] = mapped_column(
        String(50),
        nullable=True,
        index=True,
    )

    symptoms: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    evidence_summary: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    root_cause_summary: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )

    contributing_factors: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    successful_remediations: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    unsuccessful_remediations: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    final_remediation_outcome: Mapped[str | None] = mapped_column(
        String(30),
        nullable=True,
    )

    verification_result: Mapped[str | None] = mapped_column(
        String(50),
        nullable=True,
    )

    rollback_required: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
    )

    recovery_duration_seconds: Mapped[float | None] = mapped_column(
        Float,
        nullable=True,
    )

    operator_interventions: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    lessons_learned: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    prevention_recommendations: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    is_recurrence: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
    )

    recurrence_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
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
        Index("ix_pil_tenant_sig", "tenant_id", "incident_signature"),
        Index("ix_pil_tenant_svc_fault", "tenant_id", "service", "fault_category"),
        Index("ix_pil_tenant_workload", "tenant_id", "workload"),
    )


class IncidentOperatorFeedbackModel(Base):
    """Persistent structured feedback submitted by human operators on incidents and diagnoses."""

    __tablename__ = "incident_operator_feedback"

    feedback_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    incident_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("incidents.incident_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )

    user_id: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )

    feedback_type: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        index=True,
    )

    root_cause_accurate: Mapped[bool | None] = mapped_column(
        Boolean,
        nullable=True,
    )

    remediation_effective: Mapped[bool | None] = mapped_column(
        Boolean,
        nullable=True,
    )

    corrected_root_cause: Mapped[str | None] = mapped_column(
        String(255),
        nullable=True,
    )

    corrected_fault_category: Mapped[str | None] = mapped_column(
        String(50),
        nullable=True,
    )

    lesson: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )

    comments: Mapped[str | None] = mapped_column(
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
    )

    __table_args__ = (
        Index("ix_op_fb_tenant_incident", "tenant_id", "incident_id"),
        Index("ix_op_fb_tenant_type", "tenant_id", "feedback_type"),
    )


class IncidentEvidenceSnapshotModel(Base):
    """Persistent evidence snapshot associated with an incident."""

    __tablename__ = "incident_evidence_snapshots"

    snapshot_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    incident_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("incidents.incident_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )

    fingerprint: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    item_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
    )

    evidence_items: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    __table_args__ = (
        Index("ix_ev_snap_tenant_incident", "tenant_id", "incident_id"),
    )


# ---------------------------------------------------------------------------
# M5 Phase 1 — Engineering Context Graph Models
# ---------------------------------------------------------------------------


class ContextNodeModel(Base):
    """Persistent representation of an infrastructure context node."""

    __tablename__ = "context_nodes"

    node_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    node_type: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    external_id: Mapped[str] = mapped_column(
        String(256),
        nullable=False,
        index=True,
    )

    name: Mapped[str] = mapped_column(
        String(256),
        nullable=False,
    )

    namespace: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
        index=True,
    )

    cluster_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        index=True,
    )

    environment: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )

    labels: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
    )

    properties: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
    )

    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    is_active: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
    )

    __table_args__ = (
        Index("ix_ctx_node_tenant_type_ext", "tenant_id", "node_type", "external_id", unique=True),
        Index("ix_ctx_node_tenant_namespace", "tenant_id", "namespace"),
        Index("ix_ctx_node_tenant_cluster", "tenant_id", "cluster_id"),
    )


class ContextEdgeModel(Base):
    """Persistent representation of a directed relationship between two context nodes."""

    __tablename__ = "context_edges"

    edge_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    source_node_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("context_nodes.node_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )

    target_node_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("context_nodes.node_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )

    edge_type: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    confidence: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="FACT",
    )

    rationale: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        default="",
    )

    temporal_offset_seconds: Mapped[float | None] = mapped_column(
        Float,
        nullable=True,
    )

    properties: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
    )

    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    __table_args__ = (
        Index("ix_ctx_edge_tenant_source", "tenant_id", "source_node_id"),
        Index("ix_ctx_edge_tenant_target", "tenant_id", "target_node_id"),
        Index("ix_ctx_edge_tenant_type", "tenant_id", "edge_type"),
        Index("ix_ctx_edge_unique_rel", "tenant_id", "source_node_id", "target_node_id", "edge_type", unique=True),
    )


class ChangeRecordModel(Base):
    """Persistent representation of an observed change event."""

    __tablename__ = "change_records"

    change_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    change_kind: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    source_type: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )

    source_id: Mapped[str] = mapped_column(
        String(256),
        nullable=False,
        index=True,
    )

    target_resource_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        index=True,
    )

    cluster_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )

    namespace: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
    )

    workload_name: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
        index=True,
    )

    environment: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )

    description: Mapped[str] = mapped_column(
        Text,
        nullable=False,
    )

    previous_value: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )

    new_value: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )

    image_digest: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
    )

    changed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        index=True,
    )

    correlation_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        index=True,
    )

    causation_id: Mapped[str | None] = mapped_column(
        String(64),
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
    )

    __table_args__ = (
        Index("ix_change_rec_tenant_workload", "tenant_id", "workload_name"),
        Index("ix_change_rec_tenant_changed_at", "tenant_id", "changed_at"),
        Index("ix_change_rec_tenant_kind", "tenant_id", "change_kind"),
        Index("ix_change_rec_tenant_digest", "tenant_id", "image_digest"),
    )


class PreChangeAssessmentModel(Base):
    """
    M5 Phase 5 — Pre-Change Engineering Intelligence Assessment Persistence Model.

    Stores tenant-isolated pre-change assessments.
    Relational columns provide indexed querying by tenant, workload, task, and action,
    while payload preserves the full serialized PreChangeAssessment document.
    """

    __tablename__ = "pre_change_assessments"

    assessment_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    task_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )

    action_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )

    workload_name: Mapped[str] = mapped_column(
        String(128),
        nullable=False,
        index=True,
    )

    target_environment: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )

    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="COMPLETED",
    )

    overall_concern: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
    )

    provenance_tier: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )

    blast_radius: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
    )

    confidence: Mapped[float | None] = mapped_column(
        Float,
        nullable=True,
    )

    payload: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        index=True,
    )

    completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    __table_args__ = (
        Index("ix_pca_tenant_workload", "tenant_id", "workload_name"),
        Index("ix_pca_tenant_created_at", "tenant_id", "created_at"),
        Index("ix_pca_tenant_task", "tenant_id", "task_id"),
        Index("ix_pca_tenant_action", "tenant_id", "action_id"),
    )


class PostChangeVerificationModel(Base):
    """
    M6 Phase 1 — Post-Change Verification Persistence Model.

    Stores tenant-isolated post-execution verification results at defined
    evaluation horizons (5m, 15m, 60m).
    """

    __tablename__ = "post_change_verifications"

    verification_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    assessment_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("pre_change_assessments.assessment_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )

    action_id: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )

    task_id: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )

    workload_name: Mapped[str] = mapped_column(
        String(128),
        nullable=False,
        index=True,
    )

    target_environment: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )

    horizon: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
    )

    deployment_succeeded: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
    )

    rollback_occurred: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
    )

    observed_blast_radius: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
    )

    is_telemetry_complete: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
    )

    verification_json: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
    )

    evaluated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )

    __table_args__ = (
        Index("ix_pcv_tenant_workload", "tenant_id", "workload_name"),
        Index("ix_pcv_assessment_horizon", "assessment_id", "horizon"),
        Index("ix_pcv_tenant_evaluated_at", "tenant_id", "evaluated_at"),
    )


class PredictionAccuracyRecordModel(Base):
    """
    M6 Phase 1 — Prediction Accuracy / Calibration Persistence Model.

    Stores tenant-isolated quantitative calibration records linking
    PreChangeAssessment predictions to observed deployment reality.
    Enforces a strict 1:1 relationship with pre_change_assessments via unique assessment_id.
    """

    __tablename__ = "prediction_accuracy_records"

    calibration_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    assessment_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("pre_change_assessments.assessment_id", ondelete="CASCADE"),
        nullable=False,
        unique=True,
        index=True,
    )

    workload_name: Mapped[str] = mapped_column(
        String(128),
        nullable=False,
        index=True,
    )

    environment: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )

    overall_accuracy: Mapped[float] = mapped_column(
        Float,
        nullable=False,
    )

    calibration_drift: Mapped[float] = mapped_column(
        Float,
        nullable=False,
    )

    accuracy_tier: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
    )

    accuracy_json: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )

    __table_args__ = (
        Index("ix_par_tenant_workload", "tenant_id", "workload_name"),
        Index("ix_par_accuracy_tier", "tenant_id", "accuracy_tier"),
    )


class CanaryRolloutModel(Base):
    """
    M7 Phase 1 — Governed Progressive Delivery Canary Rollout Persistence Model.

    Stores tenant-isolated aggregate root for progressive delivery canary rollouts.
    """

    __tablename__ = "canary_rollouts"

    rollout_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    workload_name: Mapped[str] = mapped_column(
        String(128),
        nullable=False,
        index=True,
    )

    namespace: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )

    cluster: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        default="minikube",
    )

    environment: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )

    current_stage: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
    )

    current_state: Mapped[str] = mapped_column(
        String(48),
        nullable=False,
        index=True,
    )

    target_image: Mapped[str] = mapped_column(
        String(256),
        nullable=False,
    )

    stable_image: Mapped[str | None] = mapped_column(
        String(256),
        nullable=True,
    )

    target_digest: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
    )

    stable_digest: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
    )

    canary_workload_name: Mapped[str] = mapped_column(
        String(128),
        nullable=False,
    )

    routing_capability: Mapped[str] = mapped_column(
        String(48),
        nullable=False,
    )

    requested_weight: Mapped[float] = mapped_column(
        Float,
        nullable=False,
        default=10.0,
    )

    verified_weight: Mapped[float | None] = mapped_column(
        Float,
        nullable=True,
    )

    routing_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="unverified",
    )

    routing_provider: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        default="",
    )

    is_approximation: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
    )

    task_id: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    assessment_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        index=True,
    )

    dwell_seconds: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=180,
    )

    stage_started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    dwell_completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    latest_decision: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
    )

    is_stale: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
    )

    is_unknown: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
    )

    recovery_status: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
    )

    intervention_required: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
    )

    intervention_reason: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )

    rollout_json: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )

    __table_args__ = (
        Index("ix_canary_rollouts_tenant_workload", "tenant_id", "workload_name"),
        Index("ix_canary_rollouts_tenant_state", "tenant_id", "current_state"),
        Index("ix_canary_rollouts_tenant_created", "tenant_id", "created_at"),
    )


class CanaryStateTransitionModel(Base):
    """
    M7 Phase 1 — Progressive Rollout State Transition History.

    Maintains immutable audit records of all rollout transitions with idempotency tracking.
    """

    __tablename__ = "canary_state_transitions"

    transition_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    rollout_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("canary_rollouts.rollout_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    from_state: Mapped[str] = mapped_column(
        String(48),
        nullable=False,
    )

    to_state: Mapped[str] = mapped_column(
        String(48),
        nullable=False,
    )

    idempotency_key: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
        index=True,
    )

    reason: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )

    evidence_json: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    operator_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )

    transitioned_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )

    __table_args__ = (
        Index("ix_canary_transitions_tenant_rollout", "tenant_id", "rollout_id"),
        Index("ix_canary_transitions_idempotency", "tenant_id", "idempotency_key"),
        Index("ix_canary_transitions_tenant_date", "tenant_id", "transitioned_at"),
    )


class CanaryStageEvaluationModel(Base):
    """
    M7 Phase 1 — Progressive Rollout Stage Telemetry Evaluation Audit Model.

    Stores immutable telemetry evaluation differentials and decision history.
    """

    __tablename__ = "canary_stage_evaluations"

    evaluation_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    rollout_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("canary_rollouts.rollout_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    stage: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
    )

    stage_number: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
    )

    decision: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
    )

    error_rate_delta_pp: Mapped[float | None] = mapped_column(
        Float,
        nullable=True,
    )

    latency_p95_relative_increase: Mapped[float | None] = mapped_column(
        Float,
        nullable=True,
    )

    baseline_error_rate: Mapped[float | None] = mapped_column(
        Float,
        nullable=True,
    )

    canary_error_rate: Mapped[float | None] = mapped_column(
        Float,
        nullable=True,
    )

    baseline_p95_latency: Mapped[float | None] = mapped_column(
        Float,
        nullable=True,
    )

    canary_p95_latency: Mapped[float | None] = mapped_column(
        Float,
        nullable=True,
    )

    canary_crashloops: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
    )

    canary_restarts: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
    )

    sample_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
    )

    min_samples_required: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
    )

    is_fresh: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
    )

    is_comparable: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
    )

    is_sufficient: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
    )

    is_unknown: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
    )

    evaluation_json: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
    )

    evaluated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )

    __table_args__ = (
        Index("ix_canary_evaluations_tenant_rollout", "tenant_id", "rollout_id"),
        Index("ix_canary_evaluations_stage", "rollout_id", "stage_number"),
    )


class HostModel(Base):
    """
    Persistent tenant-isolated inventory record for a governed host.
    Enforces composite primary key (tenant_id, host_id) and unique (tenant_id, hostname).
    """

    __tablename__ = "hosts"

    tenant_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    host_id: Mapped[str] = mapped_column(
        String(128),
        primary_key=True,
    )

    hostname: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
    )

    fqdn: Mapped[str | None] = mapped_column(
        String(255),
        nullable=True,
    )

    ip_addresses: Mapped[list[str]] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    platform: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
    )

    environment: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    environment_provenance: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
    )

    lifecycle_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="ACTIVE",
    )

    availability_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="ONLINE",
    )

    capabilities: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
    )

    enabled: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
    )

    inventory_version: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=1,
    )

    stale_threshold_seconds: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=86400,
    )

    registered_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )

    __table_args__ = (
        UniqueConstraint("tenant_id", "hostname", name="uq_hosts_tenant_hostname"),
        Index("ix_hosts_tenant_env", "tenant_id", "environment"),
        Index("ix_hosts_tenant_enabled", "tenant_id", "enabled"),
        Index("ix_hosts_tenant_hostname", "tenant_id", "hostname"),
    )


class HostStateTransitionModel(Base):
    """Audit log of host state and lifecycle transitions for traceability."""

    __tablename__ = "host_state_transitions"

    transition_id: Mapped[str] = mapped_column(
        String(36),
        primary_key=True,
        default=lambda: str(uuid4()),
    )

    tenant_id: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    host_id: Mapped[str] = mapped_column(
        String(128),
        nullable=False,
        index=True,
    )

    transition_type: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
    )

    from_state: Mapped[str | None] = mapped_column(
        String(50),
        nullable=True,
    )

    to_state: Mapped[str | None] = mapped_column(
        String(50),
        nullable=True,
    )

    actor_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )

    details: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )

    __table_args__ = (
        Index("ix_host_state_transitions_tenant_host", "tenant_id", "host_id"),
    )


class HostDiscoveryRunModel(Base):
    """
    Persistent record of a discrete host discovery run.
    Enforces tenant isolation via tenant_id column and tenant-scoped indexing.
    """

    __tablename__ = "host_discovery_runs"

    run_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    provider_type: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )

    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="COMPLETED",
    )

    total_discovered: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
    )

    discovered_hosts: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    diagnostics: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    is_truncated: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
    )

    pagination_token: Mapped[str | None] = mapped_column(
        String(255),
        nullable=True,
    )

    options: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
    )

    error_message: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )

    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )

    __table_args__ = (
        Index("ix_host_discovery_runs_tenant_created", "tenant_id", "created_at"),
    )


class HostReconciliationPlanModel(Base):
    """
    Persistent record of an advisory reconciliation plan.
    Enforces tenant isolation via tenant_id column and tenant-scoped indexing.
    """

    __tablename__ = "host_reconciliation_plans"

    plan_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    run_id: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="PROPOSED",
    )

    summary: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
    )

    proposed_actions: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    execution_results: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    applied_by: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )

    applied_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )

    __table_args__ = (
        Index("ix_host_reconciliation_plans_tenant_created", "tenant_id", "created_at"),
    )


class HostHealthAssessmentModel(Base):
    """Persistent storage for host health assessments, signals, impact, and recommendations."""

    __tablename__ = "host_health_assessments"

    assessment_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    host_id: Mapped[str] = mapped_column(
        String(128),
        nullable=False,
        index=True,
    )

    hostname: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
    )

    environment: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default="PRODUCTION",
    )

    classification: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        index=True,
    )

    inventory_version: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=1,
    )

    is_simulated: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
    )

    freshness_status: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default="FRESH",
    )

    confidence: Mapped[float] = mapped_column(
        Float,
        nullable=False,
        default=1.0,
    )

    health_signals: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    evidence: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    limitations: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    observation_provenance: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
    )

    dependency_impact: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    historical_incidents: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    recommendations: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    raw_metrics: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
    )

    assessed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        index=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )

    __table_args__ = (
        Index("ix_host_health_assessments_tenant_host_created", "tenant_id", "host_id", "assessed_at"),
        Index("ix_host_health_assessments_tenant_created", "tenant_id", "assessed_at"),
    )


class HostIncidentAnalysisModel(Base):
    """Persistent representation of a host incident correlation and root-cause analysis."""

    __tablename__ = "host_incident_analyses"

    analysis_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    host_id: Mapped[str] = mapped_column(
        String(128),
        nullable=False,
        index=True,
    )

    incident_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        index=True,
    )

    hostname: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
    )

    environment: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default="PRODUCTION",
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
        default=0.0,
    )

    severity: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        default="medium",
    )

    summary: Mapped[str] = mapped_column(
        Text,
        nullable=False,
    )

    confidence_rationale: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        default="",
    )

    timeline: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    hypotheses: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    selected_hypothesis: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    affected_resources: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    dependency_paths: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    dependency_impact: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    observation_refs: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    health_assessment_ids: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    historical_incidents: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    recommended_actions: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    is_simulated: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
    )

    analyzed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        index=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )

    __table_args__ = (
        Index("ix_host_incident_analyses_tenant_host", "tenant_id", "host_id", "analyzed_at"),
        Index("ix_host_incident_analyses_tenant_incident", "tenant_id", "incident_id"),
        Index("ix_host_incident_analyses_tenant_created", "tenant_id", "analyzed_at"),
    )


class IncidentLifecycleRecordModel(Base):
    """Persistent representation of an incident lifecycle record (M10.8)."""

    __tablename__ = "incident_lifecycle_records"

    incident_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    host_id: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
        index=True,
    )

    environment: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default="production",
    )

    state: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
    )

    version: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=1,
    )

    analysis_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )

    plan_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )

    approval_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )

    task_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )

    latest_decision: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    transition_history: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    blocking_conditions: Mapped[list] = mapped_column(
        JSON,
        nullable=False,
        default=list,
    )

    closure_summary: Mapped[dict | None] = mapped_column(
        JSON,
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
        default=lambda: datetime.now(timezone.utc),
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )

    __table_args__ = (
        Index("ix_incident_lifecycles_tenant_state", "tenant_id", "state"),
        Index("ix_incident_lifecycles_tenant_host", "tenant_id", "host_id"),
    )