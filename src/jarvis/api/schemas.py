from pydantic import BaseModel, Field


class TaskContext(BaseModel):
    namespace: str
    environment: str
    cluster_id: str | None = None
    cluster_name: str | None = None


class CreateTaskRequest(BaseModel):
    prompt: str = Field(min_length=1)
    context: TaskContext


class CreateTaskResponse(BaseModel):
    task_id: str
    status: str
    correlation_id: str
    cluster_id: str | None = None
    cluster_name: str | None = None


class TaskResponse(BaseModel):
    task_id: str
    status: str
    current_step: str | None = None
    error: str | None = None
    cluster_id: str | None = None
    cluster_name: str | None = None
    namespace: str | None = None
    environment: str | None = None
    workload: str | None = None


class AuditEventResponse(BaseModel):
    event_type: str
    actor: str
    timestamp: str
    payload: dict[str, str | None]


class ApprovalActionRequest(BaseModel):
    """Body for approve / reject approval actions."""

    approver_id: str = Field(
        ...,
        min_length=1,
        description="Authenticated user making the decision.",
    )
    comment: str = Field(
        default="",
        description="Optional explanation or justification.",
    )


class ApprovalResponse(BaseModel):
    """Serialized approval request returned to callers."""

    approval_id: str
    task_id: str
    action_id: str
    tenant_id: str
    requester_id: str
    reason: str
    status: str
    expires_at: str
    cluster_id: str | None = None
    cluster_name: str | None = None


class TokenRequest(BaseModel):
    user_id: str = Field(default="operator-1", min_length=1)
    tenant_id: str = Field(default="default-tenant", min_length=1)


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "Bearer"
    user_id: str
    tenant_id: str


class SystemStatusResponse(BaseModel):
    kubernetes: dict[str, str | bool]
    postgres: dict[str, str | bool]
    policy_engine: dict[str, str | bool]
    llm: dict[str, str | bool]


class WorkloadItem(BaseModel):
    name: str
    namespace: str
    replicas: int
    ready_replicas: int
    image: str
    status: str
    cluster_id: str | None = None
    cluster_name: str | None = None


class IngestRawEventRequest(BaseModel):
    source: str = Field(
        ...,
        min_length=1,
        description="Originating telemetry source (e.g. kubernetes, alertmanager, log, metric).",
    )
    payload: dict = Field(
        ...,
        description="Raw source-specific telemetry dictionary.",
    )
    environment: str = Field(
        default="production",
        description="Target deployment environment.",
    )
    cluster_id: str = Field(
        default="minikube",
        description="Cluster identifier.",
    )


class IngestEventResponse(BaseModel):
    event_id: str
    fingerprint: str
    created: bool
    event_type: str
    severity: str
    source: str
    timestamp: str


class OperationalEventResponse(BaseModel):
    event_id: str
    tenant_id: str
    timestamp: str
    source: str
    event_type: str
    severity: str
    environment: str
    cluster_id: str
    namespace: str | None = None
    workload: str | None = None
    service: str | None = None
    pod: str | None = None
    message: str
    labels: dict = Field(default_factory=dict)
    attributes: dict = Field(default_factory=dict)
    trace_id: str | None = None
    span_id: str | None = None
    correlation_id: str | None = None
    source_event_id: str | None = None
    fingerprint: str


class EventQueryResponse(BaseModel):
    items: list[OperationalEventResponse]
    total: int
    limit: int
    offset: int


class IncidentEvidenceResponse(BaseModel):
    event_id: str
    event_type: str
    severity: str
    source: str
    timestamp: str
    message: str
    service: str | None = None
    workload: str | None = None
    pod: str | None = None
    namespace: str | None = None
    trace_id: str | None = None
    correlation_id: str | None = None
    role: str


class EvidenceRelationshipResponse(BaseModel):
    relationship_id: str
    source_event_id: str
    target_event_id: str
    reasons: list[str]
    confidence_score: float
    details: str
    created_at: str


class IncidentResponse(BaseModel):
    incident_id: str
    tenant_id: str
    status: str
    severity: str
    title: str
    summary: str
    started_at: str
    last_observed_at: str
    resolved_at: str | None = None
    environment: str
    cluster_id: str
    namespace: str | None = None
    service: str | None = None
    workload: str | None = None
    affected_resources: list[str]
    event_ids: list[str]
    correlation_ids: list[str]
    trace_ids: list[str]
    evidence: list[IncidentEvidenceResponse] = Field(default_factory=list)
    relationships: list[EvidenceRelationshipResponse] = Field(default_factory=list)
    dedup_key: str
    root_cause_status: str
    metadata: dict = Field(default_factory=dict)


class IncidentListResponse(BaseModel):
    items: list[IncidentResponse]
    total: int
    limit: int
    offset: int


class CorrelationTriggerResponse(BaseModel):
    synthesized_count: int
    incidents: list[IncidentResponse]


class EvidenceReferenceResponse(BaseModel):
    event_id: str
    event_type: str
    source: str
    timestamp: str
    summary: str
    relevance_score: float


class DiagnosticHypothesisResponse(BaseModel):
    hypothesis_id: str
    incident_id: str
    category: str
    title: str
    explanation: str
    confidence: float
    supporting_evidence: list[EvidenceReferenceResponse] = Field(default_factory=list)
    contradicting_evidence: list[EvidenceReferenceResponse] = Field(default_factory=list)
    affected_resources: list[str] = Field(default_factory=list)
    reasoning_summary: str = ""


class RootCauseProposalResponse(BaseModel):
    proposal_id: str
    incident_id: str
    selected_hypothesis: DiagnosticHypothesisResponse
    status: str
    confidence: float
    explanation: str
    unresolved_uncertainty: str | None = None
    supporting_evidence: list[EvidenceReferenceResponse] = Field(default_factory=list)


class RemediationProposalResponse(BaseModel):
    remediation_id: str
    incident_id: str
    tenant_id: str = ""
    hypothesis_id: str
    action_type: str
    target_service: str
    target_environment: str
    target_workload: str | None = None
    target_namespace: str | None = None
    description: str
    rationale: str
    reversibility: str
    affected_scope: list[str] = Field(default_factory=list)
    uncertainty: str | None = None
    requires_human_review: bool = True
    status: str = "proposed"
    task_id: str | None = None
    generated_at: str | None = None
    proposed_intent: dict | None = None


class RCAAnalysisResponse(BaseModel):
    analysis_id: str
    incident_id: str
    tenant_id: str
    version: int
    status: str
    primary_category: str
    confidence: float
    summary: str
    hypotheses: list[DiagnosticHypothesisResponse] = Field(default_factory=list)
    root_cause_proposal: RootCauseProposalResponse | None = None
    remediation_proposal: RemediationProposalResponse | None = None
    deterministic_signals: list[dict] = Field(default_factory=list)
    created_at: str


class RCAListResponse(BaseModel):
    items: list[RCAAnalysisResponse]
    total: int


class RemediationEvaluationResponse(BaseModel):
    proposal_id: str
    incident_id: str
    tenant_id: str
    status: str
    eligible: bool
    task_id: str | None = None
    risk_level: str | None = None
    requires_approval: bool = False
    approval_id: str | None = None
    rejection_reason: str | None = None
    actions: list[dict] = Field(default_factory=list)
    message: str = ""


class RemediationListResponse(BaseModel):
    items: list[RemediationProposalResponse]
    total: int


class RecoveryObservationResponse(BaseModel):
    observation_id: str
    incident_id: str
    tenant_id: str
    proposal_id: str
    task_id: str
    status: str
    attempt_number: int
    max_attempts: int
    observation_window_seconds: int
    cooldown_seconds: int
    started_at: str
    deadline: str
    cooldown_deadline: str | None = None
    recurrence_fingerprint: str
    expected_recovery_signals: list[str] = Field(default_factory=list)
    post_remediation_evidence: list[dict] = Field(default_factory=list)
    last_evaluated_at: str | None = None
    evaluation_summary: str | None = None
    recovered_at: str | None = None
    escalated_at: str | None = None
    escalation_reason: str | None = None
    metadata: dict = Field(default_factory=dict)


class RecoveryEvaluationResultResponse(BaseModel):
    status: str
    sustained: bool
    remaining_observation_seconds: float
    signals_verified: list[str] = Field(default_factory=list)
    signals_failing: list[str] = Field(default_factory=list)
    recurrence_detected: bool = False
    failure_reasons: list[str] = Field(default_factory=list)
    message: str = ""
    attempt_number: int = 1
    max_attempts: int = 3
    escalated: bool = False
    observation: RecoveryObservationResponse | None = None


class EscalationStatusResponse(BaseModel):
    incident_id: str
    tenant_id: str
    is_escalated: bool
    incident_status: str
    escalation_reason: str | None = None
    attempts_completed: int = 0
    max_attempts: int = 3
    workload: str | None = None
    environment: str | None = None
    namespace: str | None = None
    severity: str | None = None
    summary: str | None = None


class ClusterResponse(BaseModel):
    """
    Public representation of a cluster in API responses.

    Strictly never exposes:
    - raw credential material
    - kubeconfig file paths or tokens
    - private certificates
    """

    cluster_id: str
    tenant_id: str
    name: str
    provider: str
    environment: str
    region: str
    endpoint_ref: str
    namespace_policy: list[str] = Field(default_factory=list)
    enabled: bool
    health_status: str
    is_default: bool
    created_at: str
    updated_at: str


class ClusterRegisterRequest(BaseModel):
    """Administrative request to register a cluster for a tenant."""

    name: str = Field(..., min_length=1, max_length=64, pattern=r"^[a-z0-9][a-z0-9_.-]{0,63}$")
    provider: str = Field(default="minikube", max_length=32)
    environment: str = Field(..., min_length=1, max_length=32)
    region: str = Field(default="local", max_length=32)
    endpoint_ref: str = Field(..., min_length=1, max_length=255)
    credential_ref: str = Field(..., min_length=1, max_length=255)
    namespace_policy: list[str] = Field(default_factory=list)
    is_default: bool = False


class ClusterListResponse(BaseModel):
    items: list[ClusterResponse]
    total: int


class CapacitySummaryResponse(BaseModel):
    status: str
    allocatable_cpu: str | None = None
    allocatable_memory: str | None = None
    allocatable_pods: int | None = None
    capacity_score: float = 1.0
    notes: str | None = None


class ClusterHealthSnapshotResponse(BaseModel):
    snapshot_id: str
    cluster_id: str
    tenant_id: str
    provider: str
    environment: str
    region: str
    timestamp: str
    health_status: str
    api_latency_ms: float
    availability: float
    capacity_summary: CapacitySummaryResponse
    active_incident_count: int
    active_critical_incident_count: int
    recent_failure_count: int
    recent_recovery_count: int
    error_rate: float | None = None
    workload_health_summary: dict = Field(default_factory=dict)
    reason_codes: list[str] = Field(default_factory=list)
    message: str = ""
    metadata: dict = Field(default_factory=dict)


class ClusterHealthListResponse(BaseModel):
    items: list[ClusterHealthSnapshotResponse]
    total: int


class RoutingCandidateResponse(BaseModel):
    cluster_id: str
    tenant_id: str
    environment: str
    region: str
    provider: str
    health_status: str
    capacity_score: float
    latency_score: float
    reliability_score: float
    policy_eligible: bool
    incident_penalty: float
    availability: float
    composite_score: float
    reason_codes: list[str] = Field(default_factory=list)
    eligible: bool
    exclusion_reason: str | None = None


class RoutingEvaluationRequest(BaseModel):
    environment: str = Field(..., min_length=1, max_length=32)
    workload: str | None = None
    namespace: str | None = None
    preferred_region: str | None = None
    required_capabilities: list[str] = Field(default_factory=list)
    task_ref: str | None = None


class RoutingDecisionResponse(BaseModel):
    decision_id: str
    tenant_id: str
    requested_environment: str
    status: str
    selected_cluster_id: str | None = None
    candidate_cluster_ids: list[str] = Field(default_factory=list)
    decision_reasons: list[str] = Field(default_factory=list)
    decision_timestamp: str
    policy_constraints: dict = Field(default_factory=dict)
    candidates: list[RoutingCandidateResponse] = Field(default_factory=list)
    metadata: dict = Field(default_factory=dict)


class WorkloadIdentityRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=63)
    namespace: str = Field(..., min_length=1, max_length=63)
    kind: str = Field(default="Deployment")
    container_image: str | None = None
    image_tag: str | None = "latest"
    replicas: int = Field(default=1, ge=1, le=100)
    has_persistent_storage: bool = False
    cpu_request: str | None = None
    memory_request: str | None = None


class FailoverProposeRequest(BaseModel):
    source_cluster_id: str = Field(..., min_length=1, max_length=64)
    routing_decision_id: str = Field(..., min_length=1, max_length=64)
    workload: WorkloadIdentityRequest
    triggering_incident_id: str | None = None
    reason_codes: list[str] = Field(default_factory=list)


class WorkloadFailoverProposalResponse(BaseModel):
    proposal_id: str
    tenant_id: str
    source_cluster_id: str
    target_cluster_id: str
    source_environment: str
    target_environment: str
    target_provider: str
    namespace: str
    workload_name: str
    workload_kind: str
    workload_identity: dict = Field(default_factory=dict)
    reason_codes: list[str] = Field(default_factory=list)
    triggering_incident_id: str | None = None
    routing_decision_id: str
    reversibility: bool = True
    requires_approval: bool = True
    status: str
    task_id: str | None = None
    rejection_reason: str | None = None
    created_at: str
    updated_at: str


class FailoverProposalListResponse(BaseModel):
    items: list[WorkloadFailoverProposalResponse]
    total: int


class FailoverEvaluateResponse(BaseModel):
    proposal_id: str
    tenant_id: str
    status: str
    source_cluster_id: str
    target_cluster_id: str
    eligible: bool
    task_id: str | None = None
    risk_level: str | None = None
    requires_approval: bool = False
    approval_id: str | None = None
    rejection_reason: str | None = None
    actions: list[dict] = Field(default_factory=list)
    message: str = ""