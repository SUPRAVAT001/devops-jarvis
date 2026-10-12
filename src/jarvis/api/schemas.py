from pydantic import BaseModel, Field, field_validator, model_validator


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


# ==============================================================================
# M4 Phase 2 — Incident Memory & Learning Schemas
# ==============================================================================


class TimelineEntryResponse(BaseModel):
    timeline_id: str
    incident_id: str
    tenant_id: str
    event_type: str
    source: str
    timestamp: str
    correlation_id: str | None = None
    causation_id: str | None = None
    task_id: str | None = None
    proposal_id: str | None = None
    rca_analysis_id: str | None = None
    payload: dict = Field(default_factory=dict)
    created_at: str


class IncidentTimelineResponse(BaseModel):
    incident_id: str
    items: list[TimelineEntryResponse]
    total: int


class EvidenceSnapshotItemResponse(BaseModel):
    event_id: str
    event_type: str
    source: str
    timestamp: str
    summary: str
    relevance_score: float = 1.0
    role: str = "supporting"
    fingerprint: str = ""


class IncidentEvidenceSnapshotResponse(BaseModel):
    snapshot_id: str
    incident_id: str
    tenant_id: str
    fingerprint: str
    item_count: int
    evidence_items: list[EvidenceSnapshotItemResponse]
    created_at: str


class RemediationOutcomeResponse(BaseModel):
    outcome_id: str
    tenant_id: str
    incident_id: str
    proposal_id: str
    rca_analysis_id: str | None = None
    action_type: str
    target_service: str
    target_workload: str | None = None
    target_environment: str = "production"
    target_namespace: str | None = None
    target_cluster_id: str | None = None
    risk_level: str | None = None
    policy_status: str | None = None
    requires_approval: bool = False
    approval_status: str | None = None
    simulation_passed: bool | None = None
    task_id: str | None = None
    execution_status: str | None = None
    verification_status: str | None = None
    rollback_occurred: bool = False
    final_outcome: str
    recovery_duration_seconds: float | None = None
    created_at: str
    updated_at: str


class IncidentHistoryResponse(BaseModel):
    incident_id: str
    rca_analyses: list[dict] = Field(default_factory=list)
    remediation_outcomes: list[RemediationOutcomeResponse] = Field(default_factory=list)
    timeline_summary: list[dict] = Field(default_factory=list)


class PostIncidentLearningResponse(BaseModel):
    learning_id: str
    tenant_id: str
    incident_id: str
    incident_signature: str
    signature_summary: str
    environment: str
    cluster_id: str
    namespace: str | None = None
    service: str | None = None
    workload: str | None = None
    fault_category: str | None = None
    symptoms: list[str] = Field(default_factory=list)
    evidence_summary: list[str] = Field(default_factory=list)
    root_cause_summary: str | None = None
    contributing_factors: list[str] = Field(default_factory=list)
    successful_remediations: list[dict] = Field(default_factory=list)
    unsuccessful_remediations: list[dict] = Field(default_factory=list)
    final_remediation_outcome: str | None = None
    verification_result: str | None = None
    rollback_required: bool = False
    recovery_duration_seconds: float | None = None
    operator_interventions: list[str] = Field(default_factory=list)
    lessons_learned: list[str] = Field(default_factory=list)
    prevention_recommendations: list[str] = Field(default_factory=list)
    is_recurrence: bool = False
    recurrence_count: int = 0
    created_at: str
    updated_at: str


class SimilarityReasonResponse(BaseModel):
    dimension: str
    description: str
    weight: float


class SimilarIncidentMatchResponse(BaseModel):
    incident_id: str
    tenant_id: str
    incident_signature: str
    similarity_score: float
    reasons: list[SimilarityReasonResponse] = Field(default_factory=list)
    title: str
    environment: str
    service: str | None = None
    workload: str | None = None
    fault_category: str | None = None
    root_cause_summary: str | None = None
    successful_action: str | None = None
    outcome: str | None = None
    recovery_duration_seconds: float | None = None
    resolved_at: str | None = None
    is_probable_recurrence: bool = False


class SimilarIncidentsResponse(BaseModel):
    incident_id: str
    matches: list[SimilarIncidentMatchResponse] = Field(default_factory=list)
    is_probable_recurrence: bool = False
    total_matches: int = 0


class OperatorFeedbackRequest(BaseModel):
    feedback_type: str  # root_cause_confirmed, root_cause_rejected, remediation_accepted, remediation_rejected, lesson_added, classification_corrected
    root_cause_accurate: bool | None = None
    remediation_effective: bool | None = None
    corrected_root_cause: str | None = None
    corrected_fault_category: str | None = None
    lesson: str | None = None
    comments: str | None = None
    metadata: dict = Field(default_factory=dict)


class OperatorFeedbackResponse(BaseModel):
    feedback_id: str
    tenant_id: str
    incident_id: str
    user_id: str
    feedback_type: str
    root_cause_accurate: bool | None = None
    remediation_effective: bool | None = None
    corrected_root_cause: str | None = None
    corrected_fault_category: str | None = None
    lesson: str | None = None
    comments: str | None = None
    created_at: str


# ---------------------------------------------------------------------------
# M5 Phase 1 — Engineering Context Graph & Change Intelligence Schemas
# ---------------------------------------------------------------------------


class ContextNodeResponse(BaseModel):
    node_id: str
    tenant_id: str
    node_type: str
    external_id: str
    name: str
    namespace: str | None = None
    cluster_id: str | None = None
    environment: str | None = None
    labels: dict = Field(default_factory=dict)
    properties: dict = Field(default_factory=dict)
    observed_at: str
    is_active: bool = True


class ContextNodeListResponse(BaseModel):
    nodes: list[ContextNodeResponse] = Field(default_factory=list)
    count: int = 0
    tenant_id: str


class ContextEdgeResponse(BaseModel):
    edge_id: str
    tenant_id: str
    source_node_id: str
    target_node_id: str
    edge_type: str
    confidence: str
    rationale: str = ""
    temporal_offset_seconds: float | None = None
    properties: dict = Field(default_factory=dict)
    observed_at: str


class DependencyListResponse(BaseModel):
    resource_id: str
    tenant_id: str
    upstream_dependencies: list[dict] = Field(default_factory=list)
    downstream_dependents: list[dict] = Field(default_factory=list)


class ChangeRecordResponse(BaseModel):
    change_id: str
    tenant_id: str
    change_kind: str
    source_type: str
    source_id: str
    target_resource_id: str | None = None
    workload_name: str | None = None
    namespace: str | None = None
    cluster_id: str | None = None
    description: str
    previous_value: str | None = None
    new_value: str | None = None
    image_digest: str | None = None
    changed_at: str


class ChangeRecordListResponse(BaseModel):
    changes: list[ChangeRecordResponse] = Field(default_factory=list)
    count: int = 0
    tenant_id: str


class ImpactAnalysisResponse(BaseModel):
    analysis_id: str
    tenant_id: str
    subject_node_id: str
    subject_type: str
    blast_radius_classification: str
    directly_affected_node_ids: list[str] = Field(default_factory=list)
    transitively_affected_node_ids: list[str] = Field(default_factory=list)
    affected_namespaces: list[str] = Field(default_factory=list)
    affected_clusters: list[str] = Field(default_factory=list)
    total_potentially_affected: int = 0
    max_dependency_depth: int = 0
    topology_complete: bool = True
    analysis_notes: str = ""
    analyzed_at: str


class EngineeringContextResponse(BaseModel):
    context_id: str
    tenant_id: str
    subject_node_id: str | None = None
    subject_type: str | None = None
    subject_external_id: str | None = None
    resource_name: str | None = None
    namespace: str | None = None
    cluster_id: str | None = None
    workload_name: str | None = None
    related_service_ids: list[str] = Field(default_factory=list)
    dependency_node_ids: list[str] = Field(default_factory=list)
    recent_change_ids: list[str] = Field(default_factory=list)
    current_health_finding_ids: list[str] = Field(default_factory=list)
    current_drift_finding_ids: list[str] = Field(default_factory=list)
    related_incident_ids: list[str] = Field(default_factory=list)
    impact_analysis: ImpactAnalysisResponse | None = None
    temporal_correlations: list[dict] = Field(default_factory=list)
    topology_completeness: str = "partial"
    context_notes: list[str] = Field(default_factory=list)
    assembled_at: str


class EngineeringContextSyncRequest(BaseModel):
    cluster_id: str
    cluster_name: str
    environment: str = "production"
    workloads: list[dict] = Field(default_factory=list)


class DependencyVerificationRequest(BaseModel):
    workload_name: str
    namespace: str = "default"
    action_id: str | None = None
    correlation_id: str | None = None


# ---------------------------------------------------------------------------
# M5 Phase 5 — Pre-Change Engineering Intelligence Schemas
# ---------------------------------------------------------------------------

ALLOWED_PRE_CHANGE_ACTION_TYPES = {
    "kubernetes.deploy_workload",
    "kubernetes.scale_workload",
    "kubernetes.rollback_workload",
}


class PreChangeEvaluateRequest(BaseModel):
    workload: str | None = Field(default=None, description="Target workload name")
    workload_name: str | None = Field(default=None, description="Alias for workload name")
    target_environment: str = Field(default="production", min_length=1, description="Target deployment environment")
    target_namespace: str = Field(default="default", description="Target Kubernetes namespace")
    target_cluster: str = Field(default="cluster-1", description="Target cluster identifier")
    image_repository: str | None = Field(default=None, description="Container image repository")
    image_tag: str | None = Field(default="latest", description="Container image tag")
    image_digest: str | None = Field(default=None, description="Immutable OCI image digest (sha256:<64 hex>)")
    planned_replicas: int | None = Field(default=1, ge=1, description="Planned replica count")
    task_id: str | None = Field(default=None, description="Associated task identifier")
    action_id: str | None = Field(default=None, description="Associated action identifier")
    action_type: str = Field(default="kubernetes.deploy_workload", description="Action type")
    intent_reference: str | None = Field(default=None, description="Originating user intent or reference")
    evaluate_authoritative_risk: bool = Field(default=True, description="Whether to evaluate M1 Authoritative Plan Risk")
    persist: bool = Field(default=True, description="Whether to persist the generated assessment")

    @model_validator(mode="after")
    def validate_workload(self) -> "PreChangeEvaluateRequest":
        w = (self.workload or self.workload_name or "").strip()
        if not w:
            raise ValueError("Target workload name is required (provide 'workload' or 'workload_name').")
        self.workload = w
        self.workload_name = w
        return self

    @field_validator("action_type")
    @classmethod
    def validate_action_type(cls, v: str) -> str:
        if v not in ALLOWED_PRE_CHANGE_ACTION_TYPES:
            raise ValueError(f"Action type '{v}' is not supported. Allowed: {sorted(ALLOWED_PRE_CHANGE_ACTION_TYPES)}")
        return v

    @field_validator("image_digest")
    @classmethod
    def validate_digest(cls, v: str | None) -> str | None:
        if v is not None:
            from jarvis.domain.graph import validate_image_digest
            return validate_image_digest(v)
        return None


class PreChangeAssessmentResponse(BaseModel):
    assessment_id: str
    tenant_id: str
    task_id: str | None = None
    action_id: str | None = None
    intent_reference: str | None = None
    workload: str
    workload_name: str
    environment: str
    target_environment: str
    target_namespace: str | None = None
    target_cluster: str | None = None
    action_type: str | None = None

    # Cryptographic Provenance
    artifact_provenance: dict = Field(default_factory=dict)
    digest_status: str

    # Forecast Concern vs M1 Authoritative Plan Risk
    forecast_concern: str
    concern_score: float
    risk_factors: list[dict] = Field(default_factory=list)
    confidence: float
    primary_risk_driver: str | None = None

    authoritative_m1_plan_risk: str | None = None
    authoritative_risk_label: str = "Authoritative M1 Plan Risk"

    # Predicted Impact & Blast Radius
    predicted_impact: dict = Field(default_factory=dict)
    blast_radius: str
    dependencies: list[dict] = Field(default_factory=list)

    # Historical Patterns & Organizational Memory
    historical_patterns: list[dict] = Field(default_factory=list)

    # Epistemic Evidence
    evidence: list[dict] = Field(default_factory=list)

    # Simulation Context
    simulation_context: dict = Field(default_factory=dict)

    # Uncertainty & Telemetry Freshness
    uncertainty: list[str] = Field(default_factory=list)
    is_unknown: bool = False
    is_stale: bool = False

    # Status, Timestamps, Disclaimer
    status: str
    schema_version: str = "1.0"
    advisory_disclaimer: str
    created_at: str
    completed_at: str | None = None


class PreChangeAssessmentListResponse(BaseModel):
    assessments: list[PreChangeAssessmentResponse] = Field(default_factory=list)
    count: int = 0
    tenant_id: str


# ---------------------------------------------------------------------------
# M6 Phase 4: Prediction Accuracy & Verification Response Schemas
# ---------------------------------------------------------------------------


class ObservedWorkloadTelemetryResponse(BaseModel):
    """Point-in-time infrastructure metrics snapshot response."""

    workload_name: str
    namespace: str
    environment: str
    is_healthy: bool
    observed_replicas: int = 0
    ready_replicas: int = 0
    crash_loop_count: int = 0
    restart_count: int = 0
    container_image_digest: str | None = None
    cpu_utilization_ratio: float | None = None
    memory_utilization_ratio: float | None = None
    error_rate_5xx_percent: float | None = None
    p95_latency_ms: float | None = None
    telemetry_observed_at: str
    is_stale: bool = False
    is_unknown: bool = False


class PostChangeVerificationResponse(BaseModel):
    """Post-change observed state compared against pre-change expectations."""

    verification_id: str
    tenant_id: str
    assessment_id: str
    action_id: str
    task_id: str
    workload_name: str
    target_environment: str
    horizon: str
    target_telemetry: ObservedWorkloadTelemetryResponse
    affected_dependencies_telemetry: list[ObservedWorkloadTelemetryResponse] = Field(default_factory=list)
    observed_blast_radius: str
    digest_divergence_detected: bool = False
    unpredicted_dependency_failures: list[str] = Field(default_factory=list)
    unpredicted_downstream_degradations: list[str] = Field(default_factory=list)
    unexpected_crashloops: int = 0
    deployment_execution_succeeded: bool
    rollback_occurred: bool = False
    is_telemetry_complete: bool = True
    uncertainty_reasons: list[str] = Field(default_factory=list)
    advisory_disclaimer: str
    evaluated_at: str


class PostChangeVerificationListResponse(BaseModel):
    """List of post-change verification records for an assessment."""

    verifications: list[PostChangeVerificationResponse] = Field(default_factory=list)
    count: int = 0
    assessment_id: str
    tenant_id: str


class PredictionAccuracyScoreResponse(BaseModel):
    """Quantitative evaluation of prediction accuracy across dimensions."""

    accuracy_score_id: str
    tenant_id: str
    assessment_id: str
    blast_radius_accuracy: float
    dependency_health_accuracy: float
    provenance_accuracy: float
    stability_forecast_accuracy: float
    overall_accuracy_score: float
    accuracy_tier: str
    calibration_drift: float
    deviation_summary: str
    key_deviations: list[str] = Field(default_factory=list)
    computed_at: str


class PredictionAccuracyResponse(BaseModel):
    """Durable calibration and prediction-accuracy assessment response."""

    calibration_id: str
    tenant_id: str
    assessment_id: str
    workload_name: str
    environment: str
    accuracy_tier: str
    overall_accuracy_score: float
    blast_radius_accuracy: float
    dependency_health_accuracy: float
    provenance_accuracy: float
    stability_forecast_accuracy: float
    calibration_drift: float
    observation_horizons: list[str] = Field(default_factory=list)
    is_provisional: bool = False
    evaluation_status: str = "FULL_MULTI_HORIZON"
    evidence_complete: bool = True
    uncertainty_reasons: list[str] = Field(default_factory=list)
    accuracy_score: PredictionAccuracyScoreResponse
    historical_pattern_id: str | None = None
    learning_record_id: str | None = None
    operator_feedback_notes: str | None = None
    advisory_recommendation: str
    advisory_disclaimer: str
    created_at: str


class PredictionAccuracyListResponse(BaseModel):
    """Paginated list of prediction accuracy calibration records."""

    items: list[PredictionAccuracyResponse] = Field(default_factory=list)
    total: int = 0
    limit: int = 50
    offset: int = 0
    tenant_id: str


# ---------------------------------------------------------------------------
# M7 Phase 4 — Governed Progressive Delivery Canary Schemas
# ---------------------------------------------------------------------------


class CanaryRolloutCreateRequest(BaseModel):
    workload_name: str = Field(..., min_length=1, description="Primary workload being progressively rolled out.")
    target_image: str = Field(..., min_length=1, description="Target container image for canary release.")
    stable_image: str = Field(..., min_length=1, description="Current stable baseline container image.")
    namespace: str = Field(default="development", description="Kubernetes namespace.")
    cluster: str = Field(default="minikube", description="Kubernetes cluster identifier.")
    environment: str = Field(default="development", description="Target environment.")
    canary_workload_name: str | None = Field(default=None, description="Optional override for canary workload name.")
    task_id: str | None = Field(default=None, description="Associated task identifier.")
    assessment_id: str | None = Field(default=None, description="Associated M5.5/M6 pre-change assessment identifier.")
    target_digest: str | None = Field(default=None, description="Cryptographic SHA256 digest of target image.")
    stable_digest: str | None = Field(default=None, description="Cryptographic SHA256 digest of stable image.")
    dwell_seconds: int = Field(default=300, ge=1, le=86400, description="Dwell observation window in seconds.")
    min_samples: int = Field(default=10, ge=1, description="Minimum telemetry samples required.")
    max_observation_seconds: int = Field(default=1800, ge=10, description="Maximum observation window before timeout.")
    freshness_threshold_seconds: int = Field(default=60, ge=5, description="Telemetry freshness threshold in seconds.")
    idempotency_key: str | None = Field(default=None, description="Optional unique client idempotency key.")


class CanaryRolloutResponse(BaseModel):
    rollout_id: str
    tenant_id: str
    workload_name: str
    canary_workload_name: str
    namespace: str
    cluster: str
    environment: str
    current_stage: str
    current_state: str
    target_image: str
    stable_image: str
    target_digest: str | None = None
    stable_digest: str | None = None
    task_id: str
    assessment_id: str | None = None
    routing_capability: str
    routing_status: str
    routing_provider: str | None = None
    is_approximation: bool = False
    is_traffic_split_verified: bool = False
    is_capacity_approximated: bool = False
    requested_weight: float
    verified_weight: float | None = None
    stage_started_at: str
    dwell_completed_at: str | None = None
    dwell_remaining_seconds: int | None = None
    intervention_required: bool = False
    intervention_reason: str | None = None
    recovery_status: str | None = None
    is_live_executable: bool = False
    execution_status_summary: str = "SIMULATION_SUPPORTED / LIVE_ACTUATOR_PENDING"
    advisory_disclaimer: str
    created_at: str
    updated_at: str


class CanaryRolloutListResponse(BaseModel):
    items: list[CanaryRolloutResponse] = Field(default_factory=list)
    total: int = 0
    limit: int = 50
    offset: int = 0
    tenant_id: str


class CanaryAdvanceRequest(BaseModel):
    idempotency_key: str | None = None
    reason: str = "Operator requested governed stage progression"


class CanaryPauseRequest(BaseModel):
    idempotency_key: str | None = None
    reason: str = "Operator paused rollout observation"


class CanaryResumeRequest(BaseModel):
    idempotency_key: str | None = None
    reason: str = "Operator resumed rollout observation"


class CanaryAbortRequest(BaseModel):
    idempotency_key: str | None = None
    reason: str = "Operator initiated governed rollout abort"


class CanaryOperationResponse(BaseModel):
    rollout_id: str
    tenant_id: str
    operation: str
    status: str
    message: str
    rollout: CanaryRolloutResponse
    transition_id: str | None = None


class CanaryEvaluationResponse(BaseModel):
    evaluation_id: str
    rollout_id: str
    tenant_id: str
    stage: str
    stage_number: int
    decision: str
    decision_reason: str
    baseline_error_rate: float | None = None
    canary_error_rate: float | None = None
    error_rate_delta_pp: float | None = None
    baseline_p95_latency: float | None = None
    canary_p95_latency: float | None = None
    latency_p95_relative_increase: float | None = None
    canary_crashloops: int = 0
    canary_restarts: int = 0
    sample_count: int = 0
    min_samples_required: int = 10
    is_sufficient: bool = False
    is_fresh: bool = False
    is_comparable: bool = False
    is_stale: bool = False
    is_unknown: bool = False
    evaluated_at: str


class CanaryEvaluationListResponse(BaseModel):
    items: list[CanaryEvaluationResponse] = Field(default_factory=list)
    count: int = 0
    rollout_id: str
    tenant_id: str


class CanaryTransitionResponse(BaseModel):
    transition_id: str
    rollout_id: str
    tenant_id: str
    from_state: str
    to_state: str
    reason: str | None = None
    operator_id: str | None = None
    transitioned_at: str


class CanaryTransitionListResponse(BaseModel):
    items: list[CanaryTransitionResponse] = Field(default_factory=list)
    count: int = 0
    rollout_id: str
    tenant_id: str