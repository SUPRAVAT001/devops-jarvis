import asyncio
import logging
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

logger = logging.getLogger("jarvis.api")

import jwt
from fastapi import Depends, FastAPI, Header, HTTPException, Query, status
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from jarvis.api.auth import (
    AuthenticatedContext,
    get_authenticated_context,
    get_jwt_secret,
)
from jarvis.api.dependencies import (
    get_approval_service,
    get_audit_lineage_service,
    get_audit_repository,
    get_canary_coordinator,
    get_canary_repository,
    get_cluster_health_collector,
    get_multi_cluster_canary_coordinator,
    get_cluster_health_repository,
    get_cluster_repository,
    get_context_graph_repository,
    get_correlation_service,
    get_cross_environment_intelligence_service,
    get_dependency_safety_analyzer,
    get_engineering_context_service,
    get_evidence_snapshot_service,
    get_host_incident_analysis_service,
    get_host_observation_service,
    get_host_repository,
    get_host_resolver,
    get_incident_timeline_service,
    get_intent_provider,
    get_m1_service,
    get_observability_service,
    get_orchestration_service,
    get_post_change_repository,
    get_post_incident_learning_service,
    get_pre_change_assessment_service,
    get_incident_lifecycle_coordinator,
    get_pre_change_repository,
    get_rca_service,
    get_remediation_outcome_service,
    get_remediation_service,
    get_routing_engine,
    get_routing_history_repository,
    get_self_healing_service,
    get_task_state_machine,
)
from jarvis.api.schemas import (
    ApprovalActionRequest,
    ApprovalResponse,
    AuditEventResponse,
    AuditLineageExportPackage,
    AuditLineageGraph,
    CapacitySummaryResponse,
    IncidentClosureSummaryResponse,
    IncidentDecisionResponse,
    IncidentLifecycleApproveRequest,
    IncidentLifecycleCloseRequest,
    IncidentLifecycleListResponse,
    IncidentLifecycleResponse,
    IncidentLifecycleStartRequest,
    IncidentLifecycleStepRequest,
    IncidentLifecycleTransitionResponse,
    ChangeRecordListResponse,
    ChangeRecordResponse,
    ClusterHealthListResponse,
    ClusterHealthSnapshotResponse,
    ClusterListResponse,
    ClusterRegisterRequest,
    ClusterResponse,
    ContextEdgeResponse,
    ContextNodeListResponse,
    ContextNodeResponse,
    CorrelationTriggerResponse,
    CreateTaskRequest,
    CreateTaskResponse,
    DependencyListResponse,
    DependencyVerificationRequest,
    DiagnosticHypothesisResponse,
    EngineeringContextResponse,
    EngineeringContextSyncRequest,
    ImpactAnalysisResponse,
    EscalationStatusResponse,
    EventQueryResponse,
    EvidenceReferenceResponse,
    EvidenceRelationshipResponse,
    EvidenceSnapshotItemResponse,
    FailoverEvaluateResponse,
    FailoverProposalListResponse,
    FailoverProposeRequest,
    HostHealthIndicatorsResponse,
    HostObservationListResponse,
    HostObservationProvenanceResponse,
    HostObservationRequest,
    HostObservationResponse,
    IncidentEvidenceResponse,
    IncidentEvidenceSnapshotResponse,
    IncidentHistoryResponse,
    IncidentListResponse,
    IncidentResponse,
    IncidentTimelineResponse,
    IngestEventResponse,
    IngestRawEventRequest,
    ObservedWorkloadTelemetryResponse,
    OperationalEventResponse,
    OperatorFeedbackRequest,
    OperatorFeedbackResponse,
    PostChangeVerificationListResponse,
    PostChangeVerificationResponse,
    PostIncidentLearningResponse,
    PreChangeAssessmentListResponse,
    PreChangeAssessmentResponse,
    PreChangeEvaluateRequest,
    PredictionAccuracyListResponse,
    PredictionAccuracyResponse,
    PredictionAccuracyScoreResponse,
    RCAAnalysisResponse,
    RCAListResponse,
    RecoveryEvaluationResultResponse,
    RecoveryObservationResponse,
    RemediationEvaluationResponse,
    RemediationListResponse,
    RemediationOutcomeResponse,
    RemediationPlanActionCreateRequest,
    RemediationPlanActionResponse,
    RemediationPlanAssessRiskRequest,
    RemediationPlanAuditVerificationResponse,
    RemediationPlanCreateRequest,
    RemediationPlanExecuteRequest,
    RemediationPlanFromIncidentRequest,
    RemediationPlanListResponse,
    RemediationPlanOutcomeVerificationRequest,
    RemediationPlanOutcomeVerificationResponse,
    RemediationPlanResponse,
    RemediationProposalResponse,
    RootCauseProposalResponse,
    RoutingCandidateResponse,
    RoutingDecisionResponse,
    RoutingEvaluationRequest,
    ServiceObservationResponse,
    SimilarIncidentMatchResponse,
    SimilarIncidentsResponse,
    SimilarityReasonResponse,
    SystemStatusResponse,
    TaskResponse,
    TimelineEntryResponse,
    TokenRequest,
    TokenResponse,
    WorkloadFailoverProposalResponse,
    WorkloadIdentityRequest,
    WorkloadItem,
)
from jarvis.domain.cluster import (
    AmbiguousRoutingError,
    Cluster,
    ClusterDisabledError,
    ClusterHealthSnapshot,
    ClusterNotFoundError,
    ClusterUnauthorizedError,
    NoEligibleClusterError,
    RoutingDecision,
)
from jarvis.domain.failover import WorkloadFailoverProposal, WorkloadIdentity
from jarvis.cluster.routing import RoutingEvaluationRequest as DomainRoutingRequest
from jarvis.domain.incident import Incident
from jarvis.domain.rca import RCAAnalysis, RemediationProposal
from jarvis.domain.recovery import RecoveryObservation
from jarvis.rca.service import IncidentNotFoundError
from jarvis.remediation.exceptions import (
    FailoverClusterIneligibleError,
    FailoverCooldownActiveError,
    FailoverProposalNotFoundError,
    FailoverTargetLockError,
    RemediationNotFoundError,
    RemediationValidationError,
    StatelessBoundaryViolationError,
    TenantMismatchError,
)
from jarvis.domain.actions import (
    ActionType,
    DeploymentAction,
    HostRollbackAction,
    HostServiceAction,
    ServiceTargetState,
)
from jarvis.domain.auth import AuthenticatedPrincipal
from jarvis.domain.host import (
    HostNotFoundError,
    HostUnauthorizedError,
    HostUnavailableError,
)
from jarvis.incident import (
    IncidentClosureIneligibleError,
    IncidentDecision,
    IncidentLifecycleConcurrencyError,
    IncidentLifecycleCoordinator,
    IncidentLifecycleRecord,
    InvalidIncidentLifecycleTransitionError,
    UnauthorizedWorkflowActionError,
)
from jarvis.domain.host_observation import (
    HostObservation,
    HostReachability,
    ObservationErrorCategory,
    ObservationStatus,
    ServiceObservation,
)
from jarvis.domain.remediation_plan import (
    OutcomeVerificationResult,
    OutcomeVerificationStatus,
    PlanActionStatus,
    RemediationPlan,
    RemediationPlanAction,
    RemediationPlanStatus,
)
from jarvis.domain.observability import OperationalEvent
from jarvis.approval.service import ApprovalService
from jarvis.audit.repository import PostgresAuditRepository
from jarvis.audit.lineage import (
    AuditLineageService,
    AuditSigningKeyConfigurationError,
    LineageNotFoundError,
)
from jarvis.domain.intent import IntentSchema
from jarvis.llm.base import BaseLLMProvider
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.tasks.state_machine import TaskNotFoundError, TaskStateMachine
from jarvis.domain.pre_change import PreChangeAssessment
from jarvis.domain.learning import (
    CalibrationRecord,
    ObservedWorkloadTelemetry,
    PostChangeVerification,
    PredictionAccuracyTier,
)
from jarvis.api.schemas import (
    CanaryAbortRequest,
    CanaryAdvanceRequest,
    CanaryEvaluationListResponse,
    CanaryEvaluationResponse,
    CanaryOperationResponse,
    CanaryPauseRequest,
    CanaryResumeRequest,
    CanaryRolloutCreateRequest,
    CanaryRolloutListResponse,
    CanaryRolloutResponse,
    CanaryTransitionListResponse,
    CanaryTransitionResponse,
    ClusterCanaryStatusResponse,
    MultiClusterCanaryAggregateResponse,
    MultiClusterCanaryPlanListResponse,
    MultiClusterPlanCreateRequest,
)
from jarvis.domain.canary import (
    CanaryRollout,
    ConflictingIdempotencyKeyError,
    M7_ADVISORY_DISCLAIMER,
    MultiClusterCanaryAggregate,
    MultiClusterCanaryPlan,
    MultiClusterProgressionStrategy,
    ObservationWindowConfig,
    RolloutIllegalTransitionError,
    RolloutPreconditionError,
    RolloutStage,
    RolloutStageEvaluation,
    RolloutState,
    RolloutStateTransition,
)

# Base paths for frontend assets
WEB_DIR = Path(__file__).resolve().parent.parent.parent.parent / "web"
STATIC_DIR = WEB_DIR / "static"
INDEX_FILE = WEB_DIR / "index.html"


def recover_interrupted_tasks() -> None:
    get_task_state_machine().recover_interrupted_tasks()


@asynccontextmanager
async def lifespan(app: FastAPI):
    # M10.10: Validate startup and enterprise configuration
    try:
        from jarvis.api.config_validation import validate_startup_configuration
        validate_startup_configuration()
    except Exception as _cfg_exc:
        logger.critical("Startup configuration validation failed: %s", _cfg_exc)
        raise

    recover_interrupted_tasks()
    # M9 Phase 3: Autonomous startup workflow reconciliation
    try:
        from jarvis.control_loop.reconciliation import WorkflowReconciliationService

        WorkflowReconciliationService().reconcile_startup()
    except Exception as _startup_recon_exc:  # noqa: BLE001
        import logging as _logging

        _logging.getLogger("jarvis.control_loop").warning(
            "Startup workflow reconciliation encountered exception: %s",
            _startup_recon_exc,
        )
    # M3 Phase 4: Start the continuous SRE control loop background worker
    try:
        from jarvis.control_loop.worker import start_background_worker
        start_background_worker()
    except Exception as _worker_exc:  # noqa: BLE001
        import logging as _logging
        _logging.getLogger("jarvis.control_loop").warning(
            "Control loop worker failed to start: %s", _worker_exc
        )
    yield
    # Graceful shutdown
    try:
        from jarvis.control_loop.worker import stop_background_worker
        stop_background_worker()
    except Exception:
        pass


app = FastAPI(
    title="DevOps Jarvis",
    description=(
        "Autonomous AI infrastructure control plane. "
        "Natural-language Kubernetes deployment with full bounded-autonomy safety controls."
    ),
    version="0.1.0",
    lifespan=lifespan,
)

# Mount static frontend assets if available
if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


# ---------------------------------------------------------------------------
# Frontend Root Route
# ---------------------------------------------------------------------------

@app.get("/", tags=["frontend"], include_in_schema=False)
def serve_index():
    if INDEX_FILE.exists():
        return FileResponse(str(INDEX_FILE))
    return {
        "title": "DevOps Jarvis",
        "description": "Autonomous AI Infrastructure Control Plane API",
        "version": "0.1.0",
        "docs_url": "/docs",
    }


# ---------------------------------------------------------------------------
# Health & Telemetry
# ---------------------------------------------------------------------------

@app.get("/health", tags=["system"])
def health() -> dict[str, str]:
    return {
        "status": "ok",
        "version": "0.1.0",
    }


@app.get(
    "/livez",
    tags=["system"],
    summary="Process liveness probe",
    description="Returns HTTP 200 indicating that the HTTP process is running and responsive.",
)
def livez() -> dict[str, Any]:
    return {
        "status": "alive",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service": "devops-jarvis",
    }


@app.get(
    "/readyz",
    tags=["system"],
    summary="Dependency readiness probe",
    description="Returns HTTP 200 when required dependencies (PostgreSQL) are healthy, or HTTP 503 if unready.",
)
def readyz() -> dict[str, Any]:
    from jarvis.db.session import check_db_connectivity
    db_ok = check_db_connectivity()
    if not db_ok:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={
                "status": "not_ready",
                "database": "unreachable",
                "message": "Database ping failed; service not ready for traffic.",
                "timestamp": datetime.now(timezone.utc).isoformat(),
            },
        )
    return {
        "status": "ready",
        "database": "connected",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "dependencies": {
            "database": "ok",
        },
    }


@app.get(
    "/api/v1/system/status",
    response_model=SystemStatusResponse,
    tags=["system"],
    summary="Live infrastructure telemetry",
)
def get_system_status() -> SystemStatusResponse:
    k8s_status: dict[str, str | bool] = {"connected": False, "cluster": "minikube"}
    try:
        from kubernetes import client as k8s_client
        k8s_client.CoreV1Api().get_api_resources()
        k8s_status["connected"] = True
    except Exception:
        k8s_status["connected"] = False

    pg_status: dict[str, str | bool] = {"connected": False}
    try:
        from jarvis.db.session import engine
        with engine.connect():
            pg_status["connected"] = True
    except Exception:
        pg_status["connected"] = False

    policy_status: dict[str, str | bool] = {
        "active": True,
        "mode": "OPA Rego (M1 Bounded)",
    }

    llm_status: dict[str, str | bool] = {
        "provider": "Anthropic Claude (Tool-Use)" if os.environ.get("ANTHROPIC_API_KEY") else "Structured Intent (Mock)",
    }

    return SystemStatusResponse(
        kubernetes=k8s_status,
        postgres=pg_status,
        policy_engine=policy_status,
        llm=llm_status,
    )


# ---------------------------------------------------------------------------
# Auth check & Quick Token Generation
# ---------------------------------------------------------------------------

@app.get("/api/v1/auth-check", tags=["auth"])
def auth_check(
    context: AuthenticatedContext = Depends(get_authenticated_context),
) -> dict[str, str]:
    return {
        "user_id": context.user_id,
        "tenant_id": context.tenant_id,
    }


@app.post(
    "/api/v1/auth/token",
    response_model=TokenResponse,
    tags=["auth"],
    summary="Generate operator JWT token for UI/API session",
)
def create_token(body: TokenRequest) -> TokenResponse:
    token = jwt.encode(
        {"sub": body.user_id, "tenant_id": body.tenant_id},
        get_jwt_secret(),
        algorithm="HS256",
    )
    return TokenResponse(
        access_token=token,
        token_type="Bearer",
        user_id=body.user_id,
        tenant_id=body.tenant_id,
    )


# ---------------------------------------------------------------------------
# Tasks
# ---------------------------------------------------------------------------

@app.get(
    "/api/v1/tasks/{task_id}",
    response_model=TaskResponse,
    tags=["tasks"],
    summary="Retrieve task state",
    description=(
        "Returns the current lifecycle state of a Jarvis task. "
        "All tasks are scoped to the authenticated tenant — cross-tenant "
        "access returns 404."
    ),
)
def get_task(
    task_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    task_state_machine: TaskStateMachine = Depends(get_task_state_machine),
) -> TaskResponse:
    try:
        task = task_state_machine.get_task(
            task_id,
            tenant_id=context.tenant_id,
        )
    except TaskNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Task not found.",
        ) from exc

    exec_ctx = task.execution_context
    target_workload = None
    target_namespace = None
    target_env = None
    if exec_ctx:
        if exec_ctx.actions:
            action = exec_ctx.actions[0]
            if hasattr(action, "target"):
                target_workload = getattr(action.target, "workload", None)
                target_namespace = getattr(action.target, "namespace", None)
                target_env = getattr(action.target, "environment", None)
        if not target_env and exec_ctx.intent and isinstance(exec_ctx.intent, dict):
            target_env = exec_ctx.intent.get("environment")
            if not target_namespace:
                target_namespace = exec_ctx.intent.get("environment")
            if not target_workload:
                target_workload = exec_ctx.intent.get("service")

    c_id = exec_ctx.cluster_id if exec_ctx and isinstance(exec_ctx.cluster_id, str) else None
    c_name = exec_ctx.cluster_name if exec_ctx and isinstance(exec_ctx.cluster_name, str) else None

    return TaskResponse(
        task_id=task.task_id,
        status=task.state.value,
        current_step=task.current_step,
        error=task.error,
        cluster_id=c_id,
        cluster_name=c_name,
        namespace=target_namespace if isinstance(target_namespace, str) else None,
        environment=target_env if isinstance(target_env, str) else None,
        workload=target_workload if isinstance(target_workload, str) else None,
    )


@app.get(
    "/api/v1/tasks/{task_id}/audit",
    response_model=list[AuditEventResponse],
    tags=["tasks"],
    summary="Retrieve task audit trail",
    description=(
        "Returns the append-only audit history for a task. "
        "Entries are scoped to the authenticated tenant."
    ),
)
def get_task_audit(
    task_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    audit_repository: PostgresAuditRepository = Depends(
        get_audit_repository
    ),
) -> list[AuditEventResponse]:
    events = audit_repository.get_task_events(
        task_id,
        tenant_id=context.tenant_id,
        actor=context.user_id,
    )

    return [
        AuditEventResponse(
            event_type=event.event_type,
            actor=event.actor,
            timestamp=event.timestamp.isoformat(),
            payload=event.payload,
        )
        for event in events
    ]


@app.post(
    "/api/v1/tasks",
    response_model=CreateTaskResponse,
    tags=["tasks"],
    summary="Submit a natural-language infrastructure request",
    description=(
        "Parses the natural-language prompt into a structured IntentSchema, "
        "runs two-stage risk assessment, deterministic planning, policy check, "
        "simulation, and executes or awaits human approval as appropriate."
    ),
)
async def create_task(
    request: CreateTaskRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    intent_provider: BaseLLMProvider = Depends(get_intent_provider),
    orchestration_service: M1OrchestrationService = Depends(get_m1_service),
) -> CreateTaskResponse:
    roles = set(context.roles)
    if not (roles & {"operator", "admin"}):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Caller roles {context.roles} are not authorized to create tasks.",
        )

    task_id = str(uuid4())

    intent = await intent_provider.complete(
        request.prompt,
        IntentSchema,
    )

    update_dict: dict[str, Any] = {
        "request_id": task_id,
        "tenant_id": context.tenant_id,
        "user_id": context.user_id,
    }
    if request.context.cluster_id:
        update_dict["cluster_id"] = request.context.cluster_id
    if request.context.cluster_name:
        update_dict["cluster_name"] = request.context.cluster_name

    intent = intent.model_copy(update=update_dict)

    result = orchestration_service.process(intent)

    return CreateTaskResponse(
        task_id=task_id,
        status="RECEIVED",
        correlation_id=task_id,
    )


# ---------------------------------------------------------------------------
# Approvals (LLD v1.1 §11 API Contracts)
# ---------------------------------------------------------------------------

@app.get(
    "/api/v1/approvals",
    response_model=list[ApprovalResponse],
    tags=["approvals"],
    summary="List all pending approvals for the tenant",
    description="Returns all approval requests in PENDING status for the authenticated tenant.",
)
def list_approvals(
    context: AuthenticatedContext = Depends(get_authenticated_context),
    approval_service: ApprovalService = Depends(get_approval_service),
    task_state_machine: TaskStateMachine = Depends(get_task_state_machine),
) -> list[ApprovalResponse]:
    pending = approval_service.list_pending(tenant_id=context.tenant_id)
    items: list[ApprovalResponse] = []
    for appr in pending:
        c_id = None
        c_name = None
        try:
            task = task_state_machine.get_task(appr.task_id, tenant_id=context.tenant_id)
            if task and task.execution_context:
                c_id = task.execution_context.cluster_id
                c_name = task.execution_context.cluster_name
        except Exception:
            pass
        items.append(
            ApprovalResponse(
                approval_id=appr.approval_id,
                task_id=appr.task_id,
                action_id=appr.action_id,
                tenant_id=appr.tenant_id,
                requester_id=appr.requester_id,
                reason=appr.reason,
                status=appr.status.value,
                expires_at=appr.expires_at.isoformat(),
                cluster_id=c_id,
                cluster_name=c_name,
            )
        )
    return items


@app.get(
    "/api/v1/approvals/{approval_id}",
    response_model=ApprovalResponse,
    tags=["approvals"],
    summary="Get an approval request",
    description=(
        "Returns the current state of an approval request. "
        "Access is scoped to the authenticated tenant."
    ),
)
def get_approval(
    approval_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    approval_service: ApprovalService = Depends(get_approval_service),
    task_state_machine: TaskStateMachine = Depends(get_task_state_machine),
) -> ApprovalResponse:
    try:
        approval = approval_service.get(
            approval_id,
            tenant_id=context.tenant_id,
        )
    except KeyError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Approval not found.",
        ) from exc

    c_id = None
    c_name = None
    try:
        task = task_state_machine.get_task(approval.task_id, tenant_id=context.tenant_id)
        if task and task.execution_context:
            c_id = task.execution_context.cluster_id
            c_name = task.execution_context.cluster_name
    except Exception:
        pass

    return ApprovalResponse(
        approval_id=approval.approval_id,
        task_id=approval.task_id,
        action_id=approval.action_id,
        tenant_id=approval.tenant_id,
        requester_id=approval.requester_id,
        reason=approval.reason,
        status=approval.status.value,
        expires_at=approval.expires_at.isoformat(),
        cluster_id=c_id,
        cluster_name=c_name,
    )


@app.post(
    "/api/v1/approvals/{approval_id}/approve",
    response_model=TaskResponse,
    tags=["approvals"],
    summary="Approve a pending operation",
    description=(
        "Approves a pending approval request and immediately resumes the "
        "associated task through the execution pipeline. "
        "The task is driven from AWAITING_APPROVAL → APPROVED → SIMULATING "
        "→ EXECUTING → SUCCESS (or ROLLING_BACK on failure). "
        "The LLM and Planner are NOT called again — the persisted "
        "ExecutionContext is used."
    ),
)
def approve_task(
    approval_id: str,
    body: ApprovalActionRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    approval_service: ApprovalService = Depends(get_approval_service),
    orchestration_service: M1OrchestrationService = Depends(
        get_orchestration_service
    ),
    task_state_machine: TaskStateMachine = Depends(get_task_state_machine),
) -> TaskResponse:
    roles = set(context.roles)
    if not (roles & {"operator", "admin"}):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Caller roles {context.roles} are not authorized to approve operations.",
        )

    # Step 1 — record the approval decision
    try:
        approval = approval_service.approve(
            approval_id=approval_id,
            approver_id=body.approver_id,
            comment=body.comment,
            tenant_id=context.tenant_id,
        )
    except KeyError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Approval not found.",
        ) from exc
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc

    # Step 2 — resume the task pipeline from persisted ExecutionContext
    if approval.action_id and approval.action_id.startswith("mcplan-"):
        plan_id = approval.action_id[len("mcplan-") :]
        try:
            mc_coord = get_multi_cluster_canary_coordinator()
            mc_coord.approve_multi_cluster_rollout(
                plan_id=plan_id,
                approver_id=body.approver_id,
                tenant_id=context.tenant_id,
                comment=body.comment,
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=str(exc),
            ) from exc
    else:
        try:
            orchestration_service.resume_approved_task(
                task_id=approval.task_id,
                tenant_id=context.tenant_id,
                approval=approval,
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=str(exc),
            ) from exc

    # Step 3 — return the final task state
    task = task_state_machine.get_task(
        approval.task_id,
        tenant_id=context.tenant_id,
    )
    if task.execution_context and task.execution_context.incident_id:
        try:
            remediation_svc = get_remediation_service()
            remediation_svc.sync_task_outcome(
                tenant_id=context.tenant_id,
                task_id=task.task_id,
                incident_id=task.execution_context.incident_id,
                analysis_id=task.execution_context.rca_analysis_id,
                proposal_id=task.execution_context.proposal_id,
                task_state=task.state,
            )
        except Exception:
            pass
    if task.execution_context and task.execution_context.proposal_id:
        try:
            remediation_svc = get_remediation_service()
            remediation_svc.sync_failover_task_outcome(
                tenant_id=context.tenant_id,
                task_id=task.task_id,
                proposal_id=task.execution_context.proposal_id,
                task_state=task.state,
            )
        except Exception:
            pass
    return TaskResponse(
        task_id=task.task_id,
        status=task.state.value,
        current_step=task.current_step,
        error=task.error,
    )


@app.post(
    "/api/v1/approvals/{approval_id}/reject",
    response_model=TaskResponse,
    tags=["approvals"],
    summary="Reject a pending operation",
    description=(
        "Rejects a pending approval request and marks the task as REJECTED "
        "(terminal state). No further execution occurs. "
        "LLD v1.1 §7: AWAITING_APPROVAL → REJECTED."
    ),
)
def reject_task(
    approval_id: str,
    body: ApprovalActionRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    approval_service: ApprovalService = Depends(get_approval_service),
    orchestration_service: M1OrchestrationService = Depends(
        get_orchestration_service
    ),
    task_state_machine: TaskStateMachine = Depends(get_task_state_machine),
) -> TaskResponse:
    roles = set(context.roles)
    if not (roles & {"operator", "admin"}):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Caller roles {context.roles} are not authorized to reject operations.",
        )

    # Step 1 — record the rejection decision
    try:
        approval = approval_service.reject(
            approval_id=approval_id,
            approver_id=body.approver_id,
            comment=body.comment,
            tenant_id=context.tenant_id,
        )
    except KeyError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Approval not found.",
        ) from exc
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc

    # Step 2 — drive the task to REJECTED terminal state
    if approval.action_id and approval.action_id.startswith("mcplan-"):
        plan_id = approval.action_id[len("mcplan-") :]
        try:
            mc_coord = get_multi_cluster_canary_coordinator()
            mc_coord.reject_multi_cluster_rollout(
                plan_id=plan_id,
                approver_id=body.approver_id,
                tenant_id=context.tenant_id,
                comment=body.comment,
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=str(exc),
            ) from exc
    else:
        try:
            orchestration_service.resume_rejected_task(
                task_id=approval.task_id,
                tenant_id=context.tenant_id,
                reason=body.comment or "Rejected by approver.",
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=str(exc),
            ) from exc

    task = task_state_machine.get_task(
        approval.task_id,
        tenant_id=context.tenant_id,
    )
    if task.execution_context and task.execution_context.incident_id:
        try:
            remediation_svc = get_remediation_service()
            remediation_svc.sync_task_outcome(
                tenant_id=context.tenant_id,
                task_id=task.task_id,
                incident_id=task.execution_context.incident_id,
                analysis_id=task.execution_context.rca_analysis_id,
                proposal_id=task.execution_context.proposal_id,
                task_state=task.state,
            )
        except Exception:
            pass
    if task.execution_context and task.execution_context.proposal_id:
        try:
            remediation_svc = get_remediation_service()
            remediation_svc.sync_failover_task_outcome(
                tenant_id=context.tenant_id,
                task_id=task.task_id,
                proposal_id=task.execution_context.proposal_id,
                task_state=task.state,
            )
        except Exception:
            pass
    return TaskResponse(
        task_id=task.task_id,
        status=task.state.value,
        current_step=task.current_step,
        error=task.error,
    )


# ---------------------------------------------------------------------------
# Kubernetes Workload Inspection
# ---------------------------------------------------------------------------

@app.get(
    "/api/v1/kubernetes/workloads",
    response_model=list[WorkloadItem],
    tags=["kubernetes"],
    summary="List active deployments on cluster",
    description="Returns live deployment statistics from the Kubernetes cluster via typed read inspector.",
)
def list_workloads(
    context: AuthenticatedContext = Depends(get_authenticated_context),
) -> list[WorkloadItem]:
    from jarvis.execution.inspector import SafeKubernetesInspector

    inspector = SafeKubernetesInspector()
    inspected = inspector.list_workloads(tenant_id=context.tenant_id)
    return [
        WorkloadItem(
            name=item.name,
            namespace=item.namespace,
            replicas=item.replicas,
            ready_replicas=item.ready_replicas,
            image=item.image,
            status=item.status,
        )
        for item in inspected
    ]


# ---------------------------------------------------------------------------
# M2 Observability Ingress & Operational Events
# ---------------------------------------------------------------------------

def _to_event_response(event: OperationalEvent) -> OperationalEventResponse:
    return OperationalEventResponse(
        event_id=event.event_id,
        tenant_id=event.tenant_id,
        timestamp=event.timestamp.isoformat(),
        source=event.source,
        event_type=event.event_type.value,
        severity=event.severity.value,
        environment=event.environment,
        cluster_id=event.cluster_id,
        namespace=event.namespace,
        workload=event.workload,
        service=event.service,
        pod=event.pod,
        message=event.message,
        labels=event.labels,
        attributes=event.attributes,
        trace_id=event.trace_id,
        span_id=event.span_id,
        correlation_id=event.correlation_id,
        source_event_id=event.source_event_id,
        fingerprint=event.fingerprint,
    )


@app.post(
    "/api/v1/observability/events/raw",
    response_model=IngestEventResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["observability"],
    summary="Ingest raw telemetry event via source adapter",
    description="Normalizes raw telemetry from registered sources (kubernetes, alertmanager, log, metric) into typed operational events.",
)
def ingest_raw_event(
    req: IngestRawEventRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_observability_service),
) -> IngestEventResponse:
    try:
        event, created = service.ingest_raw(
            source=req.source,
            raw_payload=req.payload,
            tenant_id=context.tenant_id,
            environment=req.environment,
            cluster_id=req.cluster_id,
        )
        # M3 Phase 4: Capability 24 — trigger control loop for new events
        if created:
            _enqueue_control_loop_event(event, tenant_id=context.tenant_id)
        return IngestEventResponse(
            event_id=event.event_id,
            fingerprint=event.fingerprint,
            created=created,
            event_type=event.event_type.value,
            severity=event.severity.value,
            source=event.source,
            timestamp=event.timestamp.isoformat(),
        )
    except ValueError as err:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(err),
        ) from err


@app.post(
    "/api/v1/observability/events",
    response_model=IngestEventResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["observability"],
    summary="Ingest normalized operational event",
    description="Validates, sanitizes, and deduplicates an operational event scoped strictly to the authenticated tenant.",
)
def ingest_operational_event(
    event: OperationalEvent,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_observability_service),
) -> IngestEventResponse:
    stored_event, created = service.ingest_event(
        event,
        tenant_id=context.tenant_id,
    )
    # M3 Phase 4: Capability 24 — trigger control loop for new events
    if created:
        _enqueue_control_loop_event(stored_event, tenant_id=context.tenant_id)
    return IngestEventResponse(
        event_id=stored_event.event_id,
        fingerprint=stored_event.fingerprint,
        created=created,
        event_type=stored_event.event_type.value,
        severity=stored_event.severity.value,
        source=stored_event.source,
        timestamp=stored_event.timestamp.isoformat(),
    )


@app.post(
    "/api/v1/observability/events/collect-k8s",
    response_model=dict,
    tags=["observability"],
    summary="Sample live Kubernetes events from cluster",
    description="Samples events from Minikube for allowed tenant namespaces and ingests them into the operational event store.",
)
def collect_k8s_events(
    namespaces: list[str] | None = None,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_observability_service),
) -> dict:
    results = service.collect_kubernetes_events(
        tenant_id=context.tenant_id,
        namespaces=namespaces,
    )
    return {
        "collected": len(results),
        "new": sum(1 for _, created in results if created),
        "items": [
            {
                "event_id": evt.event_id,
                "fingerprint": evt.fingerprint,
                "created": created,
                "message": evt.message,
                "severity": evt.severity.value,
            }
            for evt, created in results
        ],
    }


@app.get(
    "/api/v1/observability/events",
    response_model=EventQueryResponse,
    tags=["observability"],
    summary="Query normalized operational events",
    description="Deterministic tenant-scoped querying with filters by time range, event type, severity, service, and correlation ID.",
)
def query_operational_events(
    time_from: str | None = None,
    time_to: str | None = None,
    event_type: str | None = None,
    severity: str | None = None,
    service_name: str | None = Query(default=None, alias="service"),
    workload: str | None = None,
    namespace: str | None = None,
    correlation_id: str | None = None,
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_observability_service),
) -> EventQueryResponse:
    from datetime import datetime, timezone

    dt_from = None
    if time_from:
        try:
            dt_from = datetime.fromisoformat(time_from.replace("Z", "+00:00"))
        except Exception as e:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Invalid time_from format: {e}",
            )

    dt_to = None
    if time_to:
        try:
            dt_to = datetime.fromisoformat(time_to.replace("Z", "+00:00"))
        except Exception as e:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Invalid time_to format: {e}",
            )

    events, total = service.query_events(
        tenant_id=context.tenant_id,
        time_from=dt_from,
        time_to=dt_to,
        event_type=event_type,
        severity=severity,
        service=service_name,
        workload=workload,
        namespace=namespace,
        correlation_id=correlation_id,
        limit=limit,
        offset=offset,
    )

    return EventQueryResponse(
        items=[_to_event_response(e) for e in events],
        total=total,
        limit=limit,
        offset=offset,
    )


@app.get(
    "/api/v1/observability/events/{event_id}",
    response_model=OperationalEventResponse,
    tags=["observability"],
    summary="Get single operational event by ID",
    description="Fetches an operational event scoped strictly to the caller's tenant.",
)
def get_operational_event(
    event_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_observability_service),
) -> OperationalEventResponse:
    event = service.get_event(event_id, tenant_id=context.tenant_id)
    if not event:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Operational event '{event_id}' not found.",
        )
    return _to_event_response(event)


# ---------------------------------------------------------------------------
# M2 Event Correlation & Incident Graph Synthesis
# ---------------------------------------------------------------------------

def _to_incident_response(incident: Incident) -> IncidentResponse:
    return IncidentResponse(
        incident_id=incident.incident_id,
        tenant_id=incident.tenant_id,
        status=incident.status.value,
        severity=incident.severity.value,
        title=incident.title,
        summary=incident.summary,
        started_at=incident.started_at.isoformat(),
        last_observed_at=incident.last_observed_at.isoformat(),
        resolved_at=incident.resolved_at.isoformat() if incident.resolved_at else None,
        environment=incident.environment,
        cluster_id=incident.cluster_id,
        namespace=incident.namespace,
        service=incident.service,
        workload=incident.workload,
        affected_resources=incident.affected_resources,
        event_ids=incident.event_ids,
        correlation_ids=incident.correlation_ids,
        trace_ids=incident.trace_ids,
        evidence=[
            IncidentEvidenceResponse(
                event_id=ev.event_id,
                event_type=ev.event_type.value,
                severity=ev.severity.value,
                source=ev.source,
                timestamp=ev.timestamp.isoformat(),
                message=ev.message,
                service=ev.service,
                workload=ev.workload,
                pod=ev.pod,
                namespace=ev.namespace,
                trace_id=ev.trace_id,
                correlation_id=ev.correlation_id,
                role=ev.role,
            )
            for ev in incident.evidence
        ],
        relationships=[
            EvidenceRelationshipResponse(
                relationship_id=rel.relationship_id,
                source_event_id=rel.source_event_id,
                target_event_id=rel.target_event_id,
                reasons=[r.value for r in rel.reasons],
                confidence_score=rel.confidence_score,
                details=rel.details,
                created_at=rel.created_at.isoformat(),
            )
            for rel in incident.relationships
        ],
        dedup_key=incident.dedup_key,
        root_cause_status=incident.root_cause_status,
        metadata=incident.metadata,
    )


@app.get(
    "/api/v1/incidents",
    response_model=IncidentListResponse,
    tags=["incidents"],
    summary="List operational incidents",
    description="Deterministic tenant-scoped querying of incidents with status, severity, and service filters.",
)
def list_incidents(
    status: str | None = None,
    severity: str | None = None,
    service_name: str | None = Query(default=None, alias="service"),
    workload: str | None = None,
    namespace: str | None = None,
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_correlation_service),
) -> IncidentListResponse:
    incidents, total = service.list_incidents(
        tenant_id=context.tenant_id,
        status=status,
        severity=severity,
        service=service_name,
        workload=workload,
        namespace=namespace,
        limit=limit,
        offset=offset,
    )
    return IncidentListResponse(
        items=[_to_incident_response(i) for i in incidents],
        total=total,
        limit=limit,
        offset=offset,
    )


@app.get(
    "/api/v1/incidents/{incident_id}",
    response_model=IncidentResponse,
    tags=["incidents"],
    summary="Get single incident with evidence graph",
    description="Fetches an incident and its full evidence graph scoped strictly to the caller tenant.",
)
def get_incident(
    incident_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_correlation_service),
) -> IncidentResponse:
    incident = service.get_incident(incident_id, tenant_id=context.tenant_id)
    if not incident:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Incident '{incident_id}' not found.",
        )
    return _to_incident_response(incident)


@app.post(
    "/api/v1/incidents/correlate",
    response_model=CorrelationTriggerResponse,
    tags=["incidents"],
    summary="Trigger operational event correlation",
    description="Executes deterministic event correlation across recent operational events for the caller's tenant.",
)
def trigger_correlation(
    lookback_minutes: int = Query(default=60, ge=1, le=1440),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_correlation_service),
) -> CorrelationTriggerResponse:
    synthesized = service.correlate_recent(
        tenant_id=context.tenant_id,
        lookback_minutes=lookback_minutes,
    )
    return CorrelationTriggerResponse(
        synthesized_count=len(synthesized),
        incidents=[_to_incident_response(i) for i in synthesized],
    )


# ---------------------------------------------------------------------------
# M2 AI Root-Cause Analysis (RCA) Engine
# ---------------------------------------------------------------------------

def _to_rca_response(analysis: RCAAnalysis) -> RCAAnalysisResponse:
    hypotheses_resp = [
        DiagnosticHypothesisResponse(
            hypothesis_id=h.hypothesis_id,
            incident_id=h.incident_id,
            category=h.category.value if hasattr(h.category, "value") else str(h.category),
            title=h.title,
            explanation=h.explanation,
            confidence=h.confidence,
            supporting_evidence=[
                EvidenceReferenceResponse(
                    event_id=ref.event_id,
                    event_type=ref.event_type,
                    source=ref.source,
                    timestamp=ref.timestamp.isoformat(),
                    summary=ref.summary,
                    relevance_score=ref.relevance_score,
                )
                for ref in h.supporting_evidence
            ],
            contradicting_evidence=[
                EvidenceReferenceResponse(
                    event_id=ref.event_id,
                    event_type=ref.event_type,
                    source=ref.source,
                    timestamp=ref.timestamp.isoformat(),
                    summary=ref.summary,
                    relevance_score=ref.relevance_score,
                )
                for ref in h.contradicting_evidence
            ],
            affected_resources=h.affected_resources,
            reasoning_summary=h.reasoning_summary,
        )
        for h in analysis.hypotheses
    ]

    rc_proposal_resp = None
    if analysis.root_cause_proposal:
        rcp = analysis.root_cause_proposal
        sel_h = rcp.selected_hypothesis
        rc_proposal_resp = RootCauseProposalResponse(
            proposal_id=rcp.proposal_id,
            incident_id=rcp.incident_id,
            selected_hypothesis=DiagnosticHypothesisResponse(
                hypothesis_id=sel_h.hypothesis_id,
                incident_id=sel_h.incident_id,
                category=sel_h.category.value if hasattr(sel_h.category, "value") else str(sel_h.category),
                title=sel_h.title,
                explanation=sel_h.explanation,
                confidence=sel_h.confidence,
                supporting_evidence=[
                    EvidenceReferenceResponse(
                        event_id=ref.event_id,
                        event_type=ref.event_type,
                        source=ref.source,
                        timestamp=ref.timestamp.isoformat(),
                        summary=ref.summary,
                        relevance_score=ref.relevance_score,
                    )
                    for ref in sel_h.supporting_evidence
                ],
                affected_resources=sel_h.affected_resources,
                reasoning_summary=sel_h.reasoning_summary,
            ),
            status=rcp.status.value if hasattr(rcp.status, "value") else str(rcp.status),
            confidence=rcp.confidence,
            explanation=rcp.explanation,
            unresolved_uncertainty=rcp.unresolved_uncertainty,
            supporting_evidence=[
                EvidenceReferenceResponse(
                    event_id=ref.event_id,
                    event_type=ref.event_type,
                    source=ref.source,
                    timestamp=ref.timestamp.isoformat(),
                    summary=ref.summary,
                    relevance_score=ref.relevance_score,
                )
                for ref in rcp.supporting_evidence
            ],
        )

    rem_proposal_resp = None
    if analysis.remediation_proposal:
        rem_proposal_resp = _to_remediation_response(analysis.remediation_proposal)

    return RCAAnalysisResponse(
        analysis_id=analysis.analysis_id,
        incident_id=analysis.incident_id,
        tenant_id=analysis.tenant_id,
        version=analysis.version,
        status=analysis.status.value if hasattr(analysis.status, "value") else str(analysis.status),
        primary_category=analysis.primary_category.value if hasattr(analysis.primary_category, "value") else str(analysis.primary_category),
        confidence=analysis.confidence,
        summary=analysis.summary,
        hypotheses=hypotheses_resp,
        root_cause_proposal=rc_proposal_resp,
        remediation_proposal=rem_proposal_resp,
        deterministic_signals=analysis.deterministic_signals,
        created_at=analysis.created_at.isoformat(),
    )


@app.post(
    "/api/v1/incidents/{incident_id}/rca/analyze",
    response_model=RCAAnalysisResponse,
    tags=["rca"],
    summary="Trigger AI Root-Cause Analysis for an incident",
    description=(
        "Executes diagnostic reasoning across the incident evidence graph, "
        "deterministic pattern detectors, and LLM diagnostic reasoning. "
        "Persists a versioned analysis record. RCA NEVER directly executes actions."
    ),
)
async def analyze_incident_rca(
    incident_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_rca_service),
) -> RCAAnalysisResponse:
    try:
        analysis = await service.analyze_incident(
            tenant_id=context.tenant_id,
            incident_id=incident_id,
        )
    except IncidentNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Incident '{incident_id}' not found.",
        )
    return _to_rca_response(analysis)


@app.get(
    "/api/v1/incidents/{incident_id}/rca",
    response_model=RCAListResponse,
    tags=["rca"],
    summary="List all RCA analyses for an incident",
    description="Fetches full versioned history of RCA analyses for an incident scoped strictly to the caller tenant.",
)
def list_incident_rca(
    incident_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_rca_service),
) -> RCAListResponse:
    try:
        analyses = service.list_analyses(
            tenant_id=context.tenant_id,
            incident_id=incident_id,
        )
    except IncidentNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Incident '{incident_id}' not found.",
        )
    return RCAListResponse(
        items=[_to_rca_response(a) for a in analyses],
        total=len(analyses),
    )


@app.get(
    "/api/v1/incidents/{incident_id}/rca/latest",
    response_model=RCAAnalysisResponse,
    tags=["rca"],
    summary="Get latest RCA analysis for an incident",
    description="Fetches the most recent RCA analysis version for an incident scoped strictly to the caller tenant.",
)
def get_latest_incident_rca(
    incident_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_rca_service),
) -> RCAAnalysisResponse:
    try:
        analysis = service.get_latest_analysis(
            tenant_id=context.tenant_id,
            incident_id=incident_id,
        )
    except IncidentNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Incident '{incident_id}' not found.",
        )
    if not analysis:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"No RCA analysis found for incident '{incident_id}'.",
        )
    return _to_rca_response(analysis)


@app.get(
    "/api/v1/incidents/{incident_id}/rca/context",
    tags=["rca"],
    summary="Get structured RCA evidence context for an incident",
    description=(
        "Retrieves deterministic, structured multi-source evidence context assembled for an incident. "
        "Includes prioritized evidence items with provenance and relevance reasons, topology context, "
        "recent changes, health & drift findings, explicit evidence conflicts, and missing information."
    ),
)
def get_incident_rca_context(
    incident_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_rca_service),
):
    try:
        structured_ctx = service.get_rca_context(
            tenant_id=context.tenant_id,
            incident_id=incident_id,
        )
    except IncidentNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Incident '{incident_id}' not found.",
        )

    # Attach latest hypotheses if a prior analysis run exists
    latest_analysis = service.get_latest_analysis(
        tenant_id=context.tenant_id,
        incident_id=incident_id,
    )
    hypotheses_data = [
        {
            "hypothesis_id": h.hypothesis_id,
            "category": h.category.value if hasattr(h.category, "value") else str(h.category),
            "title": h.title,
            "explanation": h.explanation,
            "confidence": h.confidence,
            "supporting_evidence": [
                {
                    "event_id": ref.event_id,
                    "event_type": ref.event_type,
                    "source": ref.source,
                    "summary": ref.summary,
                    "relevance_score": ref.relevance_score,
                }
                for ref in h.supporting_evidence
            ],
            "contradicting_evidence": [
                {
                    "event_id": ref.event_id,
                    "event_type": ref.event_type,
                    "source": ref.source,
                    "summary": ref.summary,
                    "relevance_score": ref.relevance_score,
                }
                for ref in h.contradicting_evidence
            ],
            "affected_resources": h.affected_resources,
            "reasoning_summary": h.reasoning_summary,
            "uncertainty": h.uncertainty,
            "missing_evidence": h.missing_evidence,
            "recommended_next_evidence": h.recommended_next_evidence,
            "historical_support": h.historical_support,
            "historical_conflict": h.historical_conflict,
        }
        for h in (latest_analysis.hypotheses if latest_analysis else [])
    ]

    return {
        "incident_id": structured_ctx.incident_id,
        "tenant_id": structured_ctx.tenant_id,
        "title": structured_ctx.title,
        "summary": structured_ctx.summary,
        "severity": structured_ctx.severity,
        "service": structured_ctx.service,
        "workload": structured_ctx.workload,
        "namespace": structured_ctx.namespace,
        "environment": structured_ctx.environment,
        "cluster_id": structured_ctx.cluster_id,
        "started_at": structured_ctx.started_at,
        "last_observed_at": structured_ctx.last_observed_at,
        "selected_evidence": [
            {
                "evidence_id": item.evidence_id,
                "source_type": item.source_type.value if hasattr(item.source_type, "value") else str(item.source_type),
                "source_id": item.source_id,
                "timestamp": item.timestamp.isoformat() if item.timestamp else None,
                "relevance_score": item.relevance_score,
                "relevance_reason": item.relevance_reason,
                "summary": item.summary,
                "details": item.details,
                "quality": item.quality.value if hasattr(item.quality, "value") else str(item.quality),
                "is_conflicting": item.is_conflicting,
                "conflict_id": item.conflict_id,
            }
            for item in structured_ctx.evidence_items
        ],
        "evidence_summary": structured_ctx.evidence_summary,
        "topology_context": {
            "primary_resource": structured_ctx.dependency_context.primary_resource,
            "upstream_dependencies": structured_ctx.upstream_dependencies,
            "downstream_dependents": structured_ctx.downstream_dependents,
            "nodes": [n.model_dump() for n in structured_ctx.dependency_context.nodes],
            "edges": [e.model_dump() for e in structured_ctx.dependency_context.edges],
            "impact_analysis": structured_ctx.impact_analysis,
        },
        "recent_changes": structured_ctx.recent_changes,
        "health_and_drift": {
            "health_findings": structured_ctx.health_findings,
            "drift_findings": structured_ctx.drift_findings,
            "resource_pressures": structured_ctx.resource_pressures,
            "capacity_headroom": structured_ctx.capacity_headroom,
        },
        "conflicts": [
            {
                "conflict_id": c.conflict_id,
                "subject_resource": c.subject_resource,
                "dimension": c.dimension,
                "fact_a": c.fact_a,
                "fact_b": c.fact_b,
                "description": c.description,
                "detected_at": c.detected_at.isoformat(),
            }
            for c in structured_ctx.conflicts
        ],
        "missing_information": structured_ctx.missing_information,
        "temporal_correlations": structured_ctx.temporal_correlations,
        "historical_advisory": structured_ctx.historical_advisory,
        "hypotheses": hypotheses_data,
    }


def _to_remediation_response(rem: RemediationProposal) -> RemediationProposalResponse:
    return RemediationProposalResponse(
        remediation_id=rem.remediation_id,
        incident_id=rem.incident_id,
        tenant_id=rem.tenant_id,
        hypothesis_id=rem.hypothesis_id,
        action_type=rem.action_type,
        target_service=rem.target_service,
        target_environment=rem.target_environment,
        target_workload=rem.target_workload,
        target_namespace=rem.target_namespace,
        description=rem.description,
        rationale=rem.rationale,
        reversibility=rem.reversibility,
        affected_scope=rem.affected_scope,
        uncertainty=rem.uncertainty,
        requires_human_review=rem.requires_human_review,
        status=rem.status.value if hasattr(rem.status, "value") else str(rem.status),
        task_id=rem.task_id,
        generated_at=rem.generated_at.isoformat() if hasattr(rem, "generated_at") and rem.generated_at else None,
        proposed_intent=rem.proposed_intent.model_dump() if rem.proposed_intent else None,
    )


@app.post(
    "/api/v1/incidents/{incident_id}/remediations/{proposal_id}/evaluate",
    response_model=RemediationEvaluationResponse,
    tags=["remediation"],
    summary="Evaluate an RCA remediation proposal through the M1 control plane",
    description=(
        "Translates an advisory RemediationProposal into a typed IntentSchema "
        "and submits it into the authoritative M1 deterministic control plane. "
        "Strictly gated by two-stage risk, policy, and simulation. "
        "Never directly executes without passing all M1 gates."
    ),
)
def evaluate_remediation_proposal(
    incident_id: str,
    proposal_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_remediation_service),
) -> RemediationEvaluationResponse:
    try:
        res = service.evaluate_remediation(
            tenant_id=context.tenant_id,
            incident_id=incident_id,
            proposal_id=proposal_id,
            user_id=context.user_id,
        )
    except IncidentNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Incident '{incident_id}' not found.",
        )
    except RemediationNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Remediation proposal '{proposal_id}' not found for incident '{incident_id}'.",
        )
    return RemediationEvaluationResponse(
        proposal_id=res.proposal_id,
        incident_id=res.incident_id,
        tenant_id=res.tenant_id,
        status=res.status.value if hasattr(res.status, "value") else str(res.status),
        eligible=res.eligible,
        task_id=res.task_id,
        risk_level=res.risk_level,
        requires_approval=res.requires_approval,
        approval_id=res.approval_id,
        rejection_reason=res.rejection_reason,
        actions=res.actions,
        message=res.message,
    )


@app.get(
    "/api/v1/incidents/{incident_id}/remediations",
    response_model=RemediationListResponse,
    tags=["remediation"],
    summary="List remediation proposals for an incident",
    description="Returns all remediation proposals generated for an incident and their execution state.",
)
def list_incident_remediations(
    incident_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_remediation_service),
) -> RemediationListResponse:
    try:
        proposals = service.list_remediations_for_incident(
            tenant_id=context.tenant_id,
            incident_id=incident_id,
        )
    except IncidentNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Incident '{incident_id}' not found.",
        )
    return RemediationListResponse(
        items=[_to_remediation_response(p) for p in proposals],
        total=len(proposals),
    )


def _to_recovery_observation_response(obs: RecoveryObservation) -> RecoveryObservationResponse:
    return RecoveryObservationResponse(
        observation_id=obs.observation_id,
        incident_id=obs.incident_id,
        tenant_id=obs.tenant_id,
        proposal_id=obs.proposal_id,
        task_id=obs.task_id,
        status=obs.status.value,
        attempt_number=obs.attempt_number,
        max_attempts=obs.max_attempts,
        observation_window_seconds=obs.observation_window_seconds,
        cooldown_seconds=obs.cooldown_seconds,
        started_at=obs.started_at.isoformat(),
        deadline=obs.deadline.isoformat(),
        cooldown_deadline=obs.cooldown_deadline.isoformat() if obs.cooldown_deadline else None,
        recurrence_fingerprint=obs.recurrence_fingerprint,
        expected_recovery_signals=obs.expected_recovery_signals,
        post_remediation_evidence=obs.post_remediation_evidence,
        last_evaluated_at=obs.last_evaluated_at.isoformat() if obs.last_evaluated_at else None,
        evaluation_summary=obs.evaluation_summary,
        recovered_at=obs.last_evaluated_at.isoformat() if obs.status.value == "recovered" and obs.last_evaluated_at else None,
        escalated_at=obs.last_evaluated_at.isoformat() if obs.status.value == "escalated" and obs.last_evaluated_at else None,
        escalation_reason=obs.escalation_reason,
        metadata=obs.metadata,
    )


@app.get(
    "/api/v1/incidents/{incident_id}/recovery",
    response_model=RecoveryObservationResponse,
    tags=["recovery"],
    summary="Get incident post-remediation recovery observation state",
    description="Returns the active or historical recovery observation state, including observation window, signals, and attempts.",
)
def get_incident_recovery(
    incident_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_self_healing_service),
) -> RecoveryObservationResponse:
    obs = service.get_observation(
        tenant_id=context.tenant_id,
        incident_id=incident_id,
    )
    if not obs:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"No recovery observation found for incident '{incident_id}'.",
        )
    return _to_recovery_observation_response(obs)


@app.post(
    "/api/v1/incidents/{incident_id}/recovery/evaluate",
    response_model=RecoveryEvaluationResultResponse,
    tags=["recovery"],
    summary="Evaluate post-remediation recovery telemetry for an incident",
    description="Runs deterministic recovery evaluation on fresh post-remediation telemetry without LLM guesswork.",
)
def evaluate_incident_recovery(
    incident_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_self_healing_service),
) -> RecoveryEvaluationResultResponse:
    try:
        obs, eval_result = service.evaluate_incident_recovery(
            tenant_id=context.tenant_id,
            incident_id=incident_id,
        )
    except IncidentNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Incident '{incident_id}' not found.",
        )
    except ValueError as exc:
        if "not found" in str(exc).lower():
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=str(exc),
            )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        )

    obs_resp = _to_recovery_observation_response(obs)
    return RecoveryEvaluationResultResponse(
        status=eval_result.status.value,
        sustained=eval_result.is_recovered,
        remaining_observation_seconds=eval_result.remaining_seconds,
        signals_verified=eval_result.signals_verified,
        signals_failing=eval_result.signals_failed,
        recurrence_detected=eval_result.is_recurrence,
        failure_reasons=eval_result.signals_failed,
        message=eval_result.summary,
        attempt_number=obs.attempt_number,
        max_attempts=obs.max_attempts,
        escalated=eval_result.is_escalated,
        observation=obs_resp,
    )


@app.get(
    "/api/v1/incidents/{incident_id}/escalation",
    response_model=EscalationStatusResponse,
    tags=["recovery"],
    summary="Get incident escalation state",
    description="Returns whether an incident has been escalated due to repeated remediation failures or threshold exhaustion.",
)
def get_incident_escalation(
    incident_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_self_healing_service),
) -> EscalationStatusResponse:
    try:
        esc_data = service.get_escalation_status(
            tenant_id=context.tenant_id,
            incident_id=incident_id,
        )
    except IncidentNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Incident '{incident_id}' not found.",
        )
    return EscalationStatusResponse(**esc_data)


# ------------------------------------------------------------------------------
# M4 Phase 2 — Incident Memory & Learning APIs
# ------------------------------------------------------------------------------

def _to_timeline_entry_response(entry) -> TimelineEntryResponse:
    return TimelineEntryResponse(
        timeline_id=entry.timeline_id,
        incident_id=entry.incident_id,
        tenant_id=entry.tenant_id,
        event_type=entry.event_type.value if hasattr(entry.event_type, "value") else str(entry.event_type),
        source=entry.source,
        timestamp=entry.timestamp.isoformat() if hasattr(entry.timestamp, "isoformat") else str(entry.timestamp),
        correlation_id=entry.correlation_id,
        causation_id=entry.causation_id,
        task_id=entry.task_id,
        proposal_id=entry.proposal_id,
        rca_analysis_id=entry.rca_analysis_id,
        payload=entry.payload or {},
        created_at=entry.created_at.isoformat() if hasattr(entry.created_at, "isoformat") else str(entry.created_at),
    )


def _to_evidence_snapshot_response(snapshot) -> IncidentEvidenceSnapshotResponse:
    return IncidentEvidenceSnapshotResponse(
        snapshot_id=snapshot.snapshot_id,
        incident_id=snapshot.incident_id,
        tenant_id=snapshot.tenant_id,
        fingerprint=snapshot.fingerprint,
        item_count=snapshot.item_count,
        evidence_items=[
            EvidenceSnapshotItemResponse(
                event_id=item.event_id,
                event_type=item.event_type,
                source=item.source,
                timestamp=item.timestamp.isoformat() if hasattr(item.timestamp, "isoformat") else str(item.timestamp),
                summary=item.summary,
                relevance_score=item.relevance_score,
                role=item.role,
                fingerprint=item.fingerprint,
            )
            for item in snapshot.evidence_items
        ],
        created_at=snapshot.created_at.isoformat() if hasattr(snapshot.created_at, "isoformat") else str(snapshot.created_at),
    )


def _to_remediation_outcome_response(rec) -> RemediationOutcomeResponse:
    return RemediationOutcomeResponse(
        outcome_id=rec.outcome_id,
        tenant_id=rec.tenant_id,
        incident_id=rec.incident_id,
        proposal_id=rec.proposal_id,
        rca_analysis_id=rec.rca_analysis_id,
        action_type=rec.action_type,
        target_service=rec.target_service,
        target_workload=rec.target_workload,
        target_environment=rec.target_environment,
        target_namespace=rec.target_namespace,
        target_cluster_id=rec.target_cluster_id,
        risk_level=rec.risk_level,
        policy_status=rec.policy_status,
        requires_approval=rec.requires_approval,
        approval_status=rec.approval_status,
        simulation_passed=rec.simulation_passed,
        task_id=rec.task_id,
        execution_status=rec.execution_status,
        verification_status=rec.verification_status,
        rollback_occurred=rec.rollback_occurred,
        final_outcome=rec.final_outcome,
        recovery_duration_seconds=rec.recovery_duration_seconds,
        created_at=rec.created_at.isoformat() if hasattr(rec.created_at, "isoformat") else str(rec.created_at),
        updated_at=rec.updated_at.isoformat() if hasattr(rec.updated_at, "isoformat") else str(rec.updated_at),
    )


def _to_post_incident_learning_response(rec) -> PostIncidentLearningResponse:
    return PostIncidentLearningResponse(
        learning_id=rec.learning_id,
        tenant_id=rec.tenant_id,
        incident_id=rec.incident_id,
        incident_signature=rec.incident_signature,
        signature_summary=rec.signature_summary,
        environment=rec.environment,
        cluster_id=rec.cluster_id,
        namespace=rec.namespace,
        service=rec.service,
        workload=rec.workload,
        fault_category=rec.fault_category,
        symptoms=rec.symptoms or [],
        evidence_summary=rec.evidence_summary or [],
        root_cause_summary=rec.root_cause_summary,
        contributing_factors=rec.contributing_factors or [],
        successful_remediations=rec.successful_remediations or [],
        unsuccessful_remediations=rec.unsuccessful_remediations or [],
        final_remediation_outcome=rec.final_remediation_outcome,
        verification_result=rec.verification_result,
        rollback_required=rec.rollback_required,
        recovery_duration_seconds=rec.recovery_duration_seconds,
        operator_interventions=rec.operator_interventions or [],
        lessons_learned=rec.lessons_learned or [],
        prevention_recommendations=rec.prevention_recommendations or [],
        is_recurrence=rec.is_recurrence,
        recurrence_count=rec.recurrence_count,
        created_at=rec.created_at.isoformat() if hasattr(rec.created_at, "isoformat") else str(rec.created_at),
        updated_at=rec.updated_at.isoformat() if hasattr(rec.updated_at, "isoformat") else str(rec.updated_at),
    )


def _to_similar_match_response(m) -> SimilarIncidentMatchResponse:
    return SimilarIncidentMatchResponse(
        incident_id=m.incident_id,
        tenant_id=m.tenant_id,
        incident_signature=m.incident_signature,
        similarity_score=m.similarity_score,
        reasons=[
            SimilarityReasonResponse(
                dimension=r.dimension,
                description=r.description,
                weight=r.weight,
            )
            for r in m.reasons
        ],
        title=m.title,
        environment=m.environment,
        service=m.service,
        workload=m.workload,
        fault_category=m.fault_category,
        root_cause_summary=m.root_cause_summary,
        successful_action=m.successful_action,
        outcome=m.outcome,
        recovery_duration_seconds=m.recovery_duration_seconds,
        resolved_at=m.resolved_at.isoformat() if hasattr(m.resolved_at, "isoformat") and m.resolved_at else (str(m.resolved_at) if m.resolved_at else None),
        is_probable_recurrence=m.is_probable_recurrence,
    )


def _to_operator_feedback_response(fb) -> OperatorFeedbackResponse:
    return OperatorFeedbackResponse(
        feedback_id=fb.feedback_id,
        tenant_id=fb.tenant_id,
        incident_id=fb.incident_id,
        user_id=fb.user_id,
        feedback_type=fb.feedback_type,
        root_cause_accurate=fb.root_cause_accurate,
        remediation_effective=fb.remediation_effective,
        corrected_root_cause=fb.corrected_root_cause,
        corrected_fault_category=fb.corrected_fault_category,
        lesson=fb.lesson,
        comments=fb.comments,
        created_at=fb.created_at.isoformat() if hasattr(fb.created_at, "isoformat") else str(fb.created_at),
    )


@app.get(
    "/api/v1/incidents/{incident_id}/timeline",
    response_model=IncidentTimelineResponse,
    tags=["incidents", "memory"],
    summary="Get structured incident timeline",
    description="Returns the chronological, audit-grade incident timeline scoped strictly to caller tenant.",
)
def get_incident_timeline(
    incident_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    timeline_service=Depends(get_incident_timeline_service),
    correlation_service=Depends(get_correlation_service),
) -> IncidentTimelineResponse:
    incident = correlation_service.get_incident(incident_id, tenant_id=context.tenant_id)
    if not incident:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Incident '{incident_id}' not found.",
        )
    entries = timeline_service.get_timeline(tenant_id=context.tenant_id, incident_id=incident_id)
    return IncidentTimelineResponse(
        incident_id=incident_id,
        items=[_to_timeline_entry_response(e) for e in entries],
        total=len(entries),
    )


@app.get(
    "/api/v1/incidents/{incident_id}/evidence",
    response_model=IncidentEvidenceSnapshotResponse,
    tags=["incidents", "memory"],
    summary="Get durable incident evidence snapshot",
    description="Returns normalized, deduplicated, and fingerprinted evidence snapshot for the incident.",
)
def get_incident_evidence_snapshot(
    incident_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    evidence_service=Depends(get_evidence_snapshot_service),
    correlation_service=Depends(get_correlation_service),
) -> IncidentEvidenceSnapshotResponse:
    incident = correlation_service.get_incident(incident_id, tenant_id=context.tenant_id)
    if not incident:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Incident '{incident_id}' not found.",
        )
    snapshot = evidence_service.get_snapshot(tenant_id=context.tenant_id, incident_id=incident_id)
    if not snapshot:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Evidence snapshot for incident '{incident_id}' not found.",
        )
    return _to_evidence_snapshot_response(snapshot)


@app.get(
    "/api/v1/incidents/{incident_id}/learning",
    response_model=PostIncidentLearningResponse,
    tags=["incidents", "memory"],
    summary="Get finalized post-incident learning record",
    description="Returns the structured post-incident learning record, including root cause, lessons learned, and recurrence indicators.",
)
def get_incident_learning(
    incident_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    learning_service=Depends(get_post_incident_learning_service),
    correlation_service=Depends(get_correlation_service),
) -> PostIncidentLearningResponse:
    incident = correlation_service.get_incident(incident_id, tenant_id=context.tenant_id)
    if not incident:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Incident '{incident_id}' not found.",
        )
    record = learning_service.get_learning_record(tenant_id=context.tenant_id, incident_id=incident_id)
    if not record:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Post-incident learning record for incident '{incident_id}' not found.",
        )
    return _to_post_incident_learning_response(record)


@app.get(
    "/api/v1/incidents/{incident_id}/history",
    response_model=IncidentHistoryResponse,
    tags=["incidents", "memory"],
    summary="Get incident diagnostic and remediation history",
    description="Retrieves versioned RCA diagnoses, remediation outcomes across risk/policy/approval/execution/verification, and timeline summary.",
)
def get_incident_history(
    incident_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    rca_service=Depends(get_rca_service),
    outcome_service=Depends(get_remediation_outcome_service),
    timeline_service=Depends(get_incident_timeline_service),
    correlation_service=Depends(get_correlation_service),
) -> IncidentHistoryResponse:
    incident = correlation_service.get_incident(incident_id, tenant_id=context.tenant_id)
    if not incident:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Incident '{incident_id}' not found.",
        )
    analyses = rca_service.list_analyses(tenant_id=context.tenant_id, incident_id=incident_id)
    rca_dicts = [_to_rca_response(a).model_dump() for a in analyses]
    outcomes = outcome_service.list_outcomes_for_incident(tenant_id=context.tenant_id, incident_id=incident_id)
    outcome_resps = [_to_remediation_outcome_response(o) for o in outcomes]
    timeline = timeline_service.get_timeline(tenant_id=context.tenant_id, incident_id=incident_id)
    timeline_summary = [
        {
            "event_type": e.event_type.value if hasattr(e.event_type, "value") else str(e.event_type),
            "timestamp": e.timestamp.isoformat() if hasattr(e.timestamp, "isoformat") else str(e.timestamp),
            "source": e.source,
        }
        for e in timeline
    ]
    return IncidentHistoryResponse(
        incident_id=incident_id,
        rca_analyses=rca_dicts,
        remediation_outcomes=outcome_resps,
        timeline_summary=timeline_summary,
    )


@app.get(
    "/api/v1/incidents/{incident_id}/similar",
    response_model=SimilarIncidentsResponse,
    tags=["incidents", "memory"],
    summary="Find historically similar incidents",
    description="Performs deterministic structured similarity search against past learning records using stable attributes.",
)
def get_similar_incidents(
    incident_id: str,
    limit: int = Query(default=5, ge=1, le=50),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    learning_service=Depends(get_post_incident_learning_service),
    correlation_service=Depends(get_correlation_service),
) -> SimilarIncidentsResponse:
    incident = correlation_service.get_incident(incident_id, tenant_id=context.tenant_id)
    if not incident:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Incident '{incident_id}' not found.",
        )
    symptoms = []
    if hasattr(incident, "evidence") and incident.evidence:
        for ev in incident.evidence:
            if hasattr(ev, "event_type"):
                symptoms.append(str(ev.event_type))
            if hasattr(ev, "message") and ev.message:
                symptoms.append(ev.message[:100])

    matches = learning_service.find_similar_incidents(
        tenant_id=context.tenant_id,
        environment=incident.environment,
        service=getattr(incident, "service", None),
        workload=getattr(incident, "workload", None),
        namespace=getattr(incident, "namespace", None),
        symptoms=symptoms,
        current_incident_id=incident.incident_id,
        limit=limit,
    )
    is_probable_recurrence = any(m.is_probable_recurrence for m in matches)
    return SimilarIncidentsResponse(
        incident_id=incident_id,
        matches=[_to_similar_match_response(m) for m in matches],
        is_probable_recurrence=is_probable_recurrence,
        total_matches=len(matches),
    )


@app.post(
    "/api/v1/incidents/{incident_id}/feedback",
    response_model=OperatorFeedbackResponse,
    tags=["incidents", "memory"],
    summary="Submit structured operator feedback for an incident",
    description="Submits auditable operator feedback (confirming/rejecting root cause, effectiveness of remediation, lessons). Never directly executes actions.",
    status_code=status.HTTP_201_CREATED,
)
def submit_incident_feedback(
    incident_id: str,
    feedback: OperatorFeedbackRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    learning_service=Depends(get_post_incident_learning_service),
    correlation_service=Depends(get_correlation_service),
) -> OperatorFeedbackResponse:
    incident = correlation_service.get_incident(incident_id, tenant_id=context.tenant_id)
    if not incident:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Incident '{incident_id}' not found.",
        )
    saved = learning_service.record_operator_feedback(
        tenant_id=context.tenant_id,
        incident_id=incident_id,
        user_id=context.user_id or "operator",
        feedback_type=feedback.feedback_type,
        root_cause_accurate=feedback.root_cause_accurate,
        remediation_effective=feedback.remediation_effective,
        corrected_root_cause=feedback.corrected_root_cause,
        corrected_fault_category=feedback.corrected_fault_category,
        lesson=feedback.lesson,
        comments=feedback.comments,
        metadata=feedback.metadata,
    )
    return _to_operator_feedback_response(saved)



# ------------------------------------------------------------------------------
# Cluster Registry APIs (M3 Phase 1)
# ------------------------------------------------------------------------------

def _to_cluster_response(cluster: Cluster) -> ClusterResponse:
    return ClusterResponse(
        cluster_id=cluster.cluster_id,
        tenant_id=cluster.tenant_id,
        name=cluster.name,
        provider=cluster.provider,
        environment=cluster.environment,
        region=cluster.region,
        endpoint_ref=cluster.endpoint_ref,
        namespace_policy=cluster.namespace_policy,
        enabled=cluster.enabled,
        health_status=cluster.health_status.value if hasattr(cluster.health_status, "value") else str(cluster.health_status),
        is_default=cluster.is_default,
        created_at=cluster.created_at.isoformat() if hasattr(cluster.created_at, "isoformat") else str(cluster.created_at),
        updated_at=cluster.updated_at.isoformat() if hasattr(cluster.updated_at, "isoformat") else str(cluster.updated_at),
    )


@app.get(
    "/api/v1/clusters",
    response_model=ClusterListResponse,
    tags=["clusters"],
    summary="List clusters for authenticated tenant",
    description="Returns all registered Kubernetes clusters scoped to the authenticated tenant. Never exposes secrets or kubeconfig.",
)
def list_clusters(
    environment: str | None = Query(None, description="Optional environment filter"),
    enabled_only: bool = Query(False, description="Filter to enabled clusters only"),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    cluster_repo=Depends(get_cluster_repository),
) -> ClusterListResponse:
    clusters = cluster_repo.list_for_tenant(
        tenant_id=context.tenant_id,
        environment=environment,
        enabled_only=enabled_only,
    )
    items = [_to_cluster_response(c) for c in clusters]
    return ClusterListResponse(items=items, total=len(items))


def _to_health_snapshot_response(snapshot: ClusterHealthSnapshot) -> ClusterHealthSnapshotResponse:
    cap = snapshot.capacity_summary
    return ClusterHealthSnapshotResponse(
        snapshot_id=snapshot.snapshot_id,
        cluster_id=snapshot.cluster_id,
        tenant_id=snapshot.tenant_id,
        provider=snapshot.provider,
        environment=snapshot.environment,
        region=snapshot.region,
        timestamp=snapshot.timestamp.isoformat() if hasattr(snapshot.timestamp, "isoformat") else str(snapshot.timestamp),
        health_status=str(snapshot.health_status),
        api_latency_ms=snapshot.api_latency_ms,
        availability=snapshot.availability,
        capacity_summary=CapacitySummaryResponse(
            status=str(cap.status),
            allocatable_cpu=cap.allocatable_cpu,
            allocatable_memory=cap.allocatable_memory,
            allocatable_pods=cap.allocatable_pods,
            capacity_score=cap.capacity_score,
            notes=cap.notes,
        ),
        active_incident_count=snapshot.active_incident_count,
        active_critical_incident_count=snapshot.active_critical_incident_count,
        recent_failure_count=snapshot.recent_failure_count,
        recent_recovery_count=snapshot.recent_recovery_count,
        error_rate=snapshot.error_rate,
        workload_health_summary=snapshot.workload_health_summary,
        reason_codes=snapshot.reason_codes,
        message=snapshot.message,
        metadata=snapshot.metadata,
    )


@app.get(
    "/api/v1/clusters/health",
    response_model=ClusterHealthListResponse,
    tags=["clusters", "health"],
    summary="List cluster health snapshots for authenticated tenant",
    description="Returns current health evaluations for all authorized clusters for the tenant. Never exposes secrets.",
)
def list_clusters_health(
    environment: str | None = Query(None, description="Optional environment filter"),
    evaluate: bool = Query(True, description="Evaluate live health check if no recent snapshot exists"),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    cluster_repo=Depends(get_cluster_repository),
    health_repo=Depends(get_cluster_health_repository),
    health_collector=Depends(get_cluster_health_collector),
) -> ClusterHealthListResponse:
    clusters = cluster_repo.list_for_tenant(
        tenant_id=context.tenant_id,
        environment=environment,
    )
    items = []
    for c in clusters:
        snapshot = health_repo.get_latest(tenant_id=context.tenant_id, cluster_id=c.cluster_id)
        if snapshot is None and evaluate:
            snapshot = health_collector.evaluate_cluster(c)
        if snapshot is not None:
            items.append(_to_health_snapshot_response(snapshot))

    return ClusterHealthListResponse(items=items, total=len(items))


@app.get(
    "/api/v1/clusters/{cluster_id}",
    response_model=ClusterResponse,
    tags=["clusters"],
    summary="Get cluster details for authenticated tenant",
    description="Returns details of a cluster scoped to the authenticated tenant. Never exposes secrets or raw credentials.",
)
def get_cluster(
    cluster_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    cluster_repo=Depends(get_cluster_repository),
) -> ClusterResponse:
    cluster = cluster_repo.get(
        cluster_id=cluster_id,
        tenant_id=context.tenant_id,
    )
    if cluster is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Cluster '{cluster_id}' not found for tenant '{context.tenant_id}'.",
        )
    return _to_cluster_response(cluster)


@app.post(
    "/api/v1/clusters",
    response_model=ClusterResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["clusters"],
    summary="Register a new cluster for authenticated tenant",
    description="Administrative endpoint to register a new Kubernetes cluster. Credential references only.",
)
def register_cluster(
    req: ClusterRegisterRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    cluster_repo=Depends(get_cluster_repository),
) -> ClusterResponse:
    try:
        cluster = Cluster(
            tenant_id=context.tenant_id,
            name=req.name,
            provider=req.provider,
            environment=req.environment,
            region=req.region,
            endpoint_ref=req.endpoint_ref,
            credential_ref=req.credential_ref,
            namespace_policy=req.namespace_policy,
            is_default=req.is_default,
        )
        saved = cluster_repo.register(cluster)
        return _to_cluster_response(saved)
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        )


@app.patch(
    "/api/v1/clusters/{cluster_id}/enable",
    response_model=ClusterResponse,
    tags=["clusters"],
    summary="Enable a cluster",
)
def enable_cluster(
    cluster_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    cluster_repo=Depends(get_cluster_repository),
) -> ClusterResponse:
    try:
        updated = cluster_repo.set_enabled(
            cluster_id=cluster_id,
            enabled=True,
            tenant_id=context.tenant_id,
        )
        return _to_cluster_response(updated)
    except ClusterNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Cluster '{cluster_id}' not found for tenant '{context.tenant_id}'.",
        )


@app.patch(
    "/api/v1/clusters/{cluster_id}/disable",
    response_model=ClusterResponse,
    tags=["clusters"],
    summary="Disable a cluster",
)
def disable_cluster(
    cluster_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    cluster_repo=Depends(get_cluster_repository),
) -> ClusterResponse:
    try:
        updated = cluster_repo.set_enabled(
            cluster_id=cluster_id,
            enabled=False,
            tenant_id=context.tenant_id,
        )
        return _to_cluster_response(updated)
    except ClusterNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Cluster '{cluster_id}' not found for tenant '{context.tenant_id}'.",
        )


def _to_routing_decision_response(decision: RoutingDecision) -> RoutingDecisionResponse:
    candidates_resp = [
        RoutingCandidateResponse(
            cluster_id=c.cluster_id,
            tenant_id=c.tenant_id,
            environment=c.environment,
            region=c.region,
            provider=c.provider,
            health_status=str(c.health_status),
            capacity_score=c.capacity_score,
            latency_score=c.latency_score,
            reliability_score=c.reliability_score,
            policy_eligible=c.policy_eligible,
            incident_penalty=c.incident_penalty,
            availability=c.availability,
            composite_score=c.composite_score,
            reason_codes=c.reason_codes,
            eligible=c.eligible,
            exclusion_reason=c.exclusion_reason,
        )
        for c in decision.candidates
    ]
    return RoutingDecisionResponse(
        decision_id=decision.decision_id,
        tenant_id=decision.tenant_id,
        requested_environment=decision.requested_environment,
        status=str(decision.status),
        selected_cluster_id=decision.selected_cluster_id,
        candidate_cluster_ids=decision.candidate_cluster_ids,
        decision_reasons=decision.decision_reasons,
        decision_timestamp=decision.decision_timestamp.isoformat() if hasattr(decision.decision_timestamp, "isoformat") else str(decision.decision_timestamp),
        policy_constraints=decision.policy_constraints,
        candidates=candidates_resp,
        metadata=decision.metadata,
    )


# =========================================================================
# M3 PHASE 3A: CLUSTER HEALTH & DETERMINISTIC ROUTING APIS
# =========================================================================


@app.get(
    "/api/v1/clusters/{cluster_id}/health",
    tags=["clusters", "health"],
    summary="Get cluster health snapshot or historical timeline",
    description="Returns latest health snapshot or historical timeline for a specific cluster scoped to the authenticated tenant.",
)
def get_cluster_health(
    cluster_id: str,
    history: bool = Query(False, description="Whether to return historical snapshots"),
    limit: int = Query(20, ge=1, le=100, description="Max history snapshots to return"),
    evaluate: bool = Query(True, description="Evaluate live health check if no recent snapshot exists"),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    cluster_repo=Depends(get_cluster_repository),
    health_repo=Depends(get_cluster_health_repository),
    health_collector=Depends(get_cluster_health_collector),
):
    cluster = cluster_repo.get(
        cluster_id=cluster_id,
        tenant_id=context.tenant_id,
    )
    if cluster is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Cluster '{cluster_id}' not found for tenant '{context.tenant_id}'.",
        )

    if history:
        snapshots = health_repo.get_history(
            tenant_id=context.tenant_id,
            cluster_id=cluster_id,
            limit=limit,
        )
        items = [_to_health_snapshot_response(s) for s in snapshots]
        return ClusterHealthListResponse(items=items, total=len(items))
    else:
        snapshot = health_repo.get_latest(tenant_id=context.tenant_id, cluster_id=cluster_id)
        if snapshot is None and evaluate:
            snapshot = health_collector.evaluate_cluster(cluster)
        if snapshot is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"No health evaluation found for cluster '{cluster_id}'.",
            )
        return _to_health_snapshot_response(snapshot)


@app.post(
    "/api/v1/routing/evaluate",
    response_model=RoutingDecisionResponse,
    tags=["routing"],
    summary="Evaluate deterministic cluster routing recommendation",
    description=(
        "Produces a deterministic, transparent routing recommendation across authorized clusters. "
        "Strictly tenant-scoped. Does NOT execute Kubernetes operations, alter infrastructure, or call LLMs."
    ),
)
def evaluate_routing(
    req: RoutingEvaluationRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    routing_engine=Depends(get_routing_engine),
) -> RoutingDecisionResponse:
    try:
        domain_req = DomainRoutingRequest(
            tenant_id=context.tenant_id,
            environment=req.environment,
            region=req.preferred_region,
            required_capabilities=req.required_capabilities,
            task_id=req.task_ref,
            policy_constraints={
                "namespace": req.namespace,
                "workload": req.workload,
            }
            if (req.namespace or req.workload)
            else {},
        )
        decision = routing_engine.evaluate_routing(domain_req, persist=True)
        return _to_routing_decision_response(decision)
    except (NoEligibleClusterError, AmbiguousRoutingError) as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=str(exc),
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        )


# ---------------------------------------------------------------------------
# M3 PHASE 3B: GOVERNED CROSS-CLUSTER WORKLOAD FAILOVER ENDPOINTS
# ---------------------------------------------------------------------------


def _to_failover_proposal_response(p: WorkloadFailoverProposal) -> WorkloadFailoverProposalResponse:
    return WorkloadFailoverProposalResponse(
        proposal_id=p.proposal_id,
        tenant_id=p.tenant_id,
        source_cluster_id=p.source_cluster_id,
        target_cluster_id=p.target_cluster_id,
        source_environment=p.source_environment,
        target_environment=p.target_environment,
        target_provider=p.target_provider,
        namespace=p.namespace,
        workload_name=p.workload_name,
        workload_kind=p.workload_kind,
        workload_identity=p.workload_identity.model_dump(mode="json"),
        reason_codes=p.reason_codes,
        triggering_incident_id=p.triggering_incident_id,
        routing_decision_id=p.routing_decision_id,
        reversibility=p.reversibility,
        requires_approval=p.requires_approval,
        status=p.status.value,
        task_id=p.task_id,
        rejection_reason=p.rejection_reason,
        created_at=p.created_at.isoformat(),
        updated_at=p.updated_at.isoformat(),
    )


@app.post(
    "/api/v1/failover/propose",
    response_model=WorkloadFailoverProposalResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["failover"],
    summary="Create a governed cross-cluster workload failover proposal",
    description=(
        "Synthesizes a locked WorkloadFailoverProposal from a deterministic RoutingDecision. "
        "Strictly enforces tenant isolation, stateless boundaries, and loop protection."
    ),
)
def propose_workload_failover(
    req: FailoverProposeRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    remediation_svc=Depends(get_remediation_service),
) -> WorkloadFailoverProposalResponse:
    try:
        identity = WorkloadIdentity(
            name=req.workload.name,
            namespace=req.workload.namespace,
            kind=req.workload.kind,
            container_image=req.workload.container_image,
            image_tag=req.workload.image_tag,
            replicas=req.workload.replicas,
            has_persistent_storage=req.workload.has_persistent_storage,
            cpu_request=req.workload.cpu_request,
            memory_request=req.workload.memory_request,
        )
        proposal = remediation_svc.create_failover_proposal(
            tenant_id=context.tenant_id,
            source_cluster_id=req.source_cluster_id,
            workload_identity=identity,
            routing_decision_id=req.routing_decision_id,
            triggering_incident_id=req.triggering_incident_id,
            reason_codes=req.reason_codes,
            user_id=context.user_id,
        )
        return _to_failover_proposal_response(proposal)
    except (StatelessBoundaryViolationError, FailoverCooldownActiveError) as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=str(exc),
        )
    except (TenantMismatchError, FailoverTargetLockError) as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=str(exc),
        )
    except (FailoverClusterIneligibleError, RemediationValidationError) as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        )


@app.get(
    "/api/v1/failover/{proposal_id}",
    response_model=WorkloadFailoverProposalResponse,
    tags=["failover"],
    summary="Get a workload failover proposal by ID",
)
def get_workload_failover_proposal(
    proposal_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    remediation_svc=Depends(get_remediation_service),
) -> WorkloadFailoverProposalResponse:
    proposal = remediation_svc.get_failover_proposal(context.tenant_id, proposal_id)
    if not proposal:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Failover proposal '{proposal_id}' not found for tenant '{context.tenant_id}'.",
        )
    return _to_failover_proposal_response(proposal)


@app.get(
    "/api/v1/failover",
    response_model=FailoverProposalListResponse,
    tags=["failover"],
    summary="List workload failover proposals for a tenant",
)
def list_workload_failover_proposals(
    limit: int = Query(default=50, ge=1, le=100),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    remediation_svc=Depends(get_remediation_service),
) -> FailoverProposalListResponse:
    proposals = remediation_svc.list_failover_proposals(context.tenant_id, limit=limit)
    return FailoverProposalListResponse(
        items=[_to_failover_proposal_response(p) for p in proposals],
        total=len(proposals),
    )


@app.post(
    "/api/v1/failover/{proposal_id}/evaluate",
    response_model=FailoverEvaluateResponse,
    tags=["failover"],
    summary="Evaluate a workload failover proposal through the M1 control plane",
    description=(
        "Translates a locked failover proposal into a typed IntentSchema and processes it "
        "through the full deterministic M1 governance pipeline: Planner -> Risk -> Policy -> "
        "Approval -> Simulation -> Execution -> Verification."
    ),
)
def evaluate_workload_failover(
    proposal_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    remediation_svc=Depends(get_remediation_service),
) -> FailoverEvaluateResponse:
    try:
        res = remediation_svc.evaluate_failover(
            tenant_id=context.tenant_id,
            proposal_id=proposal_id,
            user_id=context.user_id,
        )
        return FailoverEvaluateResponse(
            proposal_id=res.proposal_id,
            tenant_id=res.tenant_id,
            status=res.status.value,
            source_cluster_id=res.source_cluster_id,
            target_cluster_id=res.target_cluster_id,
            eligible=res.eligible,
            task_id=res.task_id,
            risk_level=res.risk_level,
            requires_approval=res.requires_approval,
            approval_id=res.approval_id,
            rejection_reason=res.rejection_reason,
            actions=res.actions,
            message=res.message,
        )
    except FailoverProposalNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        )
    except (TenantMismatchError, FailoverTargetLockError) as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=str(exc),
        )
    except (StatelessBoundaryViolationError, FailoverCooldownActiveError) as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=str(exc),
        )
    except (FailoverClusterIneligibleError, RemediationValidationError) as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        )


# ---------------------------------------------------------------------------
# M3 Phase 4 — Control Loop Helpers
# ---------------------------------------------------------------------------


def _enqueue_control_loop_event(op_event: Any, *, tenant_id: str) -> None:
    """
    Capability 24: Connect M2 observability ingress to the control loop.

    When a new operational event is ingested, enqueue an OPERATIONAL_EVENT_RECEIVED
    control-loop event.  This triggers the autonomous SRE pipeline without requiring
    a human to manually initiate correlation/RCA/remediation.

    Security: only the event_id is included in the payload (no credentials).
    """
    try:
        from jarvis.control_loop.events import ControlLoopEvent, ControlLoopEventType
        from jarvis.control_loop.queue import PostgresOperationalWorkQueue

        event_id = op_event.event_id if hasattr(op_event, "event_id") else str(op_event)
        severity = (
            op_event.severity.value
            if hasattr(op_event, "severity") and hasattr(op_event.severity, "value")
            else str(getattr(op_event, "severity", "unknown"))
        )

        cl_event = ControlLoopEvent(
            tenant_id=tenant_id,
            event_type=ControlLoopEventType.OPERATIONAL_EVENT_RECEIVED,
            aggregate_id=event_id,
            payload={
                "operational_event_id": event_id,
                "severity": severity,
                "source": str(getattr(op_event, "source", "unknown")),
            },
        )
        queue = PostgresOperationalWorkQueue()
        queue.enqueue(cl_event)
    except Exception as exc:
        import logging as _log
        _log.getLogger("jarvis.control_loop").warning(
            "Failed to enqueue control-loop event for op_event %s: %s",
            getattr(op_event, "event_id", "?"), exc,
        )


# ---------------------------------------------------------------------------
# M3 Phase 4 / M4 Phase 1 — Control Loop API Endpoints
# ---------------------------------------------------------------------------


@app.get(
    "/api/v1/control-loop/status",
    tags=["control-loop"],
    summary="Control loop worker status and metrics",
    description=(
        "Returns worker metrics for the continuous SRE control loop. "
        "Includes event counts, processing latency, percentiles, queue depth, "
        "and worker health. Tenant-scoped for queue depth queries."
    ),
)
def get_control_loop_status(
    context: AuthenticatedContext = Depends(get_authenticated_context),
) -> dict:
    try:
        from jarvis.control_loop.metrics import metrics as cl_metrics
        from jarvis.control_loop.queue import PostgresOperationalWorkQueue
        queue = PostgresOperationalWorkQueue()
        queue_stats = queue.get_queue_stats(tenant_id=context.tenant_id)
        snapshot = cl_metrics.snapshot(
            queue_depth=queue_stats.get("counts_by_status", {}),
            queue_oldest_age_seconds=queue_stats.get("oldest_event_age_seconds", 0.0),
        )
        snapshot["queue_stats"] = queue_stats
        return snapshot
    except Exception as exc:
        return {
            "error": "Control loop status unavailable",
            "detail": str(exc)[:200],
        }


@app.get(
    "/api/v1/control-loop/workers",
    tags=["control-loop"],
    summary="Worker health and operational status",
    description=(
        "Returns health metadata for all active control-loop workers (Capability 14). "
        "Exposes worker IDs, heartbeat timestamps, state, event counts, and lease status. "
        "Credentials and sensitive payloads are strictly prohibited."
    ),
)
def list_control_loop_workers(
    context: AuthenticatedContext = Depends(get_authenticated_context),
) -> list[dict]:
    try:
        from jarvis.control_loop.health import worker_registry
        workers = worker_registry.list_health()
        return [
            w for w in workers
            if w.get("tenant_id") in {"ALL", context.tenant_id}
        ]
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Worker health unavailable: {str(exc)[:200]}",
        ) from exc


@app.get(
    "/api/v1/control-loop/slos",
    tags=["control-loop"],
    summary="Control-loop service level objectives and latency report",
    description=(
        "Returns measured control-loop latencies contrasting SLO targets against "
        "observed percentiles (p50, p95, p99) across all 10 stages (Capability 11)."
    ),
)
def get_control_loop_slos(
    context: AuthenticatedContext = Depends(get_authenticated_context),
) -> dict:
    try:
        from jarvis.control_loop.slo import slo_tracker
        return slo_tracker.snapshot()
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"SLO report unavailable: {str(exc)[:200]}",
        ) from exc


@app.get(
    "/api/v1/control-loop/queue-stats",
    tags=["control-loop"],
    summary="Queue backpressure and depth diagnostics",
    description=(
        "Returns queue depth, ready events, processing count, oldest event age, "
        "and backpressure status (Capability 7). Tenant-scoped."
    ),
)
def get_queue_stats(
    context: AuthenticatedContext = Depends(get_authenticated_context),
) -> dict:
    try:
        from jarvis.control_loop.queue import PostgresOperationalWorkQueue
        queue = PostgresOperationalWorkQueue()
        return queue.get_queue_stats(tenant_id=context.tenant_id)
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Queue stats unavailable: {str(exc)[:200]}",
        ) from exc


@app.get(
    "/api/v1/control-loop/stuck-work",
    tags=["control-loop"],
    summary="Stuck and stalled work diagnostics",
    description=(
        "Returns operational events exceeding configured processing limits or "
        "holding expired leases without heartbeat (Capability 13). Tenant-scoped."
    ),
)
def get_stuck_work(
    threshold_seconds: int = Query(default=300, ge=10, le=3600),
    context: AuthenticatedContext = Depends(get_authenticated_context),
) -> list[dict]:
    try:
        from jarvis.control_loop.queue import PostgresOperationalWorkQueue
        queue = PostgresOperationalWorkQueue()
        return queue.get_stuck_work(
            tenant_id=context.tenant_id,
            threshold_seconds=threshold_seconds,
        )
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Stuck work diagnostics unavailable: {str(exc)[:200]}",
        ) from exc


@app.get(
    "/api/v1/control-loop/events",
    tags=["control-loop"],
    summary="List control loop events for the tenant",
    description=(
        "Lists recent control-loop events for the authenticated tenant. "
        "Shows the autonomous progression through the SRE pipeline stages. "
        "Payload fields containing sensitive data are never included."
    ),
)
def list_control_loop_events(
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    context: AuthenticatedContext = Depends(get_authenticated_context),
) -> list[dict]:
    try:
        from jarvis.control_loop.queue import PostgresOperationalWorkQueue
        queue = PostgresOperationalWorkQueue()
        events = queue.list_all(
            tenant_id=context.tenant_id,
            limit=limit,
            offset=offset,
        )
        return [
            {
                "event_id": e.event_id,
                "event_type": str(e.event_type),
                "aggregate_id": e.aggregate_id,
                "correlation_id": e.correlation_id,
                "status": str(e.status),
                "retry_count": e.retry_count,
                "timestamp": e.timestamp.isoformat(),
                "created_at": e.created_at.isoformat(),
                # Payload is included but credential-scanned at enqueue time
                "payload": e.payload,
            }
            for e in events
        ]
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Control loop events unavailable: {str(exc)[:200]}",
        ) from exc


@app.get(
    "/api/v1/control-loop/dead-letters",
    tags=["control-loop"],
    summary="List dead-lettered control loop events",
    description=(
        "Lists events that have exceeded the maximum retry attempts and been "
        "dead-lettered.  Dead-lettered events require operator investigation. "
        "They can be requeued via the admin API (future capability). "
        "Tenant-scoped — a tenant can only see their own dead-lettered events."
    ),
)
def list_dead_letter_events(
    limit: int = Query(default=50, ge=1, le=200),
    context: AuthenticatedContext = Depends(get_authenticated_context),
) -> list[dict]:
    try:
        from jarvis.control_loop.queue import PostgresOperationalWorkQueue
        queue = PostgresOperationalWorkQueue()
        events = queue.list_dead_letters(
            tenant_id=context.tenant_id,
            limit=limit,
        )
        return [
            {
                "event_id": e.event_id,
                "event_type": str(e.event_type),
                "aggregate_id": e.aggregate_id,
                "correlation_id": e.correlation_id,
                "retry_count": e.retry_count,
                "last_error": e.last_error,
                "timestamp": e.timestamp.isoformat(),
                "created_at": e.created_at.isoformat(),
                "payload": e.payload,
            }
            for e in events
        ]
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Dead-letter events unavailable: {str(exc)[:200]}",
        ) from exc


@app.post(
    "/api/v1/control-loop/dead-letters/{event_id}/requeue",
    tags=["control-loop"],
    summary="Authorized requeue of a dead-letter event",
    description=(
        "Requeues a dead-lettered event for processing (Capability 16). "
        "Requires explicit operator authorization. Preserves lineage and audit chain."
    ),
)
def requeue_dead_letter_event(
    event_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
) -> dict:
    try:
        from jarvis.control_loop.queue import PostgresOperationalWorkQueue
        queue = PostgresOperationalWorkQueue()
        caller = getattr(context, "user_id", "operator")
        requeued = queue.requeue_dead_letter(
            event_id,
            tenant_id=context.tenant_id,
            authorized_by=caller,
        )
        return {
            "event_id": requeued.event_id,
            "status": str(requeued.status),
            "retry_count": requeued.retry_count,
            "processing_attempt": requeued.processing_attempt,
            "tenant_id": requeued.tenant_id,
            "message": "Event successfully requeued for processing",
        }
    except PermissionError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=str(exc),
        ) from exc
    except KeyError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        ) from exc
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Requeue failed: {str(exc)[:200]}",
        ) from exc


@app.post(
    "/api/v1/control-loop/events/inject",
    tags=["control-loop"],
    summary="[TEST/ADMIN] Inject a control-loop event",
    description=(
        "Admin/test-only endpoint for injecting control-loop events. "
        "Requires explicit test authorization header X-Jarvis-Test-Admin. "
        "NOT for production use — event source cannot elevate its own privileges."
    ),
    status_code=status.HTTP_201_CREATED,
)
def inject_control_loop_event(
    body: dict,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    x_jarvis_test_admin: str | None = None,
) -> dict:
    """Test/admin injection endpoint.  Validates admin header before accepting."""
    import os as _os
    # Only allow in non-production environments or with explicit admin token
    env = _os.environ.get("JARVIS_ENV", "production")
    admin_token = _os.environ.get("JARVIS_TEST_ADMIN_TOKEN", "")
    provided_header = body.get("_admin_token", x_jarvis_test_admin or "")

    if env == "production" and (not admin_token or provided_header != admin_token):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Control loop event injection is not permitted in production without admin authorization.",
        )

    try:
        from jarvis.control_loop.events import ControlLoopEvent, ControlLoopEventType
        from jarvis.control_loop.queue import PostgresOperationalWorkQueue

        event_type_str = body.get("event_type", "OPERATIONAL_EVENT_RECEIVED")
        event_type = ControlLoopEventType(event_type_str)
        payload = {k: v for k, v in body.get("payload", {}).items() if k != "_admin_token"}

        cl_event = ControlLoopEvent(
            tenant_id=context.tenant_id,
            event_type=event_type,
            aggregate_id=body.get("aggregate_id", "injected"),
            payload=payload,
        )
        queue = PostgresOperationalWorkQueue()
        enqueued = queue.enqueue(cl_event)
        return {
            "event_id": enqueued.event_id,
            "event_type": str(enqueued.event_type),
            "status": str(enqueued.status),
            "tenant_id": enqueued.tenant_id,
        }
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc)[:500],
        ) from exc


# ===========================================================================
# M4 Phase 3 — Health Intelligence APIs
# ===========================================================================


def _get_health_service():
    """Lazy singleton for HealthIntelligenceService."""
    from jarvis.health.service import HealthIntelligenceService
    return HealthIntelligenceService()


@app.get(
    "/api/v1/health-intelligence/scans",
    tags=["health-intelligence"],
    summary="List recent health scan results for a tenant",
)
def list_health_scans(
    cluster_id: str | None = None,
    limit: int = 20,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Return metadata for recent health scan cycles for the authenticated tenant.

    Each scan record includes status, duration, total findings, and critical
    finding count.  Individual findings are queried via separate endpoints.

    Security: tenant_id is enforced — cross-tenant access is rejected.
    """
    tenant_id = context.tenant_id
    try:
        svc = _get_health_service()
        scans = svc.get_recent_scans(tenant_id, cluster_id=cluster_id, limit=max(1, min(limit, 100)))
        return {"scans": scans, "count": len(scans), "tenant_id": tenant_id}
    except Exception as exc:
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(exc)[:500]) from exc


@app.get(
    "/api/v1/health-intelligence/workload-scores",
    tags=["health-intelligence"],
    summary="Query workload health scores for a tenant",
)
def get_workload_health_scores(
    cluster_id: str | None = None,
    namespace: str | None = None,
    workload_name: str | None = None,
    limit: int = 50,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Return workload health scores observed during recent scan cycles.

    Scores are in [0.0, 1.0]: 1.0 = fully healthy, 0.0 = completely unavailable.
    Each row includes contributing factors explaining score penalties.

    Security: results are strictly scoped to the authenticated tenant.
    """
    tenant_id = context.tenant_id
    try:
        svc = _get_health_service()
        scores = svc.get_workload_scores(
            tenant_id,
            cluster_id=cluster_id,
            namespace=namespace,
            workload_name=workload_name,
            limit=max(1, min(limit, 200)),
        )
        return {"scores": scores, "count": len(scores), "tenant_id": tenant_id}
    except Exception as exc:
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(exc)[:500]) from exc


@app.get(
    "/api/v1/health-intelligence/findings",
    tags=["health-intelligence"],
    summary="Query health findings (anomalies, crashes, resource pressure)",
)
def get_health_findings(
    cluster_id: str | None = None,
    namespace: str | None = None,
    severity: str | None = None,
    kind: str | None = None,
    limit: int = 100,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Return health findings produced by health intelligence scans.

    Findings include workload anomalies (CrashLoop, OOMKilled, degraded
    availability), node-not-ready, and resource/capacity pressure.

    Filtering by severity ('critical', 'error', 'warning') and kind
    (e.g. 'pod_crash_loop', 'workload_unavailable') is supported.

    Security: results are strictly scoped to the authenticated tenant.
    """
    tenant_id = context.tenant_id
    try:
        svc = _get_health_service()
        findings = svc.get_health_findings(
            tenant_id,
            cluster_id=cluster_id,
            namespace=namespace,
            severity=severity,
            kind=kind,
            limit=max(1, min(limit, 500)),
        )
        return {"findings": findings, "count": len(findings), "tenant_id": tenant_id}
    except Exception as exc:
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(exc)[:500]) from exc


@app.get(
    "/api/v1/health-intelligence/drift",
    tags=["health-intelligence"],
    summary="Query drift findings (desired-vs-observed state divergence)",
)
def get_drift_findings(
    cluster_id: str | None = None,
    namespace: str | None = None,
    severity: str | None = None,
    drift_kind: str | None = None,
    limit: int = 100,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Return drift findings detected during health intelligence scans.

    Drift findings capture divergence between Kubernetes desired-state (spec)
    and observed-state (status).  Examples: replica drift, image drift,
    resource limit drift, config/label drift.

    Filtering by severity ('critical', 'high', 'medium', 'low') and
    drift_kind (e.g. 'replica_drift', 'image_drift') is supported.

    Security: results are strictly scoped to the authenticated tenant.
    """
    tenant_id = context.tenant_id
    try:
        svc = _get_health_service()
        findings = svc.get_drift_findings(
            tenant_id,
            cluster_id=cluster_id,
            namespace=namespace,
            severity=severity,
            drift_kind=drift_kind,
            limit=max(1, min(limit, 500)),
        )
        return {"drift_findings": findings, "count": len(findings), "tenant_id": tenant_id}
    except Exception as exc:
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(exc)[:500]) from exc


@app.get(
    "/api/v1/health-intelligence/capacity",
    tags=["health-intelligence"],
    summary="Query cluster capacity headroom snapshots",
)
def get_capacity_headroom(
    cluster_id: str | None = None,
    limit: int = 20,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Return cluster capacity headroom snapshots.

    Headroom data shows remaining schedulable CPU cores and memory bytes
    available for new workloads, along with ready/total node counts.

    is_low_headroom=true indicates headroom has fallen below the configured
    threshold and a LOW_CAPACITY_HEADROOM health finding was produced.

    Security: results are strictly scoped to the authenticated tenant.
    """
    tenant_id = context.tenant_id
    try:
        svc = _get_health_service()
        headroom = svc.get_capacity_headroom(
            tenant_id, cluster_id=cluster_id, limit=max(1, min(limit, 100))
        )
        return {"headroom": headroom, "count": len(headroom), "tenant_id": tenant_id}
    except Exception as exc:
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(exc)[:500]) from exc


@app.post(
    "/api/v1/health-intelligence/scan",
    tags=["health-intelligence"],
    summary="Trigger an on-demand health intelligence scan",
    status_code=status.HTTP_202_ACCEPTED,
)
def trigger_health_scan(
    cluster_id: str = "minikube",
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Enqueue a HEALTH_SCAN_REQUESTED event to trigger an on-demand health scan.

    The scan runs asynchronously via the ControlLoopWorker.  Results appear
    in /api/v1/health-intelligence/scans once the worker has processed the event.

    The scan is OBSERVATION ONLY.  No infrastructure mutations are triggered
    by this endpoint.  Critical findings may propagate to the incident pipeline
    via the existing ControlLoopWorker handlers.

    Security:
    - tenant_id is enforced
    - scan runs within existing worker safety boundaries
    - No credentials or kubeconfig are returned
    """
    tenant_id = context.tenant_id
    try:
        from jarvis.control_loop.events import ControlLoopEvent, ControlLoopEventType
        from jarvis.control_loop.queue import PostgresOperationalWorkQueue

        event = ControlLoopEvent(
            tenant_id=tenant_id,
            event_type=ControlLoopEventType.HEALTH_SCAN_REQUESTED,
            aggregate_id=cluster_id,
            payload={"cluster_id": cluster_id, "requested_by": "api"},
        )
        queue = PostgresOperationalWorkQueue()
        enqueued = queue.enqueue(event)
        return {
            "message": "Health scan enqueued",
            "event_id": enqueued.event_id,
            "cluster_id": cluster_id,
            "tenant_id": tenant_id,
            "status": "PENDING",
        }
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(exc)[:500],
        ) from exc


# ===========================================================================
# M5 Phase 1 — Engineering Context Graph & Change Intelligence APIs
# ===========================================================================


@app.get(
    "/api/v1/engineering-context/resources",
    tags=["engineering-context"],
    summary="List engineering context resources for a tenant",
)
def list_context_resources(
    node_type: str | None = None,
    namespace: str | None = None,
    cluster_id: str | None = None,
    limit: int = 100,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    List structured engineering context resource nodes for the authenticated tenant.
    Security: strictly tenant-isolated.
    """
    tenant_id = context.tenant_id
    try:
        from jarvis.domain.graph import NodeType

        repo = get_context_graph_repository()
        typed_nt = NodeType(node_type) if node_type else None
        nodes = repo.list_nodes(
            tenant_id=tenant_id,
            node_type=typed_nt,
            namespace=namespace,
            cluster_id=cluster_id,
            limit=max(1, min(limit, 200)),
        )
        return {
            "nodes": [
                {
                    "node_id": n.node_id,
                    "tenant_id": n.tenant_id,
                    "node_type": n.node_type.value,
                    "external_id": n.external_id,
                    "name": n.name,
                    "namespace": n.namespace,
                    "cluster_id": n.cluster_id,
                    "environment": n.environment,
                    "labels": n.labels,
                    "properties": n.properties,
                    "observed_at": n.observed_at.isoformat(),
                    "is_active": n.is_active,
                }
                for n in nodes
            ],
            "count": len(nodes),
            "tenant_id": tenant_id,
        }
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(exc)[:500]
        ) from exc


@app.get(
    "/api/v1/engineering-context/resources/{resource_id}",
    tags=["engineering-context"],
    summary="Get single engineering context resource",
)
def get_context_resource(
    resource_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Retrieve details for a single context resource node by node_id or external_id.
    """
    tenant_id = context.tenant_id
    repo = get_context_graph_repository()
    node = repo.get_node(tenant_id, resource_id)
    if not node:
        # Try external_id lookup across nodes
        nodes = repo.list_nodes(tenant_id=tenant_id, limit=200)
        matched = [n for n in nodes if n.external_id == resource_id or n.name == resource_id]
        if matched:
            node = matched[0]

    if not node:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Resource '{resource_id}' not found for tenant '{tenant_id}'.",
        )

    return {
        "node_id": node.node_id,
        "tenant_id": node.tenant_id,
        "node_type": node.node_type.value,
        "external_id": node.external_id,
        "name": node.name,
        "namespace": node.namespace,
        "cluster_id": node.cluster_id,
        "environment": node.environment,
        "labels": node.labels,
        "properties": node.properties,
        "observed_at": node.observed_at.isoformat(),
        "is_active": node.is_active,
    }


@app.get(
    "/api/v1/engineering-context/dependencies/{resource_id}",
    tags=["engineering-context"],
    summary="Get upstream dependencies and downstream dependents for a resource",
)
def get_context_dependencies(
    resource_id: str,
    max_depth: int = 5,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Traverse deterministic topology relationships to return upstream and downstream dependencies.
    """
    tenant_id = context.tenant_id
    svc = get_engineering_context_service()
    repo = get_context_graph_repository()

    node = repo.get_node(tenant_id, resource_id)
    if not node:
        nodes = repo.list_nodes(tenant_id=tenant_id, limit=200)
        matched = [n for n in nodes if n.external_id == resource_id or n.name == resource_id]
        if matched:
            node = matched[0]

    if not node:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Resource '{resource_id}' not found for tenant '{tenant_id}'.",
        )

    upstream = svc.traversal.get_upstream_dependencies(
        tenant_id, node.node_id, max_depth=max(1, min(max_depth, 10))
    )
    downstream = svc.traversal.get_downstream_dependents(
        tenant_id, node.node_id, max_depth=max(1, min(max_depth, 10))
    )

    return {
        "resource_id": node.node_id,
        "external_id": node.external_id,
        "name": node.name,
        "tenant_id": tenant_id,
        "upstream_dependencies": [
            {
                "node_id": n.node_id,
                "name": n.name,
                "node_type": n.node_type.value,
                "depth": depth,
                "relationship": rel,
            }
            for n, depth, rel in upstream
        ],
        "downstream_dependents": [
            {
                "node_id": n.node_id,
                "name": n.name,
                "node_type": n.node_type.value,
                "depth": depth,
                "relationship": rel,
            }
            for n, depth, rel in downstream
        ],
    }


@app.get(
    "/api/v1/engineering-context/impact/{resource_id}",
    tags=["engineering-context"],
    summary="Get advisory blast-radius and impact analysis",
)
def get_context_impact(
    resource_id: str,
    max_depth: int = 5,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Calculate advisory blast-radius classification and potentially affected resources.
    ADVISORY ONLY: Does not authorize or approve execution. RiskEngine remains authoritative.
    """
    tenant_id = context.tenant_id
    svc = get_engineering_context_service()
    repo = get_context_graph_repository()

    node = repo.get_node(tenant_id, resource_id)
    if not node:
        nodes = repo.list_nodes(tenant_id=tenant_id, limit=200)
        matched = [n for n in nodes if n.external_id == resource_id or n.name == resource_id]
        if matched:
            node = matched[0]

    if not node:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Resource '{resource_id}' not found for tenant '{tenant_id}'.",
        )

    impact = svc.blast_analyzer.analyze_impact(
        tenant_id, node.node_id, max_depth=max(1, min(max_depth, 10))
    )

    return {
        "analysis_id": impact.analysis_id,
        "tenant_id": impact.tenant_id,
        "subject_node_id": impact.subject_node_id,
        "subject_type": impact.subject_type.value,
        "blast_radius_classification": impact.blast_radius_classification.value,
        "directly_affected_node_ids": impact.directly_affected_node_ids,
        "transitively_affected_node_ids": impact.transitively_affected_node_ids,
        "affected_namespaces": impact.affected_namespaces,
        "affected_clusters": impact.affected_clusters,
        "total_potentially_affected": impact.total_potentially_affected,
        "max_dependency_depth": impact.max_dependency_depth,
        "topology_complete": impact.topology_complete,
        "analysis_notes": impact.analysis_notes,
        "analyzed_at": impact.analyzed_at.isoformat(),
    }


@app.get(
    "/api/v1/engineering-context/changes",
    tags=["engineering-context"],
    summary="List recent engineering changes for a tenant",
)
def list_context_changes(
    workload_name: str | None = None,
    limit: int = 50,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    List deterministic change records observed from deployments, tasks, failover, etc.
    """
    tenant_id = context.tenant_id
    repo = get_context_graph_repository()
    changes = repo.list_changes(
        tenant_id=tenant_id,
        workload_name=workload_name,
        limit=max(1, min(limit, 200)),
    )
    return {
        "changes": [
            {
                "change_id": c.change_id,
                "tenant_id": c.tenant_id,
                "change_kind": c.change_kind.value,
                "source_type": c.source_type.value,
                "source_id": c.source_id,
                "target_resource_id": c.target_resource_id,
                "workload_name": c.workload_name,
                "namespace": c.namespace,
                "cluster_id": c.cluster_id,
                "description": c.description,
                "previous_value": c.previous_value,
                "new_value": c.new_value,
                "image_digest": c.image_digest,
                "changed_at": c.changed_at.isoformat(),
            }
            for c in changes
        ],
        "count": len(changes),
        "tenant_id": tenant_id,
    }


@app.get(
    "/api/v1/engineering-context/changes/{change_id}",
    tags=["engineering-context"],
    summary="Get single engineering change record",
)
def get_context_change(
    change_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Get details of a specific change record by change_id.
    """
    tenant_id = context.tenant_id
    repo = get_context_graph_repository()
    change = repo.get_change(tenant_id, change_id)
    if not change:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Change '{change_id}' not found for tenant '{tenant_id}'.",
        )
    return {
        "change_id": change.change_id,
        "tenant_id": change.tenant_id,
        "change_kind": change.change_kind.value,
        "source_type": change.source_type.value,
        "source_id": change.source_id,
        "target_resource_id": change.target_resource_id,
        "workload_name": change.workload_name,
        "namespace": change.namespace,
        "cluster_id": change.cluster_id,
        "description": change.description,
        "previous_value": change.previous_value,
        "new_value": change.new_value,
        "image_digest": change.image_digest,
        "changed_at": change.changed_at.isoformat(),
    }


@app.get(
    "/api/v1/engineering-context/workloads/{workload_id}",
    tags=["engineering-context"],
    summary="Assemble engineering context for a workload",
)
def get_workload_engineering_context(
    workload_id: str,
    namespace: str = "default",
    cluster_id: str = "primary",
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Assemble multi-source engineering context for a workload, composing topology,
    recent changes, health findings, incidents, and historical remediation learning.
    """
    tenant_id = context.tenant_id
    svc = get_engineering_context_service()
    ctx = svc.assemble_workload_context(
        tenant_id=tenant_id,
        workload_name=workload_id,
        namespace=namespace,
        cluster_id=cluster_id,
    )
    return {
        "context_id": ctx.context_id,
        "tenant_id": ctx.tenant_id,
        "subject_node_id": ctx.subject_node_id,
        "subject_type": ctx.subject_type.value if ctx.subject_type else None,
        "subject_external_id": ctx.subject_external_id,
        "resource_name": ctx.resource_name,
        "namespace": ctx.namespace,
        "cluster_id": ctx.cluster_id,
        "workload_name": ctx.workload_name,
        "related_service_ids": ctx.related_service_ids,
        "dependency_node_ids": ctx.dependency_node_ids,
        "recent_change_ids": ctx.recent_change_ids,
        "current_health_finding_ids": ctx.current_health_finding_ids,
        "current_drift_finding_ids": ctx.current_drift_finding_ids,
        "related_incident_ids": ctx.related_incident_ids,
        "learning_record_ids": ctx.learning_record_ids,
        "impact_analysis": {
            "blast_radius_classification": ctx.impact_analysis.blast_radius_classification.value,
            "total_potentially_affected": ctx.impact_analysis.total_potentially_affected,
            "affected_namespaces": ctx.impact_analysis.affected_namespaces,
            "analysis_notes": ctx.impact_analysis.analysis_notes,
        }
        if ctx.impact_analysis
        else None,
        "temporal_correlations": [
            {
                "change_id": tc.change_id,
                "observation_id": tc.observation_id,
                "observation_type": tc.observation_type.value,
                "time_delta_seconds": tc.time_delta_seconds,
                "shared_resources": tc.shared_resources,
                "description": tc.description,
            }
            for tc in ctx.temporal_correlations
        ],
        "topology_completeness": ctx.topology_completeness,
        "context_notes": ctx.context_notes,
        "assembled_at": ctx.assembled_at.isoformat(),
    }


@app.get(
    "/api/v1/engineering-context/incidents/{incident_id}",
    tags=["engineering-context"],
    summary="Assemble engineering context for an incident",
)
def get_incident_engineering_context(
    incident_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Assemble multi-source engineering context for an incident, linking target workload,
    temporal changes, and relevant evidence references.
    """
    tenant_id = context.tenant_id
    svc = get_engineering_context_service()
    ctx = svc.assemble_incident_context(tenant_id, incident_id)
    if not ctx:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Incident '{incident_id}' not found for tenant '{tenant_id}'.",
        )

    return {
        "context_id": ctx.context_id,
        "tenant_id": ctx.tenant_id,
        "subject_node_id": ctx.subject_node_id,
        "subject_type": ctx.subject_type.value if ctx.subject_type else None,
        "subject_external_id": ctx.subject_external_id,
        "resource_name": ctx.resource_name,
        "namespace": ctx.namespace,
        "cluster_id": ctx.cluster_id,
        "workload_name": ctx.workload_name,
        "related_service_ids": ctx.related_service_ids,
        "dependency_node_ids": ctx.dependency_node_ids,
        "recent_change_ids": ctx.recent_change_ids,
        "current_health_finding_ids": ctx.current_health_finding_ids,
        "current_drift_finding_ids": ctx.current_drift_finding_ids,
        "related_incident_ids": ctx.related_incident_ids,
        "learning_record_ids": ctx.learning_record_ids,
        "impact_analysis": {
            "blast_radius_classification": ctx.impact_analysis.blast_radius_classification.value,
            "total_potentially_affected": ctx.impact_analysis.total_potentially_affected,
            "affected_namespaces": ctx.impact_analysis.affected_namespaces,
            "analysis_notes": ctx.impact_analysis.analysis_notes,
        }
        if ctx.impact_analysis
        else None,
        "temporal_correlations": [
            {
                "change_id": tc.change_id,
                "observation_id": tc.observation_id,
                "observation_type": tc.observation_type.value,
                "time_delta_seconds": tc.time_delta_seconds,
                "shared_resources": tc.shared_resources,
                "description": tc.description,
            }
            for tc in ctx.temporal_correlations
        ],
        "topology_completeness": ctx.topology_completeness,
        "context_notes": ctx.context_notes,
        "assembled_at": ctx.assembled_at.isoformat(),
    }


@app.post(
    "/api/v1/engineering-context/sync",
    tags=["engineering-context"],
    summary="Synchronize engineering context from observed Kubernetes state",
)
def sync_engineering_context(
    request: EngineeringContextSyncRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Populate or update graph topology nodes and edges deterministically from observed cluster state.
    OBSERVATION ONLY: Never mutates cluster or executes shell commands.
    """
    tenant_id = context.tenant_id
    svc = get_engineering_context_service()
    res = svc.sync_from_kubernetes_observations(
        tenant_id=tenant_id,
        cluster_id=request.cluster_id,
        cluster_name=request.cluster_name,
        environment=request.environment,
        workloads=request.workloads,
    )
    return {
        "message": "Engineering context synchronized",
        "tenant_id": tenant_id,
        "cluster_id": request.cluster_id,
        **res,
    }


@app.get(
    "/api/v1/engineering-context/safety/{workload_id}",
    tags=["engineering-context"],
    summary="Assemble dependency-aware safety context for a workload",
)
def get_workload_dependency_safety_context(
    workload_id: str,
    namespace: str = "default",
    cluster_id: str = "primary",
    environment: str = "production",
    task_id: str | None = None,
    action_id: str | None = None,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Assemble deterministic DependencySafetyContext for a workload.
    Exposes facts, critical paths, upstream/downstream health, blast radius,
    and verification constraints for the existing M1 safety pipeline.
    """
    tenant_id = context.tenant_id
    analyzer = get_dependency_safety_analyzer()
    safety_ctx = analyzer.build_safety_context(
        tenant_id=tenant_id,
        target_workload=workload_id,
        namespace=namespace,
        cluster_id=cluster_id,
        task_id=task_id,
        action_id=action_id,
        environment=environment,
    )
    return safety_ctx.model_dump(mode="json")


@app.post(
    "/api/v1/engineering-context/safety/verify",
    tags=["engineering-context"],
    summary="Verify dependency health and absence of unexpected degradation post-execution",
)
def verify_workload_dependencies(
    request: DependencyVerificationRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Evaluate post-execution health of target workload, upstream dependencies,
    and downstream dependents to detect unexpected degradation.
    """
    tenant_id = context.tenant_id
    evaluator = get_self_healing_service()._evaluator
    analyzer = get_dependency_safety_analyzer()
    safety_ctx = analyzer.build_safety_context(
        tenant_id=tenant_id,
        target_workload=request.workload_name,
        namespace=request.namespace,
    )
    result = evaluator.verify_dependencies(
        tenant_id=tenant_id,
        target_workload=request.workload_name,
        namespace=request.namespace,
        dependency_context=safety_ctx,
        action_id=request.action_id,
        correlation_id=request.correlation_id,
    )
    return result.model_dump(mode="json")


# ---------------------------------------------------------------------------
# M5 Phase 4 — Cross-Environment Change Impact & Engineering Reasoning APIs
# ---------------------------------------------------------------------------


@app.get(
    "/api/v1/engineering-context/change-lineage/{workload_name}",
    tags=["engineering-context"],
    summary="Detect artifact and change promotion lineage across environments",
)
def get_change_lineage(
    workload_name: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Deterministically detect sequential change and promotion lineage for a workload
    across development, staging, and production environments.
    """
    service = get_cross_environment_intelligence_service()
    lineages = service.detect_lineage(
        tenant_id=context.tenant_id,
        workload_name=workload_name,
    )
    return [l.model_dump(mode="json") for l in lineages]


@app.get(
    "/api/v1/engineering-context/cross-environment-impact/{change_id}",
    tags=["engineering-context"],
    summary="Advisory impact forecast of promoting an upstream change to target environment",
)
def get_cross_environment_impact(
    change_id: str,
    target_environment: str = "production",
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Assemble deterministic advisory forecast for prospective promotion of a change
    to a downstream environment (default: production).
    """
    service = get_cross_environment_intelligence_service()
    forecast = service.forecast_change_impact(
        tenant_id=context.tenant_id,
        source_change_id=change_id,
        target_environment=target_environment,
    )
    return forecast.model_dump(mode="json")


@app.get(
    "/api/v1/engineering-context/environment-drift",
    tags=["engineering-context"],
    summary="Detect image, replica, and configuration drift between environments",
)
def get_environment_drift(
    workload_name: str,
    source_env: str = "staging",
    target_env: str = "production",
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Compare configuration and version divergence between two environments
    for a given workload (e.g. staging vs production).
    """
    service = get_cross_environment_intelligence_service()
    drift = service.detect_environment_drift(
        tenant_id=context.tenant_id,
        workload_name=workload_name,
        source_env=source_env,
        target_env=target_env,
    )
    return drift.model_dump(mode="json")


@app.get(
    "/api/v1/engineering-context/change-correlations",
    tags=["engineering-context"],
    summary="Correlate upstream changes with an observation (incident or finding)",
)
def get_change_correlations(
    observation_id: str,
    workload_name: str,
    observation_type: str = "incident",
    target_environment: str = "production",
    time_window_seconds: float = 86400.0,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Compute deterministic temporal correlations between upstream environment changes
    and an observation in the target environment. Never asserts causality.
    """
    service = get_cross_environment_intelligence_service()
    corrs = service.correlate_cross_environment_events(
        tenant_id=context.tenant_id,
        observation_id=observation_id,
        observation_type=observation_type,
        observation_time=datetime.now(timezone.utc),
        target_workload=workload_name,
        target_environment=target_environment,
        time_window_seconds=time_window_seconds,
    )
    return [c.model_dump(mode="json") for c in corrs]


@app.get(
    "/api/v1/engineering-context/promotion-history/{workload_name}",
    tags=["engineering-context"],
    summary="Retrieve verified promotion history for a workload",
)
def get_promotion_history(
    workload_name: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Filter and return confirmed promotion records across environments for a workload.
    """
    service = get_cross_environment_intelligence_service()
    lineages = service.detect_lineage(
        tenant_id=context.tenant_id,
        workload_name=workload_name,
    )
    promotions = [l for l in lineages if l.is_promotion]
    return [p.model_dump(mode="json") for p in promotions]


@app.get(
    "/api/v1/engineering-context/cross-environment/{workload_name}",
    tags=["engineering-context"],
    summary="Retrieve unified cross-environment context for a workload",
)
def get_unified_cross_environment_context(
    workload_name: str,
    incident_id: str | None = None,
    change_id: str | None = None,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Assemble complete composite cross-environment intelligence package for a workload.
    """
    service = get_cross_environment_intelligence_service()
    comp_context = service.build_cross_environment_context(
        tenant_id=context.tenant_id,
        target_workload=workload_name,
        incident_id=incident_id,
        change_id=change_id,
    )
    return comp_context.model_dump(mode="json")


# ---------------------------------------------------------------------------
# M5 Phase 5 — Pre-Change Engineering Intelligence Endpoints
# ---------------------------------------------------------------------------


def _assessment_to_response(assessment: PreChangeAssessment) -> PreChangeAssessmentResponse:
    prov_tier_str = (
        assessment.artifact_provenance.provenance_tier.value
        if hasattr(assessment.artifact_provenance.provenance_tier, "value")
        else str(assessment.artifact_provenance.provenance_tier)
    )
    overall_concern_str = (
        assessment.risk_forecast.overall_concern.value
        if hasattr(assessment.risk_forecast.overall_concern, "value")
        else str(assessment.risk_forecast.overall_concern)
    )
    blast_radius_str = (
        assessment.predicted_impact.blast_radius_classification.value
        if hasattr(assessment.predicted_impact.blast_radius_classification, "value")
        else str(assessment.predicted_impact.blast_radius_classification)
    )
    status_str = (
        assessment.status.value
        if hasattr(assessment.status, "value")
        else str(assessment.status)
    )

    concern_map = {
        "INFORMATIONAL": 0.0,
        "LOW_CONCERN": 0.25,
        "MODERATE_CONCERN": 0.50,
        "ELEVATED_CONCERN": 0.75,
        "CRITICAL_CONCERN": 1.0,
    }
    c_score = getattr(assessment.risk_forecast, "concern_score", None)
    if c_score is None:
        c_score = concern_map.get(overall_concern_str, 0.0)

    p_driver = getattr(assessment.risk_forecast, "primary_risk_driver", None)
    if p_driver is None and assessment.risk_forecast.risk_factors:
        p_driver = assessment.risk_forecast.risk_factors[0].category

    return PreChangeAssessmentResponse(
        assessment_id=assessment.assessment_id,
        tenant_id=assessment.tenant_id,
        task_id=assessment.task_id,
        action_id=assessment.action_id,
        intent_reference=assessment.intent_reference,
        workload=assessment.workload_name,
        workload_name=assessment.workload_name,
        environment=assessment.target_environment,
        target_environment=assessment.target_environment,
        target_namespace=assessment.target_namespace,
        target_cluster=assessment.target_cluster,
        action_type=assessment.action_type,
        artifact_provenance=assessment.artifact_provenance.model_dump(mode="json"),
        digest_status=prov_tier_str,
        forecast_concern=overall_concern_str,
        concern_score=float(c_score),
        risk_factors=[rf.model_dump(mode="json") for rf in assessment.risk_forecast.risk_factors],
        confidence=assessment.risk_forecast.confidence,
        primary_risk_driver=p_driver,
        authoritative_m1_plan_risk=assessment.authoritative_m1_plan_risk,
        authoritative_risk_label="Authoritative M1 Plan Risk",
        predicted_impact=assessment.predicted_impact.model_dump(mode="json"),
        blast_radius=blast_radius_str,
        dependencies=[d if isinstance(d, dict) else {"name": str(d)} for d in assessment.predicted_impact.upstream_dependencies],
        historical_patterns=[hp.model_dump(mode="json") for hp in assessment.historical_patterns],
        evidence=[ev.model_dump(mode="json") for ev in assessment.evidence_items],
        simulation_context=assessment.simulation_context.model_dump(mode="json"),
        uncertainty=list(assessment.uncertainty),
        is_unknown=assessment.is_unknown,
        is_stale=assessment.is_stale,
        status=status_str,
        schema_version=assessment.schema_version,
        advisory_disclaimer=assessment.advisory_disclaimer,
        created_at=assessment.created_at.isoformat(),
        completed_at=assessment.completed_at.isoformat() if assessment.completed_at else None,
    )


@app.get(
    "/api/v1/pre-change/assessments",
    response_model=PreChangeAssessmentListResponse,
    tags=["pre-change"],
    summary="List persisted pre-change engineering assessments",
)
def list_pre_change_assessments(
    workload: str | None = None,
    workload_name: str | None = None,
    task_id: str | None = None,
    action_id: str | None = None,
    target_environment: str | None = None,
    status: str | None = None,
    limit: int = 50,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    List persisted pre-change assessments strictly scoped to authenticated tenant.
    Supports bounded filtering by workload, task_id, action_id, target_environment, and status.
    """
    repo = get_pre_change_repository()
    target_workload = workload_name or workload
    assessments = repo.list_assessments(
        tenant_id=context.tenant_id,
        workload_name=target_workload,
        task_id=task_id,
        action_id=action_id,
        target_environment=target_environment,
        status=status,
        limit=limit,
    )
    return PreChangeAssessmentListResponse(
        assessments=[_assessment_to_response(a) for a in assessments],
        count=len(assessments),
        tenant_id=context.tenant_id,
    )


@app.get(
    "/api/v1/pre-change/assessments/{assessment_id}",
    response_model=PreChangeAssessmentResponse,
    tags=["pre-change"],
    summary="Retrieve single pre-change engineering assessment",
)
def get_pre_change_assessment(
    assessment_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Retrieve one pre-change engineering assessment by ID strictly scoped to authenticated tenant.
    Cross-tenant IDs return 404 (authorization-safe).
    """
    repo = get_pre_change_repository()
    assessment = repo.get_assessment(
        tenant_id=context.tenant_id,
        assessment_id=assessment_id,
    )
    if assessment is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Pre-change assessment not found",
        )
    return _assessment_to_response(assessment)


@app.post(
    "/api/v1/pre-change/evaluate",
    response_model=PreChangeAssessmentResponse,
    tags=["pre-change"],
    summary="Evaluate deterministic pre-change engineering intelligence for a planned change",
)
def evaluate_pre_change(
    payload: PreChangeEvaluateRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Run deterministic pre-change assessment for a planned action using PreChangeAssessmentService.
    Optionally evaluates authoritative M1 plan risk via M1 RiskEngine.
    Strictly tenant-scoped, advisory only, zero mutations.
    """
    service = get_pre_change_assessment_service()

    authoritative_risk = None
    if payload.evaluate_authoritative_risk:
        try:
            from jarvis.domain.actions import DeploymentAction
            from jarvis.domain.intent import IntentSchema
            from jarvis.risk.engine import RiskEngine

            intent = IntentSchema(
                request_id=f"req-{uuid4().hex[:6]}",
                tenant_id=context.tenant_id,
                user_id=getattr(context, "user_id", "operator-1"),
                action="deploy",
                service=payload.workload or "unnamed-workload",
                environment=payload.target_environment,
                version=payload.image_tag or "latest",
                replicas=payload.planned_replicas or 1,
            )
            action = DeploymentAction(
                action_id=payload.action_id or str(uuid4()),
                tenant_id=context.tenant_id,
                task_id=payload.task_id or str(uuid4()),
                idempotency_key=str(uuid4()),
                cluster=payload.target_cluster or "cluster-1",
                namespace=payload.target_namespace or "default",
                workload_name=payload.workload or "unnamed-workload",
                image_repository=payload.image_repository or payload.workload or "unnamed-workload",
                image_tag=payload.image_tag or "latest",
                replicas=payload.planned_replicas or 1,
                requested_by=uuid4(),
            )
            temp_assessment = service.assess_change(
                tenant_id=context.tenant_id,
                target_workload=payload.workload,
                target_environment=payload.target_environment,
                target_namespace=payload.target_namespace,
                target_cluster=payload.target_cluster,
                image_repository=payload.image_repository,
                image_tag=payload.image_tag,
                image_digest=payload.image_digest,
                planned_replicas=payload.planned_replicas,
                intent_reference=payload.intent_reference,
                task_id=payload.task_id,
                action_id=payload.action_id,
                action_type=payload.action_type,
                persist=False,
            )
            engine = RiskEngine()
            plan_risk = engine.assess_plan(
                intent=intent,
                actions=[action],
                pre_change_assessment=temp_assessment,
            )
            authoritative_risk = plan_risk.overall_risk_level.value.upper()
        except Exception as e:
            authoritative_risk = None

    try:
        assessment = service.assess_change(
            tenant_id=context.tenant_id,
            target_workload=payload.workload,
            target_environment=payload.target_environment,
            target_namespace=payload.target_namespace,
            target_cluster=payload.target_cluster,
            image_repository=payload.image_repository,
            image_tag=payload.image_tag,
            image_digest=payload.image_digest,
            planned_replicas=payload.planned_replicas,
            intent_reference=payload.intent_reference,
            task_id=payload.task_id,
            action_id=payload.action_id,
            action_type=payload.action_type,
            authoritative_m1_plan_risk=authoritative_risk,
            persist=payload.persist,
        )
    except ValueError as ve:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=str(ve),
        )
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to evaluate pre-change assessment",
        )

    return _assessment_to_response(assessment)


# ---------------------------------------------------------------------------
# M6 Phase 4: Prediction Accuracy & Calibration Helpers & Endpoints
# ---------------------------------------------------------------------------


def _telemetry_to_response(telemetry: ObservedWorkloadTelemetry) -> ObservedWorkloadTelemetryResponse:
    obs_time = telemetry.telemetry_observed_at
    obs_time_str = obs_time.isoformat() if hasattr(obs_time, "isoformat") else str(obs_time)
    return ObservedWorkloadTelemetryResponse(
        workload_name=telemetry.workload_name,
        namespace=telemetry.namespace,
        environment=telemetry.environment,
        is_healthy=telemetry.is_healthy,
        observed_replicas=telemetry.observed_replicas,
        ready_replicas=telemetry.ready_replicas,
        crash_loop_count=telemetry.crash_loop_count,
        restart_count=telemetry.restart_count,
        container_image_digest=telemetry.container_image_digest,
        cpu_utilization_ratio=telemetry.cpu_utilization_ratio,
        memory_utilization_ratio=telemetry.memory_utilization_ratio,
        error_rate_5xx_percent=telemetry.error_rate_5xx_percent,
        p95_latency_ms=telemetry.p95_latency_ms,
        telemetry_observed_at=obs_time_str,
        is_stale=telemetry.is_stale,
        is_unknown=telemetry.is_unknown,
    )


def _verification_to_response(v: PostChangeVerification) -> PostChangeVerificationResponse:
    horizon_str = v.horizon.value if hasattr(v.horizon, "value") else str(v.horizon)
    blast_str = (
        v.observed_blast_radius.value
        if hasattr(v.observed_blast_radius, "value")
        else str(v.observed_blast_radius)
    )
    eval_time = v.evaluated_at
    eval_time_str = eval_time.isoformat() if hasattr(eval_time, "isoformat") else str(eval_time)

    return PostChangeVerificationResponse(
        verification_id=v.verification_id,
        tenant_id=v.tenant_id,
        assessment_id=v.assessment_id,
        action_id=v.action_id,
        task_id=v.task_id,
        workload_name=v.workload_name,
        target_environment=v.target_environment,
        horizon=horizon_str,
        target_telemetry=_telemetry_to_response(v.target_telemetry),
        affected_dependencies_telemetry=[
            _telemetry_to_response(d) for d in v.affected_dependencies_telemetry
        ],
        observed_blast_radius=blast_str,
        digest_divergence_detected=v.digest_divergence_detected,
        unpredicted_dependency_failures=list(v.unpredicted_dependency_failures),
        unpredicted_downstream_degradations=list(v.unpredicted_downstream_degradations),
        unexpected_crashloops=v.unexpected_crashloops,
        deployment_execution_succeeded=v.deployment_execution_succeeded,
        rollback_occurred=v.rollback_occurred,
        is_telemetry_complete=v.is_telemetry_complete,
        uncertainty_reasons=list(v.uncertainty_reasons),
        advisory_disclaimer=v.advisory_disclaimer,
        evaluated_at=eval_time_str,
    )


def _accuracy_record_to_response(
    record: CalibrationRecord,
    verifications: list[PostChangeVerification] | None = None,
) -> PredictionAccuracyResponse:
    score = record.accuracy_score
    tier_str = (
        score.accuracy_tier.value
        if hasattr(score.accuracy_tier, "value")
        else str(score.accuracy_tier)
    )
    score_time = score.computed_at
    score_time_str = score_time.isoformat() if hasattr(score_time, "isoformat") else str(score_time)

    rec_time = record.created_at
    rec_time_str = rec_time.isoformat() if hasattr(rec_time, "isoformat") else str(rec_time)

    score_resp = PredictionAccuracyScoreResponse(
        accuracy_score_id=score.accuracy_score_id,
        tenant_id=score.tenant_id,
        assessment_id=score.assessment_id,
        blast_radius_accuracy=score.blast_radius_accuracy,
        dependency_health_accuracy=score.dependency_health_accuracy,
        provenance_accuracy=score.provenance_accuracy,
        stability_forecast_accuracy=score.stability_forecast_accuracy,
        overall_accuracy_score=score.overall_accuracy_score,
        accuracy_tier=tier_str,
        calibration_drift=score.calibration_drift,
        deviation_summary=score.deviation_summary,
        key_deviations=list(score.key_deviations),
        computed_at=score_time_str,
    )

    horizons: list[str] = []
    is_provisional = True
    evidence_complete = True
    uncertainty_reasons: list[str] = []

    if verifications:
        horizons = sorted(
            [v.horizon.value if hasattr(v.horizon, "value") else str(v.horizon) for v in verifications]
        )
        is_provisional = len(horizons) < 3 or any(not v.is_telemetry_complete for v in verifications)
        evidence_complete = all(v.is_telemetry_complete for v in verifications)
        for v in verifications:
            for u in v.uncertainty_reasons:
                if u not in uncertainty_reasons:
                    uncertainty_reasons.append(u)
    else:
        if "FULL_MULTI_HORIZON" in score.deviation_summary:
            is_provisional = False
        if tier_str == "INCONCLUSIVE":
            evidence_complete = False

    evaluation_status = "PROVISIONAL" if is_provisional else "FULL_MULTI_HORIZON"

    return PredictionAccuracyResponse(
        calibration_id=record.calibration_id,
        tenant_id=record.tenant_id,
        assessment_id=record.assessment_id,
        workload_name=record.workload_name,
        environment=record.environment,
        accuracy_tier=tier_str,
        overall_accuracy_score=score.overall_accuracy_score,
        blast_radius_accuracy=score.blast_radius_accuracy,
        dependency_health_accuracy=score.dependency_health_accuracy,
        provenance_accuracy=score.provenance_accuracy,
        stability_forecast_accuracy=score.stability_forecast_accuracy,
        calibration_drift=score.calibration_drift,
        observation_horizons=horizons,
        is_provisional=is_provisional,
        evaluation_status=evaluation_status,
        evidence_complete=evidence_complete,
        uncertainty_reasons=uncertainty_reasons,
        accuracy_score=score_resp,
        historical_pattern_id=record.historical_pattern_id,
        learning_record_id=record.learning_record_id,
        operator_feedback_notes=record.operator_feedback_notes,
        advisory_recommendation=record.advisory_recommendation,
        advisory_disclaimer=record.advisory_disclaimer,
        created_at=rec_time_str,
    )


@app.get(
    "/api/v1/learning/assessments/{assessment_id}/verifications",
    response_model=PostChangeVerificationListResponse,
    tags=["learning"],
    summary="List post-change verifications for an assessment",
)
def list_assessment_verifications(
    assessment_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    List post-change verification records for an assessment strictly scoped to authenticated tenant.
    Returns 404 if the assessment does not exist for the authenticated tenant.
    """
    pre_repo = get_pre_change_repository()
    assessment = pre_repo.get_assessment(context.tenant_id, assessment_id)
    if assessment is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Assessment '{assessment_id}' not found",
        )

    post_repo = get_post_change_repository()
    verifications = post_repo.list_verifications_by_assessment(context.tenant_id, assessment_id)
    return PostChangeVerificationListResponse(
        verifications=[_verification_to_response(v) for v in verifications],
        count=len(verifications),
        assessment_id=assessment_id,
        tenant_id=context.tenant_id,
    )


@app.get(
    "/api/v1/learning/assessments/{assessment_id}/accuracy",
    response_model=PredictionAccuracyResponse,
    tags=["learning"],
    summary="Retrieve prediction accuracy calibration record for an assessment",
)
def get_assessment_accuracy(
    assessment_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Retrieve prediction accuracy and directional calibration drift for an assessment
    strictly scoped to authenticated tenant.
    Returns 404 if accuracy record does not exist for this assessment.
    """
    post_repo = get_post_change_repository()
    record = post_repo.get_accuracy_record(context.tenant_id, assessment_id)
    if record is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Prediction accuracy record not found for assessment '{assessment_id}'",
        )

    verifications = post_repo.list_verifications_by_assessment(context.tenant_id, assessment_id)
    return _accuracy_record_to_response(record, verifications)


@app.get(
    "/api/v1/learning/accuracy-records",
    response_model=PredictionAccuracyListResponse,
    tags=["learning"],
    summary="List paginated prediction accuracy calibration records",
)
def list_accuracy_records(
    workload: str | None = None,
    workload_name: str | None = None,
    environment: str | None = None,
    accuracy_tier: str | None = None,
    limit: int = Query(default=50, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    List paginated prediction accuracy calibration records strictly scoped to authenticated tenant.
    Supports deterministic pagination with bounded limit/offset and filters by workload, environment, tier.
    """
    target_workload = workload_name or workload
    if accuracy_tier is not None:
        valid_tiers = {t.value for t in PredictionAccuracyTier}
        if accuracy_tier.upper() not in valid_tiers:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"Invalid accuracy_tier '{accuracy_tier}'. Allowed tiers: {sorted(valid_tiers)}",
            )
        accuracy_tier = accuracy_tier.upper()

    post_repo = get_post_change_repository()
    records = post_repo.list_accuracy_records(
        tenant_id=context.tenant_id,
        workload_name=target_workload,
        environment=environment,
        accuracy_tier=accuracy_tier,
        limit=limit,
        offset=offset,
    )
    total = post_repo.count_accuracy_records(
        tenant_id=context.tenant_id,
        workload_name=target_workload,
        environment=environment,
        accuracy_tier=accuracy_tier,
    )

    items = []
    for r in records:
        verifs = post_repo.list_verifications_by_assessment(context.tenant_id, r.assessment_id)
        items.append(_accuracy_record_to_response(r, verifs))

    return PredictionAccuracyListResponse(
        items=items,
        total=total,
        limit=limit,
        offset=offset,
        tenant_id=context.tenant_id,
    )


@app.get(
    "/api/v1/learning/verifications/{verification_id}",
    response_model=PostChangeVerificationResponse,
    tags=["learning"],
    summary="Retrieve single post-change verification record",
)
def get_verification(
    verification_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
):
    """
    Retrieve single post-change verification record by ID strictly scoped to authenticated tenant.
    Cross-tenant IDs return 404 (authorization-safe).
    """
    post_repo = get_post_change_repository()
    verification = post_repo.get_verification(context.tenant_id, verification_id)
    if verification is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Post-change verification record '{verification_id}' not found",
        )
    return _verification_to_response(verification)


# ===========================================================================
# M7 Phase 4 — Governed Progressive Delivery & SRE Canary Mission Control APIs
# ===========================================================================


def _rollout_to_response(rollout: CanaryRollout) -> CanaryRolloutResponse:
    now = datetime.now(timezone.utc)
    dwell_remaining = None
    if rollout.dwell_completed_at is not None:
        dwell_remaining = 0
    elif rollout.stage_started_at is not None and rollout.observation_config is not None:
        elapsed = (now - rollout.stage_started_at).total_seconds()
        remaining = rollout.observation_config.dwell_seconds - elapsed
        dwell_remaining = max(0, int(remaining))

    return CanaryRolloutResponse(
        rollout_id=rollout.rollout_id,
        tenant_id=rollout.tenant_id,
        workload_name=rollout.workload_name,
        canary_workload_name=rollout.canary_workload_name,
        namespace=rollout.namespace,
        cluster=rollout.cluster,
        environment=rollout.environment,
        current_stage=rollout.current_stage.value,
        current_state=rollout.current_state.value,
        target_image=rollout.target_image,
        stable_image=rollout.stable_image,
        target_digest=rollout.target_digest,
        stable_digest=rollout.stable_digest,
        task_id=rollout.task_id,
        assessment_id=rollout.assessment_id,
        routing_capability=rollout.routing_capability.value,
        routing_status=rollout.routing_status.value,
        routing_provider=rollout.routing_provider,
        is_approximation=rollout.is_approximation,
        is_traffic_split_verified=rollout.is_traffic_split_verified,
        is_capacity_approximated=rollout.is_capacity_approximated,
        requested_weight=rollout.requested_weight,
        verified_weight=rollout.verified_weight,
        stage_started_at=rollout.stage_started_at.isoformat() if rollout.stage_started_at else now.isoformat(),
        dwell_completed_at=rollout.dwell_completed_at.isoformat() if rollout.dwell_completed_at else None,
        dwell_remaining_seconds=dwell_remaining,
        intervention_required=rollout.intervention_required,
        intervention_reason=rollout.intervention_reason,
        recovery_status=rollout.recovery_status,
        is_live_executable=False,
        execution_status_summary="SIMULATION_SUPPORTED / LIVE_ACTUATOR_PENDING",
        advisory_disclaimer=M7_ADVISORY_DISCLAIMER,
        created_at=rollout.created_at.isoformat() if rollout.created_at else now.isoformat(),
        updated_at=rollout.updated_at.isoformat() if rollout.updated_at else now.isoformat(),
    )


def _canary_evaluation_to_response(ev: RolloutStageEvaluation) -> CanaryEvaluationResponse:
    diff = ev.differential
    now = datetime.now(timezone.utc)
    return CanaryEvaluationResponse(
        evaluation_id=ev.evaluation_id,
        rollout_id=ev.rollout_id,
        tenant_id=ev.tenant_id,
        stage=ev.stage.value,
        stage_number=ev.stage_number,
        decision=ev.decision.value,
        decision_reason=ev.decision_reason,
        baseline_error_rate=diff.baseline_error_rate,
        canary_error_rate=diff.canary_error_rate,
        error_rate_delta_pp=diff.error_rate_delta_pp,
        baseline_p95_latency=diff.baseline_p95_latency,
        canary_p95_latency=diff.canary_p95_latency,
        latency_p95_relative_increase=diff.latency_p95_relative_increase,
        canary_crashloops=diff.canary_crashloops,
        canary_restarts=diff.canary_restarts,
        sample_count=diff.sample_count,
        min_samples_required=diff.min_samples_required,
        is_sufficient=diff.is_sufficient,
        is_fresh=diff.is_fresh,
        is_comparable=diff.is_comparable,
        is_stale=diff.is_stale,
        is_unknown=diff.is_unknown,
        evaluated_at=ev.evaluated_at.isoformat() if ev.evaluated_at else now.isoformat(),
    )


def _canary_transition_to_response(tr: RolloutStateTransition) -> CanaryTransitionResponse:
    now = datetime.now(timezone.utc)
    from_val = tr.from_state.value if hasattr(tr.from_state, "value") else str(tr.from_state)
    to_val = tr.to_state.value if hasattr(tr.to_state, "value") else str(tr.to_state)
    return CanaryTransitionResponse(
        transition_id=tr.transition_id,
        rollout_id=tr.rollout_id,
        tenant_id=tr.tenant_id,
        from_state=from_val,
        to_state=to_val,
        reason=tr.reason,
        operator_id=tr.operator_id,
        transitioned_at=tr.transitioned_at.isoformat() if tr.transitioned_at else now.isoformat(),
    )


@app.post(
    "/api/v1/canary/rollouts",
    response_model=CanaryRolloutResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["canary"],
    summary="Create and initialize a new progressive delivery canary rollout",
)
def create_canary_rollout(
    request: CanaryRolloutCreateRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    coordinator=Depends(get_canary_coordinator),
    repo=Depends(get_canary_repository),
):
    """
    Create a new progressive delivery canary rollout aggregate strictly scoped to the authenticated tenant.
    Initializes stage 1 (10%), resolves routing capabilities, persists aggregate, and durably enqueues observation.
    Returns 409 if an active non-terminal rollout already exists for the workload.
    """
    existing = repo.list_rollouts(context.tenant_id, workload_name=request.workload_name)
    active = [r for r in existing if not r.current_state.is_terminal]
    if active:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                f"An active canary rollout '{active[0].rollout_id}' already exists for workload '{request.workload_name}' "
                f"in state '{active[0].current_state.value}'. Only one active rollout is permitted per workload."
            ),
        )

    obs_config = ObservationWindowConfig(
        environment=request.environment,
        dwell_seconds=request.dwell_seconds,
        min_samples=request.min_samples,
        max_observation_seconds=request.max_observation_seconds,
        freshness_threshold_seconds=request.freshness_threshold_seconds,
    )

    try:
        rollout = coordinator.create_rollout(
            tenant_id=context.tenant_id,
            workload_name=request.workload_name,
            target_image=request.target_image,
            stable_image=request.stable_image,
            namespace=request.namespace,
            cluster=request.cluster,
            environment=request.environment,
            canary_workload_name=request.canary_workload_name,
            task_id=request.task_id,
            assessment_id=request.assessment_id,
            observation_config=obs_config,
            target_digest=request.target_digest,
            stable_digest=request.stable_digest,
            idempotency_key=request.idempotency_key,
            operator_id=context.user_id,
        )
        return _rollout_to_response(rollout)
    except ConflictingIdempotencyKeyError as err:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(err),
        ) from err
    except Exception as exc:
        logger.error("Failed to create canary rollout: %s", exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to create canary rollout: {exc}",
        ) from exc


@app.get(
    "/api/v1/canary/rollouts",
    response_model=CanaryRolloutListResponse,
    tags=["canary"],
    summary="List tenant-authorized canary rollouts with bounded pagination",
)
def list_canary_rollouts(
    workload: str | None = None,
    workload_name: str | None = None,
    state: str | None = None,
    limit: int = Query(default=50, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    repo=Depends(get_canary_repository),
):
    """
    List progressive delivery rollouts strictly scoped to the authenticated tenant.
    Supports bounded pagination and optional filtering by workload and state.
    """
    target_workload = workload_name or workload
    filter_state = None
    if state is not None:
        try:
            filter_state = RolloutState(state)
        except ValueError:
            valid_states = [s.value for s in RolloutState]
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"Invalid state '{state}'. Allowed states: {valid_states}",
            )

    rollouts = repo.list_rollouts(
        tenant_id=context.tenant_id,
        workload_name=target_workload,
        state=filter_state,
        limit=limit,
        offset=offset,
    )

    return CanaryRolloutListResponse(
        items=[_rollout_to_response(r) for r in rollouts],
        total=len(rollouts),
        limit=limit,
        offset=offset,
        tenant_id=context.tenant_id,
    )


@app.get(
    "/api/v1/canary/rollouts/{rollout_id}",
    response_model=CanaryRolloutResponse,
    tags=["canary"],
    summary="Retrieve canary rollout state and current evidence",
)
def get_canary_rollout(
    rollout_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    repo=Depends(get_canary_repository),
):
    """
    Retrieve single canary rollout record by ID strictly scoped to authenticated tenant.
    Returns 404 for nonexistent or cross-tenant IDs without revealing existence.
    """
    rollout = repo.get_rollout(rollout_id, context.tenant_id)
    if rollout is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Canary rollout '{rollout_id}' not found",
        )
    return _rollout_to_response(rollout)


@app.post(
    "/api/v1/canary/rollouts/{rollout_id}/advance",
    response_model=CanaryOperationResponse,
    tags=["canary"],
    summary="Request governed progression to the next rollout stage",
)
def advance_canary_rollout(
    rollout_id: str,
    request: CanaryAdvanceRequest = CanaryAdvanceRequest(),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    coordinator=Depends(get_canary_coordinator),
    repo=Depends(get_canary_repository),
):
    """
    Advance a rollout to the next stage (e.g. 10% -> 25%, 25% -> 50%, 50% -> 100%).
    Strictly blocked unless all progression guards are satisfied and state is ELIGIBLE_PROGRESSION.
    Returns 409 Conflict if dwell time is active or evaluation has not authorized progression.
    """
    rollout = repo.get_rollout(rollout_id, context.tenant_id)
    if rollout is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Canary rollout '{rollout_id}' not found",
        )

    if rollout.current_state != RolloutState.ELIGIBLE_PROGRESSION:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                f"Cannot advance rollout '{rollout_id}': current state is '{rollout.current_state.value}'. "
                "Progression requires ELIGIBLE_PROGRESSION state (dwell time elapsed and comparative telemetry passing)."
            ),
        )

    try:
        updated = coordinator.advance_stage(rollout, operator_id=context.user_id)
        return CanaryOperationResponse(
            rollout_id=updated.rollout_id,
            tenant_id=context.tenant_id,
            operation="advance",
            status="ACCEPTED",
            message=f"Rollout advanced to {updated.current_stage.value} ({updated.current_state.value}).",
            rollout=_rollout_to_response(updated),
        )
    except RolloutPreconditionError as err:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(err),
        ) from err
    except RolloutIllegalTransitionError as err:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(err),
        ) from err


@app.post(
    "/api/v1/canary/rollouts/{rollout_id}/pause",
    response_model=CanaryOperationResponse,
    tags=["canary"],
    summary="Pause active observation cycle for a canary rollout",
)
def pause_canary_rollout(
    rollout_id: str,
    request: CanaryPauseRequest = CanaryPauseRequest(),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    coordinator=Depends(get_canary_coordinator),
    repo=Depends(get_canary_repository),
):
    """
    Pause telemetry observation for an active canary rollout.
    Rollout enters PAUSED_COLLECTING state.
    Returns 409 if rollout is already in a terminal state.
    """
    rollout = repo.get_rollout(rollout_id, context.tenant_id)
    if rollout is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Canary rollout '{rollout_id}' not found",
        )

    if rollout.current_state.is_terminal:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Cannot pause rollout '{rollout_id}': already in terminal state '{rollout.current_state.value}'.",
        )

    try:
        updated = coordinator.pause_rollout(
            rollout,
            reason=request.reason,
            idempotency_key=request.idempotency_key,
            operator_id=context.user_id,
        )
        return CanaryOperationResponse(
            rollout_id=updated.rollout_id,
            tenant_id=context.tenant_id,
            operation="pause",
            status="COMPLETED",
            message=f"Rollout observation paused in state '{updated.current_state.value}'.",
            rollout=_rollout_to_response(updated),
        )
    except RolloutIllegalTransitionError as err:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(err),
        ) from err


@app.post(
    "/api/v1/canary/rollouts/{rollout_id}/resume",
    response_model=CanaryOperationResponse,
    tags=["canary"],
    summary="Resume paused observation cycle for a canary rollout",
)
def resume_canary_rollout(
    rollout_id: str,
    request: CanaryResumeRequest = CanaryResumeRequest(),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    coordinator=Depends(get_canary_coordinator),
    repo=Depends(get_canary_repository),
):
    """
    Resume telemetry observation from PAUSED_COLLECTING.
    Rollout re-enters STAGE_OBSERVING and schedules observation.
    """
    rollout = repo.get_rollout(rollout_id, context.tenant_id)
    if rollout is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Canary rollout '{rollout_id}' not found",
        )

    if rollout.current_state != RolloutState.PAUSED_COLLECTING:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Cannot resume rollout '{rollout_id}': current state is '{rollout.current_state.value}', but must be 'PAUSED_COLLECTING'.",
        )

    try:
        updated = coordinator.resume_rollout(
            rollout,
            reason=request.reason,
            idempotency_key=request.idempotency_key,
            operator_id=context.user_id,
        )
        return CanaryOperationResponse(
            rollout_id=updated.rollout_id,
            tenant_id=context.tenant_id,
            operation="resume",
            status="ACCEPTED",
            message=f"Rollout observation resumed in state '{updated.current_state.value}'.",
            rollout=_rollout_to_response(updated),
        )
    except RolloutPreconditionError as err:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(err),
        ) from err


@app.post(
    "/api/v1/canary/rollouts/{rollout_id}/abort",
    response_model=CanaryOperationResponse,
    tags=["canary"],
    summary="Request governed abort and recovery for a canary rollout",
)
def abort_canary_rollout(
    rollout_id: str,
    request: CanaryAbortRequest = CanaryAbortRequest(),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    coordinator=Depends(get_canary_coordinator),
    repo=Depends(get_canary_repository),
):
    """
    Initiate governed abort and recovery workflow for a canary rollout.
    Rollout enters ABORT_INITIATED state and durably enqueues a CRITICAL recovery job.
    Does not manufacture successful recovery until the 5-step recovery sequence completes.
    """
    rollout = repo.get_rollout(rollout_id, context.tenant_id)
    if rollout is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Canary rollout '{rollout_id}' not found",
        )

    if rollout.current_state == RolloutState.COMPLETED:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Cannot abort rollout '{rollout_id}': rollout has already completed successfully.",
        )

    try:
        updated = coordinator.abort_rollout(
            rollout,
            reason=request.reason,
            idempotency_key=request.idempotency_key,
            operator_id=context.user_id,
        )
        return CanaryOperationResponse(
            rollout_id=updated.rollout_id,
            tenant_id=context.tenant_id,
            operation="abort",
            status="RECOVERY_QUEUED",
            message="Governed recovery workflow initiated and durably enqueued.",
            rollout=_rollout_to_response(updated),
        )
    except RolloutIllegalTransitionError as err:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(err),
        ) from err


@app.get(
    "/api/v1/canary/rollouts/{rollout_id}/evaluations",
    response_model=CanaryEvaluationListResponse,
    tags=["canary"],
    summary="List telemetry stage evaluation snapshots for a rollout",
)
def list_canary_evaluations(
    rollout_id: str,
    stage: str | None = None,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    repo=Depends(get_canary_repository),
):
    """
    Retrieve telemetry stage evaluation snapshots for a rollout strictly scoped to authenticated tenant.
    Cross-tenant requests return 404.
    """
    rollout = repo.get_rollout(rollout_id, context.tenant_id)
    if rollout is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Canary rollout '{rollout_id}' not found",
        )

    filter_stage = None
    if stage is not None:
        try:
            filter_stage = RolloutStage(stage)
        except ValueError:
            valid_stages = [s.value for s in RolloutStage]
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"Invalid stage '{stage}'. Allowed stages: {valid_stages}",
            )

    evaluations = repo.list_evaluations(rollout_id, context.tenant_id, stage=filter_stage)
    return CanaryEvaluationListResponse(
        items=[_canary_evaluation_to_response(e) for e in evaluations],
        count=len(evaluations),
        rollout_id=rollout_id,
        tenant_id=context.tenant_id,
    )


@app.get(
    "/api/v1/canary/rollouts/{rollout_id}/transitions",
    response_model=CanaryTransitionListResponse,
    tags=["canary"],
    summary="List immutable state transition audit history for a rollout",
)
def list_canary_transitions(
    rollout_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    repo=Depends(get_canary_repository),
):
    """
    Retrieve immutable state transition audit records for a rollout strictly scoped to authenticated tenant.
    Cross-tenant requests return 404.
    """
    rollout = repo.get_rollout(rollout_id, context.tenant_id)
    if rollout is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Canary rollout '{rollout_id}' not found",
        )

    transitions = repo.list_transitions(rollout_id, context.tenant_id)
    return CanaryTransitionListResponse(
        items=[_canary_transition_to_response(t) for t in transitions],
        count=len(transitions),
        rollout_id=rollout_id,
        tenant_id=context.tenant_id,
    )


# ---------------------------------------------------------------------------
# Multi-Cluster Canary Rollout Endpoints
# ---------------------------------------------------------------------------


def _aggregate_to_response(agg: MultiClusterCanaryAggregate) -> MultiClusterCanaryAggregateResponse:
    cluster_statuses_resp = {}
    for c_name, st in agg.cluster_statuses.items():
        cluster_statuses_resp[c_name] = ClusterCanaryStatusResponse(
            cluster=st.cluster,
            rollout_id=st.rollout_id,
            state=st.state.value if hasattr(st.state, "value") else str(st.state),
            current_stage=st.current_stage.value if hasattr(st.current_stage, "value") else str(st.current_stage),
            verified_weight=st.verified_weight,
            latest_decision=st.latest_decision.value if hasattr(st.latest_decision, "value") and st.latest_decision else (str(st.latest_decision) if st.latest_decision else None),
            telemetry_status=st.telemetry_status,
            sli_evaluations=st.sli_evaluations,
            progression_status=st.progression_status,
            is_stale=st.is_stale,
            query_failure=st.query_failure,
            error=st.error,
            updated_at=st.updated_at.isoformat(),
        )
    return MultiClusterCanaryAggregateResponse(
        plan_id=agg.plan_id,
        tenant_id=agg.tenant_id,
        workload_name=agg.workload_name,
        strategy=agg.strategy.value if hasattr(agg.strategy, "value") else str(agg.strategy),
        state=agg.state.value if hasattr(agg.state, "value") else str(agg.state),
        target_clusters=agg.target_clusters,
        active_cluster_index=agg.active_cluster_index,
        cluster_statuses=cluster_statuses_resp,
        failure_reason=agg.failure_reason,
        plan_fingerprint=agg.plan_fingerprint,
        approval_id=agg.approval_id,
        approval_status=agg.approval_status,
        requires_approval=agg.requires_approval,
        risk_level=agg.risk_level,
        governance_reasons=agg.governance_reasons or [],
        simulation_passed=agg.simulation_passed,
        created_at=agg.created_at.isoformat(),
        updated_at=agg.updated_at.isoformat(),
    )


@app.post(
    "/api/v1/canary/multi-cluster/plans",
    response_model=MultiClusterCanaryAggregateResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["canary"],
    summary="Create and initialize a multi-cluster canary rollout plan",
)
def create_multi_cluster_plan(
    request: MultiClusterPlanCreateRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    coordinator=Depends(get_multi_cluster_canary_coordinator),
):
    """
    Create a new multi-cluster progressive canary rollout strictly scoped to authenticated tenant.
    Enforces tenant boundaries, cluster eligibility, and progression strategy.
    """
    obs_config = ObservationWindowConfig(
        environment=request.environment,
        dwell_seconds=request.dwell_seconds,
        min_samples=request.min_samples,
        max_observation_seconds=request.max_observation_seconds,
        freshness_threshold_seconds=request.freshness_threshold_seconds,
    )
    try:
        strat = MultiClusterProgressionStrategy(request.strategy)
    except ValueError:
        strat = MultiClusterProgressionStrategy.SEQUENTIAL

    plan = MultiClusterCanaryPlan(
        tenant_id=context.tenant_id,
        workload_name=request.workload_name,
        target_image=request.target_image,
        stable_image=request.stable_image,
        clusters=request.clusters,
        namespace=request.namespace,
        environment=request.environment,
        strategy=strat,
        observation_config=obs_config,
        operator_id=context.user_id,
        metadata=request.metadata,
    )

    try:
        agg = coordinator.create_multi_cluster_rollout(plan)
        return _aggregate_to_response(agg)
    except (ClusterNotFoundError, ClusterDisabledError, ClusterUnauthorizedError) as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e)) from e
    except Exception as exc:
        logger.error("Failed to create multi-cluster canary plan: %s", exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to create multi-cluster canary plan: {exc}",
        ) from exc


@app.get(
    "/api/v1/canary/multi-cluster/plans",
    response_model=MultiClusterCanaryPlanListResponse,
    tags=["canary"],
    summary="List active multi-cluster canary rollout plans for tenant",
)
def list_multi_cluster_plans(
    context: AuthenticatedContext = Depends(get_authenticated_context),
    coordinator=Depends(get_multi_cluster_canary_coordinator),
):
    """
    List all active and tracked multi-cluster canary plans strictly scoped to authenticated tenant.
    """
    active_plans = coordinator.discover_active_plans(tenant_id=context.tenant_id)
    results = []
    for plan_id, _ in active_plans:
        agg = coordinator.get_multi_cluster_rollout(plan_id, context.tenant_id)
        if agg is not None:
            results.append(_aggregate_to_response(agg))
    return MultiClusterCanaryPlanListResponse(
        items=results,
        total=len(results),
        tenant_id=context.tenant_id,
    )


@app.get(
    "/api/v1/canary/multi-cluster/plans/{plan_id}",
    response_model=MultiClusterCanaryAggregateResponse,
    tags=["canary"],
    summary="Get unified status for a multi-cluster canary rollout",
)
def get_multi_cluster_plan(
    plan_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    coordinator=Depends(get_multi_cluster_canary_coordinator),
):
    """
    Retrieve unified aggregate and per-cluster rollout status for a multi-cluster canary plan.
    Strictly scoped to authenticated tenant; returns 404 on tenant mismatch.
    """
    agg = coordinator.get_multi_cluster_rollout(plan_id, context.tenant_id)
    if agg is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Multi-cluster canary plan '{plan_id}' not found",
        )
    return _aggregate_to_response(agg)


@app.post(
    "/api/v1/canary/multi-cluster/plans/{plan_id}/approve",
    response_model=MultiClusterCanaryAggregateResponse,
    tags=["canary"],
    summary="Approve a multi-cluster canary plan awaiting approval",
)
def approve_multi_cluster_plan(
    plan_id: str,
    body: ApprovalActionRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    coordinator=Depends(get_multi_cluster_canary_coordinator),
):
    """
    Approve a multi-cluster canary plan awaiting human governance approval.
    Verifies tenant ownership and plan specification integrity before actuating rollouts.
    """
    if body.approver_id and body.approver_id != context.user_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Authenticated identity '{context.user_id}' cannot submit approval on behalf of approver '{body.approver_id}'.",
        )
    effective_approver_id = context.user_id or body.approver_id
    try:
        agg = coordinator.approve_multi_cluster_rollout(
            plan_id=plan_id,
            approver_id=effective_approver_id,
            tenant_id=context.tenant_id,
            comment=body.comment,
        )
        return _aggregate_to_response(agg)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc


@app.post(
    "/api/v1/canary/multi-cluster/plans/{plan_id}/reject",
    response_model=MultiClusterCanaryAggregateResponse,
    tags=["canary"],
    summary="Reject a multi-cluster canary plan awaiting approval",
)
def reject_multi_cluster_plan(
    plan_id: str,
    body: ApprovalActionRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    coordinator=Depends(get_multi_cluster_canary_coordinator),
):
    """
    Reject a multi-cluster canary plan awaiting human governance approval.
    Transitions plan aggregate to FAILED and child statuses to ABORTED.
    """
    if body.approver_id and body.approver_id != context.user_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Authenticated identity '{context.user_id}' cannot submit rejection on behalf of approver '{body.approver_id}'.",
        )
    effective_approver_id = context.user_id or body.approver_id
    try:
        agg = coordinator.reject_multi_cluster_rollout(
            plan_id=plan_id,
            approver_id=effective_approver_id,
            tenant_id=context.tenant_id,
            comment=body.comment,
        )
        return _aggregate_to_response(agg)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc


# ===========================================================================
# M9 Phase 4 Slice A: Unified Audit Lineage Endpoints
# ===========================================================================


@app.get(
    "/api/v1/audit/lineage/tasks/{task_id}",
    response_model=AuditLineageGraph,
    tags=["audit"],
    summary="Retrieve unified audit lineage for a task",
    description=(
        "Returns the complete causal operational lineage for a task, assembling "
        "intent, plan, risk, policy, simulation, approval, lease, actuation, "
        "verification, and rollback evidence with SHA-256 hash-chain integrity verification."
    ),
)
def get_task_audit_lineage(
    task_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: AuditLineageService = Depends(get_audit_lineage_service),
) -> AuditLineageGraph:
    """
    Retrieve unified audit lineage for a task strictly scoped to authenticated tenant.
    Returns 404 for nonexistent or cross-tenant tasks without revealing existence.
    """
    try:
        return service.get_task_lineage(task_id, context.tenant_id)
    except LineageNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Task '{task_id}' not found.",
        ) from exc
    except Exception as exc:
        logger.exception("Failed to reconstruct audit lineage for task '%s': %s", task_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to reconstruct audit lineage due to an internal error.",
        ) from exc


@app.get(
    "/api/v1/audit/lineage/canary/{rollout_id}",
    response_model=AuditLineageGraph,
    tags=["audit"],
    summary="Retrieve unified audit lineage for a canary rollout",
    description=(
        "Returns the complete causal operational lineage for a canary rollout, assembling "
        "rollout specifications, parent task governance, evaluations, transitions, "
        "and outcome records with SHA-256 hash-chain integrity verification."
    ),
)
def get_canary_audit_lineage(
    rollout_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: AuditLineageService = Depends(get_audit_lineage_service),
) -> AuditLineageGraph:
    """
    Retrieve unified audit lineage for a canary rollout strictly scoped to authenticated tenant.
    Returns 404 for nonexistent or cross-tenant rollouts without revealing existence.
    """
    try:
        return service.get_canary_lineage(rollout_id, context.tenant_id)
    except LineageNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Canary rollout '{rollout_id}' not found.",
        ) from exc
    except Exception as exc:
        logger.exception("Failed to reconstruct audit lineage for canary rollout '%s': %s", rollout_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to reconstruct audit lineage due to an internal error.",
        ) from exc


@app.get(
    "/api/v1/audit/lineage/multi-cluster/{plan_id}",
    response_model=AuditLineageGraph,
    tags=["audit"],
    summary="Retrieve unified audit lineage for a multi-cluster canary plan",
    description=(
        "Returns the complete causal operational lineage for a multi-cluster canary plan, assembling "
        "aggregate plan governance, risk, policy, simulation, approvals, child rollout progression, "
        "and aggregate outcome with SHA-256 hash-chain integrity verification."
    ),
)
def get_multi_cluster_audit_lineage(
    plan_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: AuditLineageService = Depends(get_audit_lineage_service),
) -> AuditLineageGraph:
    """
    Retrieve unified audit lineage for a multi-cluster plan strictly scoped to authenticated tenant.
    Returns 404 for nonexistent or cross-tenant plans without revealing existence.
    """
    try:
        return service.get_multi_cluster_lineage(plan_id, context.tenant_id)
    except LineageNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Multi-cluster canary plan '{plan_id}' not found.",
        ) from exc
    except Exception as exc:
        logger.exception("Failed to reconstruct audit lineage for multi-cluster plan '%s': %s", plan_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to reconstruct audit lineage due to an internal error.",
        ) from exc


@app.get(
    "/api/v1/audit/lineage/{entity_type}/{entity_id}/export",
    response_model=AuditLineageExportPackage,
    tags=["audit"],
    summary="Export deterministic audit lineage package",
    description=(
        "Exports a versioned, canonical JSON audit lineage package for a task, "
        "canary rollout, or multi-cluster plan with SHA-256 manifest verification, "
        "strictly scoped to the authenticated tenant."
    ),
)
def export_audit_lineage(
    entity_type: str,
    entity_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: AuditLineageService = Depends(get_audit_lineage_service),
) -> AuditLineageExportPackage:
    """
    Export unified audit lineage package strictly scoped to authenticated tenant.
    Rejects unsupported entity types and malformed identifiers with 400 Bad Request.
    Returns 404 for nonexistent or cross-tenant entities without revealing existence.
    """
    try:
        return service.export_lineage(entity_type, entity_id, context.tenant_id)
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        ) from exc
    except LineageNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"{entity_type.capitalize()} '{entity_id}' not found.",
        ) from exc
    except AuditSigningKeyConfigurationError as exc:
        logger.error("Audit lineage signing key misconfigured: %s", exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Audit lineage export failed: signing key misconfigured.",
        ) from exc
    except Exception as exc:
        logger.exception("Failed to export audit lineage for %s '%s': %s", entity_type, entity_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to export audit lineage due to an internal error.",
        ) from exc


# ===========================================================================
# M10.1G: Multi-Action Remediation Plan Inspector & Governance Endpoints
# ===========================================================================


def _plan_to_response(plan: RemediationPlan, service: Any) -> RemediationPlanResponse:
    """Serialize domain RemediationPlan into typed RemediationPlanResponse."""
    actions_resp: list[RemediationPlanActionResponse] = []
    for a in plan.actions:
        action_obj = a.action
        target_type = "unknown"
        target_name = "unknown"
        target_env = "development"
        details: dict[str, Any] = {}

        if isinstance(action_obj, DeploymentAction):
            target_type = "kubernetes"
            target_name = action_obj.workload_name
            target_env = action_obj.namespace
            details = {
                "workload_name": action_obj.workload_name,
                "cluster": action_obj.cluster,
                "namespace": action_obj.namespace,
                "image_repository": action_obj.image_repository,
                "image_tag": action_obj.image_tag,
                "replicas": action_obj.replicas,
            }
        elif isinstance(action_obj, HostServiceAction):
            target_type = "host"
            target_name = action_obj.host_id
            target_env = "development"
            details = {
                "host_id": action_obj.host_id,
                "service_name": action_obj.service_name,
                "target_state": action_obj.target_state.value if hasattr(action_obj.target_state, "value") else str(action_obj.target_state),
            }
        elif isinstance(action_obj, HostRollbackAction):
            target_type = "host"
            target_name = action_obj.host_id
            details = {
                "host_id": action_obj.host_id,
                "service_name": action_obj.service_name,
                "original_action_id": action_obj.original_action_id,
                "target_state": action_obj.target_state.value if hasattr(action_obj.target_state, "value") else str(action_obj.target_state),
            }
        elif isinstance(action_obj, dict):
            target_type = action_obj.get("target_type", "generic")
            target_name = action_obj.get("target_name", "generic-target")
            details = dict(action_obj)
        else:
            target_type = getattr(action_obj, "action_type", "generic")
            if hasattr(target_type, "value"):
                target_type = target_type.value
            target_name = getattr(action_obj, "host_id", None) or getattr(action_obj, "workload_name", "generic-target")

        has_comp = a.compensating_action is not None
        comp_type = None
        comp_details = None
        if has_comp:
            comp_obj = a.compensating_action
            if hasattr(comp_obj, "action_type"):
                at = comp_obj.action_type
                comp_type = at.value if hasattr(at, "value") else str(at)
            else:
                comp_type = "COMPENSATING_ACTION"
            comp_details = {
                "service_name": getattr(comp_obj, "service_name", None),
                "host_id": getattr(comp_obj, "host_id", None),
                "target_state": str(getattr(comp_obj, "target_state", None)),
            }

        exec_res_dict = None
        if a.execution_result is not None:
            exec_res_dict = {
                "status": a.execution_result.status.value,
                "message": a.execution_result.message,
                "observed_state": a.execution_result.observed_state,
                "retryable": a.execution_result.retryable,
                "is_simulated": True,
            }

        act_type_str = a.action.action_type.value if hasattr(a.action, "action_type") and hasattr(a.action.action_type, "value") else str(getattr(a.action, "action_type", "UNKNOWN"))

        actions_resp.append(
            RemediationPlanActionResponse(
                action_id=a.action_id,
                action_type=act_type_str,
                target_type=target_type,
                target_name=target_name,
                target_environment=target_env,
                details=details,
                dependencies=list(a.dependencies),
                has_compensating_action=has_comp,
                compensating_action_type=comp_type,
                compensating_action_details=comp_details,
                requires_approval=a.requires_approval or (a.approval_id is not None),
                approval_id=a.approval_id,
                approval_status=a.approval_status,
                approved_by=getattr(a, "approved_by", None),
                rejected_by=getattr(a, "rejected_by", None),
                status=a.status.value if hasattr(a.status, "value") else str(a.status),
                execution_result=exec_res_dict,
                error=a.error,
                risk_level=a.risk_level,
                risk_rationale=a.risk_rationale,
                policy_decision=a.policy_decision,
                simulation_findings=a.simulation_findings,
                expected_postconditions=list(a.expected_postconditions),
                verification_requirements=list(a.verification_requirements),
                outcome_verification=a.outcome_verification.model_dump() if (a.outcome_verification and hasattr(a.outcome_verification, "model_dump")) else (a.outcome_verification if isinstance(a.outcome_verification, dict) else None),
                approval_signature=a.approval_signature,
                is_simulated_only=a.is_simulated_only,
                is_investigation_only=a.is_investigation_only,
                is_simulated=True,
            )
        )

    status_breakdown = {}
    for st in PlanActionStatus:
        status_breakdown[st.value] = sum(1 for a in plan.actions if a.status == st)

    try:
        waves = [[act.action_id for act in wave] for wave in plan.resolve_execution_order()]
    except Exception:
        waves = [[a.action_id for a in plan.actions]]

    result_obj = service.get_plan_result(plan.plan_id, plan.tenant_id)
    signed_envelopes = result_obj.signed_audit_envelopes if result_obj else {}
    audit_envelope_ids = list(signed_envelopes.keys())

    failure_summary = None
    failed_acts = [a for a in plan.actions if a.status in (PlanActionStatus.FAILED, PlanActionStatus.COMPENSATION_FAILED)]
    if failed_acts:
        failure_summary = "; ".join(f"[{a.action_id}] {a.error or 'Action failed'}" for a in failed_acts)
    elif plan.reasons:
        failure_summary = "; ".join(plan.reasons)

    return RemediationPlanResponse(
        plan_id=plan.plan_id,
        tenant_id=plan.tenant_id,
        title=plan.title or f"Remediation Plan {plan.plan_id}",
        description=plan.description or "",
        status=plan.status.value if hasattr(plan.status, "value") else str(plan.status),
        created_at=plan.created_at.isoformat(),
        updated_at=plan.updated_at.isoformat(),
        task_id=plan.task_id,
        incident_id=plan.incident_id,
        proposal_id=plan.proposal_id,
        analysis_id=plan.analysis_id,
        hypothesis_id=plan.hypothesis_id,
        hypothesis_status=plan.hypothesis_status,
        hypothesis_title=plan.hypothesis_title,
        is_investigation_plan=plan.is_investigation_plan,
        verification_status=plan.verification_status,
        verification_summary=plan.verification_summary,
        verification_results=[
            r.model_dump() if hasattr(r, "model_dump") else (r if isinstance(r, dict) else {"message": str(r)})
            for r in plan.verification_results
        ],
        material_content_signature=plan.material_content_signature,
        actions=actions_resp,
        waves=waves,
        action_count=len(plan.actions),
        status_breakdown=status_breakdown,
        failure_summary=failure_summary,
        recovery_required=(plan.status == RemediationPlanStatus.RECOVERY_REQUIRED),
        signed_audit_count=len(audit_envelope_ids),
        audit_envelope_ids=audit_envelope_ids,
        is_simulated=True,
        metadata=dict(plan.metadata),
        reasons=list(plan.reasons),
    )


@app.get(
    "/api/v1/remediations/plans",
    response_model=RemediationPlanListResponse,
    tags=["remediation"],
    summary="List multi-action remediation plans for authenticated tenant",
)
def list_remediation_plans(
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_remediation_service),
) -> RemediationPlanListResponse:
    """
    List all active and completed multi-action remediation plans strictly scoped to the caller's tenant.
    """
    plans = service.list_plans(context.tenant_id)
    return RemediationPlanListResponse(
        items=[_plan_to_response(p, service) for p in plans],
        total=len(plans),
        tenant_id=context.tenant_id,
    )


@app.get(
    "/api/v1/remediations/plans/{plan_id}",
    response_model=RemediationPlanResponse,
    tags=["remediation"],
    summary="Get multi-action remediation plan details",
)
def get_remediation_plan(
    plan_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_remediation_service),
) -> RemediationPlanResponse:
    """
    Retrieve full multi-action remediation plan details including action dependency graphs,
    topological waves, approval requirements, simulation findings, and execution outcomes.
    Strictly tenant-scoped; returns 404 for missing or cross-tenant plans.
    """
    plan = service.get_plan(plan_id, context.tenant_id)
    if plan is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Remediation plan '{plan_id}' not found.",
        )
    return _plan_to_response(plan, service)


@app.post(
    "/api/v1/remediations/plans",
    response_model=RemediationPlanResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["remediation"],
    summary="Create a multi-action remediation plan",
)
def create_remediation_plan(
    request: RemediationPlanCreateRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_remediation_service),
) -> RemediationPlanResponse:
    """
    Create and register a multi-action remediation plan with dependency cycle validation
    and tenant isolation checks.
    """
    roles = set(context.roles)
    if not (roles & {"operator", "admin"}):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Caller roles {context.roles} are not authorized to create remediation plans.",
        )

    plan_id = request.plan_id or f"plan-rem-{uuid4().hex[:8]}"
    actions: list[RemediationPlanAction] = []
    principal = AuthenticatedPrincipal(
        user_id=context.user_id,
        tenant_id=context.tenant_id,
        roles=list(context.roles),
    )

    for item in request.actions:
        act_id = item.action_id or f"act-{uuid4().hex[:6]}"
        act_type_upper = item.action_type.upper()

        if "HOST" in act_type_upper:
            target_state_raw = item.target.get("target_state", "ACTIVE")
            try:
                t_state = ServiceTargetState(target_state_raw)
            except ValueError:
                t_state = ServiceTargetState.ACTIVE

            try:
                act_type = ActionType(item.action_type)
            except ValueError:
                act_type = ActionType.HOST_SERVICE_RESTART

            host_act = HostServiceAction(
                action_id=act_id,
                task_id=plan_id,
                action_type=act_type,
                tenant_id=context.tenant_id,
                host_id=item.target.get("host_id", "dev-srv-01"),
                service_name=item.target.get("service_name", "api-worker"),
                target_state=t_state,
                idempotency_key=f"{plan_id}:{act_id}",
            )
            inner_action = host_act
        else:
            k8s_act = DeploymentAction(
                action_id=act_id,
                task_id=plan_id,
                tenant_id=context.tenant_id,
                cluster=item.target.get("cluster", "minikube"),
                namespace=item.target.get("namespace", "development"),
                workload_name=item.target.get("workload_name", "payment-service"),
                image_repository=item.target.get("image_repository", "payment-service"),
                image_tag=item.target.get("image_tag", "v1.0.0"),
                replicas=item.target.get("replicas", 1),
                idempotency_key=f"{plan_id}:{act_id}",
                requested_by=uuid4(),
            )
            inner_action = k8s_act

        comp_action = None
        if item.compensating_action:
            comp_raw = item.compensating_action
            if "HOST" in str(comp_raw.get("action_type", "")).upper():
                comp_action = HostRollbackAction(
                    action_id=f"comp-{act_id}",
                    task_id=plan_id,
                    action_type=ActionType.HOST_SERVICE_ROLLBACK,
                    tenant_id=context.tenant_id,
                    host_id=comp_raw.get("host_id", "dev-srv-01"),
                    service_name=comp_raw.get("service_name", "api-worker"),
                    original_action_id=act_id,
                    original_action_type=inner_action.action_type,
                    prior_state=ServiceTargetState.ACTIVE,
                    target_state=ServiceTargetState.INACTIVE,
                    idempotency_key=f"{plan_id}:comp-{act_id}",
                )

        plan_action = RemediationPlanAction(
            action_id=act_id,
            action=inner_action,
            dependencies=list(item.dependencies),
            compensating_action=comp_action,
            requires_approval=item.requires_approval or (item.approval_id is not None),
            approval_id=item.approval_id,
            principal=principal,
            risk_level=item.risk_level,
            policy_decision=item.policy_decision,
            simulation_findings=item.simulation_findings,
        )
        actions.append(plan_action)

    plan = RemediationPlan(
        plan_id=plan_id,
        tenant_id=context.tenant_id,
        title=request.title,
        description=request.description,
        incident_id=request.incident_id,
        proposal_id=request.proposal_id,
        actions=actions,
        metadata=dict(request.metadata),
    )

    try:
        service.register_plan(plan)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc

    return _plan_to_response(plan, service)


@app.post(
    "/api/v1/remediations/plans/sample",
    response_model=RemediationPlanResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["remediation"],
    summary="Create a sample multi-action remediation plan for demonstration",
)
def create_sample_remediation_plan(
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_remediation_service),
) -> RemediationPlanResponse:
    """
    Create a pre-configured sample multi-action plan combining Kubernetes deployment
    and simulated host service operations with dependencies and compensation.
    """
    roles = set(context.roles)
    if not (roles & {"operator", "admin"}):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Caller roles {context.roles} are not authorized to create sample remediation plans.",
        )

    plan = service.create_sample_plan(
        tenant_id=context.tenant_id,
        operator_id=context.user_id,
    )
    return _plan_to_response(plan, service)


@app.post(
    "/api/v1/remediations/plans/{plan_id}/execute",
    response_model=RemediationPlanResponse,
    tags=["remediation"],
    summary="Execute a multi-action remediation plan through M1 Orchestration",
)
def execute_remediation_plan_endpoint(
    plan_id: str,
    request: RemediationPlanExecuteRequest = RemediationPlanExecuteRequest(),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_remediation_service),
) -> RemediationPlanResponse:
    """
    Execute a multi-action remediation plan through the governed M1 Orchestration pipeline.
    Dispatches actions through ExecutionController with full risk, policy, approval, and simulation validation.
    Host operations execute via SimulatedHostTransportAdapter (live actuation default-deny).
    """
    roles = set(context.roles)
    if not (roles & {"operator", "admin"}):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Caller roles {context.roles} are not authorized to execute remediation plans.",
        )

    plan = service.get_plan(plan_id, context.tenant_id)
    if plan is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Remediation plan '{plan_id}' not found.",
        )

    try:
        service.execute_multi_action_remediation(
            plan,
            auto_compensate_on_failure=request.auto_compensate_on_failure,
            task_id=plan.task_id or plan.plan_id,
        )
    except Exception as exc:
        logger.exception("Remediation plan execution failed: %s", exc)
        plan.status = RemediationPlanStatus.FAILED
        plan.reasons.append(str(exc))

    return _plan_to_response(plan, service)


@app.post(
    "/api/v1/remediations/plans/{plan_id}/actions/{action_id}/approve",
    response_model=RemediationPlanResponse,
    tags=["remediation"],
    summary="Approve a remediation plan action awaiting approval",
)
def approve_remediation_plan_action(
    plan_id: str,
    action_id: str,
    body: ApprovalActionRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_remediation_service),
    approval_service: ApprovalService = Depends(get_approval_service),
) -> RemediationPlanResponse:
    """
    Approve an individual action in a remediation plan. Validates identity and tenant.
    Updates the action approval status and permits execution during plan dispatch.
    """
    roles = set(context.roles)
    if not (roles & {"operator", "admin"}):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Caller roles {context.roles} are not authorized to approve remediation actions.",
        )

    if body.approver_id and body.approver_id != context.user_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Authenticated identity '{context.user_id}' cannot approve on behalf of '{body.approver_id}'.",
        )

    plan = service.get_plan(plan_id, context.tenant_id)
    if plan is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Plan '{plan_id}' not found.")

    target_action = next((a for a in plan.actions if a.action_id == action_id), None)
    if target_action is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Action '{action_id}' not found in plan '{plan_id}'.")

    # If linked to ApprovalService, approve it there
    if target_action.approval_id:
        try:
            approval_service.approve(
                approval_id=target_action.approval_id,
                approver_id=context.user_id,
                comment=body.comment,
                tenant_id=context.tenant_id,
            )
        except (KeyError, ValueError) as exc:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc

    target_action.approval_status = "APPROVED"
    target_action.approved_by = context.user_id
    target_action.status = PlanActionStatus.VALIDATED
    target_action.approval_signature = target_action.calculate_signature()
    plan.material_content_signature = plan.calculate_content_signature()

    # If all actions now approved/validated, advance plan status from AWAITING_APPROVAL
    if plan.status == RemediationPlanStatus.AWAITING_APPROVAL:
        all_actions_ready = all(
            a.status in (PlanActionStatus.PLANNED, PlanActionStatus.VALIDATED, PlanActionStatus.COMPLETED)
            and a.approval_status != "PENDING"
            for a in plan.actions
        )
        if all_actions_ready:
            plan.status = RemediationPlanStatus.VALIDATED

    return _plan_to_response(plan, service)


@app.post(
    "/api/v1/remediations/plans/{plan_id}/actions/{action_id}/reject",
    response_model=RemediationPlanResponse,
    tags=["remediation"],
    summary="Reject a remediation plan action awaiting approval",
)
def reject_remediation_plan_action(
    plan_id: str,
    action_id: str,
    body: ApprovalActionRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_remediation_service),
    approval_service: ApprovalService = Depends(get_approval_service),
) -> RemediationPlanResponse:
    """
    Reject an individual action in a remediation plan. Validates identity and tenant.
    Blocks the action and halts plan forward progress.
    """
    roles = set(context.roles)
    if not (roles & {"operator", "admin"}):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Caller roles {context.roles} are not authorized to reject remediation actions.",
        )

    if body.approver_id and body.approver_id != context.user_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Authenticated identity '{context.user_id}' cannot reject on behalf of '{body.approver_id}'.",
        )

    plan = service.get_plan(plan_id, context.tenant_id)
    if plan is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Plan '{plan_id}' not found.")

    target_action = next((a for a in plan.actions if a.action_id == action_id), None)
    if target_action is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Action '{action_id}' not found in plan '{plan_id}'.")

    if target_action.approval_id:
        try:
            approval_service.reject(
                approval_id=target_action.approval_id,
                approver_id=context.user_id,
                comment=body.comment,
                tenant_id=context.tenant_id,
            )
        except (KeyError, ValueError) as exc:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc

    target_action.approval_status = "REJECTED"
    target_action.rejected_by = context.user_id
    target_action.status = PlanActionStatus.BLOCKED
    target_action.error = f"Rejected by approver {context.user_id}: {body.comment}"
    plan.status = RemediationPlanStatus.BLOCKED
    plan.reasons.append(f"Action {action_id} rejected by {context.user_id}.")

    return _plan_to_response(plan, service)


@app.post(
    "/api/v1/remediations/plans/{plan_id}/verify-audit",
    response_model=RemediationPlanAuditVerificationResponse,
    tags=["remediation"],
    summary="Cryptographically verify signed host audit envelopes for a remediation plan",
)
def verify_remediation_plan_audit(
    plan_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_remediation_service),
) -> RemediationPlanAuditVerificationResponse:
    """
    Verify the cryptographic Ed25519 signatures and identity bindings on all signed audit
    envelopes generated during plan execution. Strictly tenant-scoped.
    """
    try:
        ver_result = service.verify_plan_audit_lineage(plan_id, context.tenant_id)
        return RemediationPlanAuditVerificationResponse(**ver_result)
    except KeyError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception("Failed to verify audit lineage for plan %s: %s", plan_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to verify audit lineage: {exc}",
        ) from exc


@app.post(
    "/api/v1/remediations/plans/from-incident",
    response_model=RemediationPlanResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["remediation"],
    summary="Create a governed remediation plan from a host incident analysis",
)
async def create_remediation_plan_from_incident(
    request: RemediationPlanFromIncidentRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    remediation_service=Depends(get_remediation_service),
    analysis_service: HostIncidentAnalysisService = Depends(get_host_incident_analysis_service),
) -> RemediationPlanResponse:
    """
    Translates a supported incident hypothesis or unverified analysis into a governed
    remediation or investigation plan. Preserves evidence provenance and enforces safe action eligibility.
    """
    roles = set(context.roles)
    if not (roles & {"operator", "admin"}):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Caller roles {context.roles} are not authorized to create remediation plans from incident analyses.",
        )

    analysis = None
    if request.analysis is not None:
        from jarvis.domain.host_incident import HostIncidentAnalysis
        try:
            analysis = HostIncidentAnalysis.model_validate(request.analysis)
        except Exception as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"Invalid analysis payload: {exc}",
            ) from exc
        if analysis.tenant_id != context.tenant_id:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Analysis tenant '{analysis.tenant_id}' does not match authenticated tenant '{context.tenant_id}'.",
            )
    elif request.analysis_id:
        caller_role = context.roles[0] if context.roles else "operator"
        analysis = await analysis_service.get_analysis(
            tenant_id=context.tenant_id,
            analysis_id=request.analysis_id,
            caller_role=caller_role,
        )
        if analysis is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Incident analysis '{request.analysis_id}' not found for tenant '{context.tenant_id}'.",
            )
    else:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Either analysis_id or analysis payload must be provided.",
        )

    try:
        plan = remediation_service.create_plan_from_incident_analysis(
            tenant_id=context.tenant_id,
            analysis=analysis,
            hypothesis_id=request.hypothesis_id,
            operator_id=context.user_id,
            force_investigation=request.force_investigation,
            title=request.title,
            description=request.description,
        )
        return _plan_to_response(plan, remediation_service)
    except TenantMismatchError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
    except KeyError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception("Failed to create remediation plan from incident %s: %s", request.analysis_id, exc)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Failed to create remediation plan: {exc}",
        ) from exc


@app.post(
    "/api/v1/remediations/plans/{plan_id}/assess-risk",
    response_model=RemediationPlanResponse,
    tags=["remediation"],
    summary="Assess risk for all actions in a remediation plan using RiskEngine",
)
def assess_remediation_plan_risk(
    plan_id: str,
    request: RemediationPlanAssessRiskRequest = RemediationPlanAssessRiskRequest(),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    remediation_service=Depends(get_remediation_service),
) -> RemediationPlanResponse:
    """
    Evaluates action-level and plan-level risk using the authoritative RiskEngine.
    Identifies protected-resource restrictions and establishes human approval requirements.
    """
    roles = set(context.roles)
    if not (roles & {"operator", "admin"}):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Caller roles {context.roles} are not authorized to assess remediation plan risk.",
        )

    try:
        plan = remediation_service.assess_plan_risk(
            plan_id,
            context.tenant_id,
            environment=request.environment,
        )
        return _plan_to_response(plan, remediation_service)
    except KeyError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc


@app.post(
    "/api/v1/remediations/plans/{plan_id}/simulate",
    response_model=RemediationPlanResponse,
    tags=["remediation"],
    summary="Simulate dry-run validation for all actions in a remediation plan",
)
def simulate_remediation_plan(
    plan_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    remediation_service=Depends(get_remediation_service),
) -> RemediationPlanResponse:
    """
    Performs deterministic dry-run validation without infrastructure mutation.
    """
    roles = set(context.roles)
    if not (roles & {"operator", "admin"}):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Caller roles {context.roles} are not authorized to simulate remediation plans.",
        )

    try:
        plan = remediation_service.simulate_plan(
            plan_id,
            context.tenant_id,
        )
        return _plan_to_response(plan, remediation_service)
    except KeyError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc


@app.post(
    "/api/v1/remediations/plans/{plan_id}/verify-outcome",
    response_model=RemediationPlanOutcomeVerificationResponse,
    tags=["remediation"],
    summary="Verify remediation plan outcomes against fresh observations",
)
def verify_remediation_plan_outcome_endpoint(
    plan_id: str,
    request: RemediationPlanOutcomeVerificationRequest = RemediationPlanOutcomeVerificationRequest(),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    remediation_service=Depends(get_remediation_service),
    observation_service: HostObservationService = Depends(get_host_observation_service),
) -> RemediationPlanOutcomeVerificationResponse:
    """
    Deterministically evaluates expected postconditions against fresh observations from HostObservationService.
    Distinguishes verified success, verified failure, unknown outcome, and stale evidence.
    """
    caller_role = context.roles[0] if context.roles else "operator"
    try:
        plan = remediation_service.verify_plan_outcome_sync(
            plan_id,
            context.tenant_id,
            observation_service=observation_service,
            caller_role=caller_role,
            timeout_seconds=request.timeout_seconds,
        )
        all_satisfied = (plan.verification_status == OutcomeVerificationStatus.VERIFIED_SUCCESS.value)
        return RemediationPlanOutcomeVerificationResponse(
            plan_id=plan.plan_id,
            tenant_id=plan.tenant_id,
            verification_status=plan.verification_status or "UNVERIFIED",
            verification_summary=plan.verification_summary or "",
            all_postconditions_satisfied=all_satisfied,
            results=[
                r.model_dump() if hasattr(r, "model_dump") else (r if isinstance(r, dict) else {"message": str(r)})
                for r in plan.verification_results
            ],
        )
    except KeyError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception("Outcome verification failed for plan %s: %s", plan_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Outcome verification failed: {exc}",
        ) from exc


# ---------------------------------------------------------------------------
# M10.2: Read-Only Host Telemetry & Observable State Probing Endpoints
# ---------------------------------------------------------------------------

def _to_service_observation_response(svc: ServiceObservation) -> ServiceObservationResponse:
    return ServiceObservationResponse(
        service_name=svc.service_name,
        state=svc.state.value if hasattr(svc.state, "value") else str(svc.state),
        sub_state=svc.sub_state,
        pid=svc.pid,
        message=svc.message,
        last_changed_at=svc.last_changed_at.isoformat() if svc.last_changed_at else None,
        error_details=svc.error_details,
    )


def _to_host_observation_response(obs: HostObservation) -> HostObservationResponse:
    err_cat = obs.error_category.value if obs.error_category and hasattr(obs.error_category, "value") else (str(obs.error_category) if obs.error_category else None)
    status_val = obs.overall_status.value if hasattr(obs.overall_status, "value") else str(obs.overall_status)
    return HostObservationResponse(
        observation_id=obs.observation_id,
        tenant_id=obs.tenant_id,
        host_id=obs.host_id,
        hostname=obs.hostname,
        environment=obs.environment,
        reachability=obs.reachability.value if hasattr(obs.reachability, "value") else str(obs.reachability),
        overall_status=status_val,
        status=status_val,
        health_indicators=HostHealthIndicatorsResponse(
            cpu_utilization_percent=obs.health_indicators.cpu_utilization_percent,
            memory_utilization_percent=obs.health_indicators.memory_utilization_percent,
            disk_utilization_percent=obs.health_indicators.disk_utilization_percent,
            load_average=obs.health_indicators.load_average,
            supervisor_responsive=obs.health_indicators.supervisor_responsive,
            extra_metrics=obs.health_indicators.extra_metrics,
        ),
        services={
            s_name: _to_service_observation_response(s)
            for s_name, s in obs.services.items()
        },
        provenance=HostObservationProvenanceResponse(
            source=obs.provenance.source,
            provider=obs.provenance.provider,
            collector_version=obs.provenance.collector_version,
            collected_at=obs.provenance.collected_at.isoformat(),
            recorded_at=obs.provenance.recorded_at.isoformat(),
            correlation_id=obs.provenance.correlation_id,
            verified=obs.provenance.verified,
        ),
        collected_at=obs.collected_at.isoformat(),
        collection_duration_ms=obs.collection_duration_ms,
        is_fresh=obs.is_fresh if not callable(obs.is_fresh) else obs.is_fresh(),
        stale_threshold_seconds=obs.stale_threshold_seconds,
        error_category=err_cat,
        error_message=obs.error_message,
        diagnostic_details=obs.diagnostic_details if isinstance(obs.diagnostic_details, dict) else ({"message": obs.diagnostic_details} if obs.diagnostic_details else {}),
        is_simulated=obs.is_simulated,
    )


@app.post(
    "/api/v1/hosts/{host_id}/observe",
    response_model=HostObservationResponse,
    tags=["hosts", "telemetry"],
    summary="Trigger a read-only host telemetry probe",
)
async def observe_host(
    host_id: str,
    body: HostObservationRequest = HostObservationRequest(),
    x_correlation_id: str | None = Header(default=None, alias="X-Correlation-ID"),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_host_observation_service),
) -> HostObservationResponse:
    """
    Perform a read-only probe of host reachability, health indicators, and services.
    Enforces tenant boundaries and audit emission. Completely non-mutating.
    """
    caller_role = context.roles[0] if context.roles else "viewer"
    effective_corr_id = body.correlation_id or x_correlation_id
    try:
        obs = await service.observe_host(
            tenant_id=context.tenant_id,
            host_id=host_id,
            caller_role=caller_role,
            caller_id=context.user_id,
            correlation_id=effective_corr_id,
            expected_environment=body.expected_environment,
            timeout_seconds=body.timeout_seconds,
        )
        return _to_host_observation_response(obs)
    except HostNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except HostUnauthorizedError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
    except HostUnavailableError as exc:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception("Unexpected error observing host %s: %s", host_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Host observation failed: {exc}",
        ) from exc


@app.get(
    "/api/v1/hosts/{host_id}/observations/latest",
    response_model=HostObservationResponse,
    tags=["hosts", "telemetry"],
    summary="Get the latest cached observation for a host",
)
async def get_latest_host_observation(
    host_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_host_observation_service),
) -> HostObservationResponse:
    """
    Retrieve the latest cached observation for a host within the tenant boundary.
    """
    caller_role = context.roles[0] if context.roles else "viewer"
    try:
        obs = service.get_latest_observation(
            tenant_id=context.tenant_id,
            host_id=host_id,
            caller_role=caller_role,
        )
        if asyncio.iscoroutine(obs):
            obs = await obs
        if obs is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"No observation found for host '{host_id}'.",
            )
        return _to_host_observation_response(obs)
    except HostNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except HostUnauthorizedError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Unexpected error getting latest observation for host %s: %s", host_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to retrieve host observation: {exc}",
        ) from exc


@app.get(
    "/api/v1/hosts/{host_id}/services/{service_name}/observation",
    response_model=ServiceObservationResponse,
    tags=["hosts", "telemetry"],
    summary="Probe an individual service state on a host",
)
async def observe_host_service(
    host_id: str,
    service_name: str,
    x_correlation_id: str | None = Header(default=None, alias="X-Correlation-ID"),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_host_observation_service),
) -> ServiceObservationResponse:
    """
    Probe the operational state of a single named service on a host.
    """
    caller_role = context.roles[0] if context.roles else "viewer"
    try:
        svc_obs = await service.observe_service(
            tenant_id=context.tenant_id,
            host_id=host_id,
            service_name=service_name,
            caller_role=caller_role,
            caller_id=context.user_id,
            correlation_id=x_correlation_id,
        )
        return _to_service_observation_response(svc_obs)
    except HostNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except HostUnauthorizedError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception("Unexpected error probing service %s on host %s: %s", service_name, host_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Service observation failed: {exc}",
        ) from exc


@app.get(
    "/api/v1/hosts/observations",
    response_model=HostObservationListResponse,
    tags=["hosts", "telemetry"],
    summary="List all cached host observations for current tenant",
)
async def list_host_observations(
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service=Depends(get_host_observation_service),
) -> HostObservationListResponse:
    """
    List all cached host telemetry snapshots for the authenticated tenant.
    """
    caller_role = context.roles[0] if context.roles else "viewer"
    try:
        observations = service.list_observations(
            tenant_id=context.tenant_id,
            caller_role=caller_role,
        )
        if asyncio.iscoroutine(observations):
            observations = await observations
        return HostObservationListResponse(
            items=[_to_host_observation_response(o) for o in observations],
            total=len(observations),
            tenant_id=context.tenant_id,
        )
    except HostUnauthorizedError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception("Unexpected error listing host observations: %s", exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to list host observations: {exc}",
        ) from exc


# ---------------------------------------------------------------------------
# M10.3: Persistent, Tenant-Isolated Host Inventory Endpoints
# ---------------------------------------------------------------------------

from jarvis.api.dependencies import get_host_repository
from jarvis.api.schemas import (
    HostListResponse,
    HostRegistrationRequest,
    HostResponse,
    HostStateTransitionResponse,
    HostStateUpdateRequest,
    HostUpdateRequest,
)
from jarvis.domain.host import (
    DuplicateHostError,
    Host,
    HostAvailabilityStatus,
    HostConcurrencyConflictError,
    HostLifecycleStatus,
)


def _to_host_response(h: Host) -> HostResponse:
    return HostResponse(
        host_id=h.host_id,
        tenant_id=h.tenant_id,
        hostname=h.hostname,
        fqdn=h.fqdn,
        ip_addresses=h.ip_addresses,
        platform=h.platform,
        environment=h.environment,
        environment_provenance=h.environment_provenance,
        lifecycle_status=str(h.lifecycle_status.value if hasattr(h.lifecycle_status, "value") else h.lifecycle_status),
        availability_status=str(h.availability_status.value if hasattr(h.availability_status, "value") else h.availability_status),
        capabilities=h.capabilities,
        enabled=h.enabled,
        inventory_version=h.inventory_version,
        stale_threshold_seconds=h.stale_threshold_seconds,
        registered_at=h.registered_at.isoformat() if hasattr(h.registered_at, "isoformat") else str(h.registered_at),
        updated_at=h.updated_at.isoformat() if hasattr(h.updated_at, "isoformat") else str(h.updated_at),
        is_stale=h.is_stale(),
        is_available_for_governed_operations=h.is_available_for_governed_operations(),
    )


@app.post(
    "/api/v1/hosts",
    response_model=HostResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["hosts", "inventory"],
    summary="Register a new host in inventory",
)
async def register_host(
    body: HostRegistrationRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    repo=Depends(get_host_repository),
) -> HostResponse:
    """
    Register a new host record in authoritative, tenant-isolated inventory.
    Only operators and admins are authorized to register hosts.
    """
    roles = set(context.roles)
    if not (roles & {"operator", "admin"}):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Forbidden: caller lacks operator or admin role to register hosts.",
        )

    host = Host(
        host_id=body.host_id,
        tenant_id=context.tenant_id,  # Authoritative server-derived tenant
        hostname=body.hostname,
        fqdn=body.fqdn,
        ip_addresses=body.ip_addresses,
        platform=body.platform,
        environment=body.environment,
        environment_provenance=body.environment_provenance,
        capabilities=body.capabilities,
        enabled=body.enabled,
        stale_threshold_seconds=body.stale_threshold_seconds,
    )

    try:
        registered = repo.register(host, actor_id=context.user_id)
        return _to_host_response(registered)
    except (DuplicateHostError, InvalidHostConfigurationError) as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    except HostUnavailableError as exc:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception("Unexpected error registering host %s: %s", body.host_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Host registration failed: {exc}",
        ) from exc


# ==============================================================================
# M10.6 — Host Incident Correlation and Root-Cause Intelligence Endpoints
# ==============================================================================

from jarvis.api.dependencies import get_host_incident_analysis_service
from jarvis.api.schemas import (
    HostDependencyImpactResponse,
    HostHistoricalIncidentRefResponse,
    HostIncidentAnalysisListResponse,
    HostIncidentAnalysisRequest,
    HostIncidentAnalysisResponse,
    HostIncidentEvidenceRefResponse,
    HostIncidentHypothesisResponse,
    HostIncidentInvestigationStepResponse,
    HostIncidentTimelineEventResponse,
)
from jarvis.domain.host_incident import HostIncidentAnalysis
from jarvis.host.incident_service import HostIncidentAnalysisService


def _to_incident_analysis_response(analysis: HostIncidentAnalysis) -> HostIncidentAnalysisResponse:
    impact_resp = None
    if analysis.dependency_impact:
        di = analysis.dependency_impact
        impact_resp = HostDependencyImpactResponse(
            target_host_id=di.target_host_id,
            has_dependencies=di.has_dependencies,
            topology_complete=di.topology_complete,
            direct_dependents=di.direct_dependents,
            transitive_dependents=di.transitive_dependents,
            dependency_paths=di.dependency_paths,
            confirmed_impacts=di.confirmed_impacts,
            inferred_impacts=di.inferred_impacts,
            notes=di.notes,
        )

    def _fmt_ts(val: Any) -> str:
        if hasattr(val, "isoformat"):
            return val.isoformat()
        return str(val) if val else ""

    def _hyp_to_resp(h: Any) -> HostIncidentHypothesisResponse:
        return HostIncidentHypothesisResponse(
            hypothesis_id=h.hypothesis_id,
            category=h.category.value if hasattr(h.category, "value") else str(h.category),
            title=h.title,
            explanation=h.explanation,
            status=h.status.value if hasattr(h.status, "value") else str(h.status),
            confidence=h.confidence,
            confidence_rationale=h.confidence_rationale,
            supporting_evidence=[
                HostIncidentEvidenceRefResponse(
                    evidence_id=ev.evidence_id,
                    source=ev.source,
                    resource_id=ev.resource_id,
                    summary=ev.summary,
                    timestamp=_fmt_ts(ev.timestamp),
                    is_direct=ev.is_direct,
                )
                for ev in h.supporting_evidence
            ],
            contradicting_evidence=h.contradicting_evidence,
            missing_evidence=h.missing_evidence,
            dependency_paths=h.dependency_paths,
            recommended_verification_steps=h.recommended_verification_steps,
        )

    return HostIncidentAnalysisResponse(
        analysis_id=analysis.analysis_id,
        tenant_id=analysis.tenant_id,
        host_id=analysis.host_id,
        incident_id=analysis.incident_id,
        hostname=analysis.hostname,
        environment=analysis.environment,
        status=analysis.status.value if hasattr(analysis.status, "value") else str(analysis.status),
        primary_category=analysis.primary_category.value if hasattr(analysis.primary_category, "value") else str(analysis.primary_category),
        confidence=analysis.confidence,
        severity=analysis.severity,
        summary=analysis.summary,
        confidence_rationale=analysis.confidence_rationale,
        timeline=[
            HostIncidentTimelineEventResponse(
                event_id=e.event_id,
                source_timestamp=_fmt_ts(e.source_timestamp),
                event_type=e.event_type,
                resource_id=e.resource_id,
                description=e.description,
                severity=e.severity,
                source=e.source,
            )
            for e in analysis.timeline
        ],
        hypotheses=[_hyp_to_resp(h) for h in analysis.hypotheses],
        selected_hypothesis=_hyp_to_resp(analysis.selected_hypothesis) if analysis.selected_hypothesis else None,
        affected_resources=analysis.affected_resources,
        dependency_paths=analysis.dependency_paths,
        dependency_impact=impact_resp,
        observation_refs=[
            HostIncidentEvidenceRefResponse(
                evidence_id=r.evidence_id,
                source=r.source,
                resource_id=r.resource_id,
                summary=r.summary,
                timestamp=_fmt_ts(r.timestamp),
                is_direct=r.is_direct,
            )
            for r in analysis.observation_refs
        ],
        health_assessment_ids=analysis.health_assessment_ids,
        historical_incidents=[
            HostHistoricalIncidentRefResponse(
                incident_id=i.incident_id,
                title=i.title,
                similarity_score=i.similarity_score,
                relevance_rationale=i.relevance_rationale,
                is_verified_root_cause=i.is_verified_root_cause,
            )
            for i in analysis.historical_incidents
        ],
        recommended_actions=[
            HostIncidentInvestigationStepResponse(
                step_id=rec.step_id,
                action_type=rec.action_type,
                title=rec.title,
                description=rec.description,
                triggering_evidence=rec.triggering_evidence,
                uncertainties=rec.uncertainties,
                affected_resources=rec.affected_resources,
                required_role=rec.required_role,
                requires_approval=rec.requires_approval,
                requires_simulation=rec.requires_simulation,
                is_governed_action=rec.is_governed_action,
                governance_note=rec.governance_note,
            )
            for rec in analysis.recommended_actions
        ],
        is_simulated=analysis.is_simulated,
        analyzed_at=_fmt_ts(analysis.analyzed_at),
        created_at=_fmt_ts(analysis.created_at),
        updated_at=_fmt_ts(analysis.updated_at),
    )


@app.post(
    "/api/v1/hosts/{host_id}/incident-analyses",
    response_model=HostIncidentAnalysisResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["hosts", "incidents"],
    summary="Correlate host incident evidence and formulate root-cause hypotheses",
)
async def request_host_incident_analysis(
    host_id: str,
    request: HostIncidentAnalysisRequest = HostIncidentAnalysisRequest(),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: HostIncidentAnalysisService = Depends(get_host_incident_analysis_service),
) -> HostIncidentAnalysisResponse:
    """
    Perform deterministic host incident correlation and formulate competing root-cause hypotheses.
    Requires operator or admin role. Diagnosis is NOT execution authorization.
    """
    roles = set(context.roles)
    if not (roles & {"admin", "operator"}):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Caller roles {context.roles} are not authorized to trigger host incident analyses.",
        )
    caller_role = context.roles[0] if context.roles else "operator"
    try:
        analysis = await service.correlate_host_incident(
            tenant_id=context.tenant_id,
            host_id=host_id,
            caller_role=caller_role,
            caller_id=context.user_id or "system",
            incident_id=request.incident_id,
            force_refresh=request.force_refresh,
            window_seconds=request.window_seconds,
            correlation_id=request.correlation_id,
        )
        return _to_incident_analysis_response(analysis)
    except HostNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except HostUnauthorizedError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
    except HostUnavailableError as exc:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception("Host incident correlation failed for %s: %s", host_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Host incident correlation failed: {exc}",
        ) from exc


@app.get(
    "/api/v1/hosts/{host_id}/incident-analyses/latest",
    response_model=HostIncidentAnalysisResponse,
    tags=["hosts", "incidents"],
    summary="Get latest incident analysis for a host",
)
async def get_latest_host_incident_analysis(
    host_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: HostIncidentAnalysisService = Depends(get_host_incident_analysis_service),
) -> HostIncidentAnalysisResponse:
    """
    Retrieve the most recent incident analysis for a host within caller's tenant.
    """
    caller_role = context.roles[0] if context.roles else "viewer"
    try:
        analysis = await service.get_latest_analysis_for_host(
            tenant_id=context.tenant_id,
            host_id=host_id,
            caller_role=caller_role,
        )
        if analysis is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"No incident analysis found for host '{host_id}' in tenant '{context.tenant_id}'.",
            )
        return _to_incident_analysis_response(analysis)
    except HostNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except HostUnauthorizedError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Failed to retrieve latest incident analysis for %s: %s", host_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to retrieve latest incident analysis: {exc}",
        ) from exc


@app.get(
    "/api/v1/hosts/incident-analyses/{analysis_id}/hypotheses",
    response_model=list[HostIncidentHypothesisResponse],
    tags=["hosts", "incidents"],
    summary="Inspect competing hypotheses and evidence for an incident analysis",
)
async def get_host_incident_hypotheses(
    analysis_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: HostIncidentAnalysisService = Depends(get_host_incident_analysis_service),
) -> list[HostIncidentHypothesisResponse]:
    """
    Inspect competing hypotheses, supporting evidence, contradicting evidence, and missing evidence.
    """
    caller_role = context.roles[0] if context.roles else "viewer"
    analysis = await service.get_analysis(
        tenant_id=context.tenant_id,
        analysis_id=analysis_id,
        caller_role=caller_role,
    )
    if analysis is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Incident analysis '{analysis_id}' not found for tenant '{context.tenant_id}'.",
        )
    resp = _to_incident_analysis_response(analysis)
    return resp.hypotheses


@app.get(
    "/api/v1/hosts/incident-analyses/{analysis_id}/impact",
    response_model=dict,
    tags=["hosts", "incidents"],
    summary="Retrieve dependency impact and recommendations for an incident analysis",
)
async def get_host_incident_impact_and_recommendations(
    analysis_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: HostIncidentAnalysisService = Depends(get_host_incident_analysis_service),
) -> dict:
    """
    Retrieve dependency blast radius and governed advisory recommendations.
    """
    caller_role = context.roles[0] if context.roles else "viewer"
    analysis = await service.get_analysis(
        tenant_id=context.tenant_id,
        analysis_id=analysis_id,
        caller_role=caller_role,
    )
    if analysis is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Incident analysis '{analysis_id}' not found for tenant '{context.tenant_id}'.",
        )
    resp = _to_incident_analysis_response(analysis)
    return {
        "analysis_id": resp.analysis_id,
        "host_id": resp.host_id,
        "affected_resources": resp.affected_resources,
        "dependency_paths": resp.dependency_paths,
        "dependency_impact": resp.dependency_impact.model_dump() if resp.dependency_impact else None,
        "recommended_actions": [r.model_dump() for r in resp.recommended_actions],
    }


@app.get(
    "/api/v1/hosts/incident-analyses/{analysis_id}",
    response_model=HostIncidentAnalysisResponse,
    tags=["hosts", "incidents"],
    summary="Get host incident analysis by ID",
)
async def get_host_incident_analysis_by_id(
    analysis_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: HostIncidentAnalysisService = Depends(get_host_incident_analysis_service),
) -> HostIncidentAnalysisResponse:
    """
    Retrieve a specific host incident analysis by ID within caller's tenant.
    """
    caller_role = context.roles[0] if context.roles else "viewer"
    try:
        analysis = await service.get_analysis(
            tenant_id=context.tenant_id,
            analysis_id=analysis_id,
            caller_role=caller_role,
        )
        if analysis is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Incident analysis '{analysis_id}' not found for tenant '{context.tenant_id}'.",
            )
        return _to_incident_analysis_response(analysis)
    except HostNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except HostUnauthorizedError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Failed to retrieve incident analysis %s: %s", analysis_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to retrieve incident analysis: {exc}",
        ) from exc


@app.get(
    "/api/v1/hosts/incident-analyses",
    response_model=HostIncidentAnalysisListResponse,
    tags=["hosts", "incidents"],
    summary="List host incident analyses for tenant",
)
@app.get(
    "/api/v1/hosts/incidents/analyses",
    response_model=HostIncidentAnalysisListResponse,
    include_in_schema=False,
)
async def list_host_incident_analyses(
    host_id: str | None = None,
    status: str | None = None,
    limit: int = 50,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: HostIncidentAnalysisService = Depends(get_host_incident_analysis_service),
) -> HostIncidentAnalysisListResponse:
    """
    List host incident analyses for the caller's tenant in reverse chronological order.
    """
    caller_role = context.roles[0] if context.roles else "viewer"
    try:
        analyses = await service.list_analyses(
            tenant_id=context.tenant_id,
            host_id=host_id,
            status=status,
            limit=limit,
            caller_role=caller_role,
        )
        return HostIncidentAnalysisListResponse(
            items=[_to_incident_analysis_response(a) for a in analyses],
            total=len(analyses),
            tenant_id=context.tenant_id,
        )
    except HostUnauthorizedError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception("Failed to list incident analyses for tenant %s: %s", context.tenant_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to list incident analyses: {exc}",
        ) from exc


@app.get(
    "/api/v1/hosts/{host_id}",
    response_model=HostResponse,
    tags=["hosts", "inventory"],
    summary="Get host details by ID within tenant",
)
async def get_host(
    host_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    repo=Depends(get_host_repository),
) -> HostResponse:
    """
    Retrieve authoritative host metadata strictly scoped to authenticated tenant.
    """
    try:
        host = repo.get(host_id, tenant_id=context.tenant_id)
        if host is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Host '{host_id}' not found for tenant '{context.tenant_id}'.",
            )
        return _to_host_response(host)
    except HostUnavailableError as exc:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)) from exc
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Unexpected error retrieving host %s: %s", host_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to retrieve host: {exc}",
        ) from exc


@app.get(
    "/api/v1/hosts",
    response_model=HostListResponse,
    tags=["hosts", "inventory"],
    summary="List hosts for authenticated tenant",
)
async def list_hosts(
    environment: str | None = None,
    enabled_only: bool = False,
    lifecycle_status: str | None = None,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    repo=Depends(get_host_repository),
) -> HostListResponse:
    """
    List all hosts within the authenticated tenant boundary with optional filters.
    """
    try:
        hosts = repo.list_for_tenant(
            context.tenant_id,
            environment=environment,
            enabled_only=enabled_only,
            lifecycle_status=lifecycle_status,
        )
        return HostListResponse(
            items=[_to_host_response(h) for h in hosts],
            total=len(hosts),
            tenant_id=context.tenant_id,
        )
    except HostUnavailableError as exc:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception("Unexpected error listing hosts: %s", exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to list hosts: {exc}",
        ) from exc


@app.patch(
    "/api/v1/hosts/{host_id}",
    response_model=HostResponse,
    tags=["hosts", "inventory"],
    summary="Update permitted host metadata",
)
async def update_host(
    host_id: str,
    body: HostUpdateRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    repo=Depends(get_host_repository),
) -> HostResponse:
    """
    Update permitted host inventory metadata with optimistic concurrency check.
    """
    roles = set(context.roles)
    if not (roles & {"operator", "admin"}):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Forbidden: caller lacks operator or admin role to update hosts.",
        )

    try:
        existing = repo.get(host_id, tenant_id=context.tenant_id)
        if existing is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Host '{host_id}' not found for tenant '{context.tenant_id}'.",
            )

        updated_dict = existing.model_dump()
        if body.hostname is not None:
            updated_dict["hostname"] = body.hostname
        if body.fqdn is not None:
            updated_dict["fqdn"] = body.fqdn
        if body.ip_addresses is not None:
            updated_dict["ip_addresses"] = body.ip_addresses
        if body.platform is not None:
            updated_dict["platform"] = body.platform
        if body.environment is not None:
            updated_dict["environment"] = body.environment
        if body.capabilities is not None:
            updated_dict["capabilities"] = body.capabilities
        if body.stale_threshold_seconds is not None:
            updated_dict["stale_threshold_seconds"] = body.stale_threshold_seconds

        updated_host = Host.model_validate(updated_dict)
        res = repo.update(
            updated_host,
            expected_version=body.expected_version,
            actor_id=context.user_id,
        )
        return _to_host_response(res)
    except HostNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except HostConcurrencyConflictError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    except (DuplicateHostError, InvalidHostConfigurationError) as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    except HostUnavailableError as exc:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)) from exc
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Unexpected error updating host %s: %s", host_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Host update failed: {exc}",
        ) from exc


@app.post(
    "/api/v1/hosts/{host_id}/state",
    response_model=HostResponse,
    tags=["hosts", "inventory"],
    summary="Update administrative state of a host",
)
async def update_host_state(
    host_id: str,
    body: HostStateUpdateRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    repo=Depends(get_host_repository),
) -> HostResponse:
    """
    Update administrative enabled, lifecycle, or availability status of a host.
    """
    roles = set(context.roles)
    if not (roles & {"operator", "admin"}):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Forbidden: caller lacks operator or admin role.",
        )

    try:
        host = repo.get(host_id, tenant_id=context.tenant_id)
        if host is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Host '{host_id}' not found for tenant '{context.tenant_id}'.",
            )

        if body.enabled is not None:
            host = repo.set_enabled(host_id, body.enabled, tenant_id=context.tenant_id, actor_id=context.user_id)
        if body.lifecycle_status is not None:
            host = repo.set_lifecycle_status(host_id, body.lifecycle_status, tenant_id=context.tenant_id, actor_id=context.user_id)
        if body.availability_status is not None:
            host = repo.set_availability_status(host_id, body.availability_status, tenant_id=context.tenant_id, actor_id=context.user_id)

        return _to_host_response(host)
    except HostNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except HostUnavailableError as exc:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)) from exc
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Unexpected error updating state for host %s: %s", host_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Host state update failed: {exc}",
        ) from exc


@app.post(
    "/api/v1/hosts/{host_id}/decommission",
    response_model=HostResponse,
    tags=["hosts", "inventory"],
    summary="Decommission a host without deleting record",
)
async def decommission_host(
    host_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    repo=Depends(get_host_repository),
) -> HostResponse:
    """
    Decommission a host: transitions lifecycle_status to DECOMMISSIONED and sets enabled=False.
    """
    roles = set(context.roles)
    if not (roles & {"operator", "admin"}):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Forbidden: caller lacks operator or admin role.",
        )

    try:
        host = repo.decommission(host_id, tenant_id=context.tenant_id, actor_id=context.user_id)
        return _to_host_response(host)
    except HostNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except HostUnavailableError as exc:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)) from exc
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Unexpected error decommissioning host %s: %s", host_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Host decommission failed: {exc}",
        ) from exc


@app.get(
    "/api/v1/hosts/{host_id}/transitions",
    response_model=list[HostStateTransitionResponse],
    tags=["hosts", "inventory"],
    summary="Get state transition audit history for a host",
)
async def get_host_transitions(
    host_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    repo=Depends(get_host_repository),
) -> list[HostStateTransitionResponse]:
    """
    Retrieve audit log of state and lifecycle transitions for a host.
    """
    try:
        # Verify host exists in tenant
        host = repo.get(host_id, tenant_id=context.tenant_id)
        if host is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Host '{host_id}' not found for tenant '{context.tenant_id}'.",
            )
        transitions = repo.get_state_transitions(host_id, tenant_id=context.tenant_id)
        return [
            HostStateTransitionResponse(
                transition_id=t["transition_id"],
                tenant_id=t["tenant_id"],
                host_id=t["host_id"],
                transition_type=t["transition_type"],
                from_state=t.get("from_state"),
                to_state=t.get("to_state"),
                actor_id=t.get("actor_id"),
                details=t.get("details", {}),
                created_at=t["created_at"],
            )
            for t in transitions
        ]
    except HostNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except HostUnavailableError as exc:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)) from exc
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Unexpected error getting transitions for host %s: %s", host_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to get host transitions: {exc}",
        ) from exc


# ---------------------------------------------------------------------------
# M10.4: Governed Host Discovery and Reconciliation Endpoints
# ---------------------------------------------------------------------------

from jarvis.api.dependencies import get_host_discovery_service
from jarvis.api.schemas import (
    HostDiscoveryRunListResponse,
    HostDiscoveryRunResponse,
    HostDiscoveryScanRequest,
    HostReconciliationActionResponse,
    HostReconciliationApplyRequest,
    HostReconciliationPlanGenerateRequest,
    HostReconciliationPlanListResponse,
    HostReconciliationPlanResponse,
)
from jarvis.host.discovery import DiscoveryRun, HostDiscoveryOptions
from jarvis.host.discovery_service import HostDiscoveryService
from jarvis.host.reconciliation import HostReconciliationPlan


def _to_discovery_run_response(run: DiscoveryRun) -> HostDiscoveryRunResponse:
    return HostDiscoveryRunResponse(
        run_id=run.run_id,
        tenant_id=run.tenant_id,
        provider_type=run.provider_type,
        status=run.status.value if hasattr(run.status, "value") else str(run.status),
        started_at=run.started_at.isoformat() if hasattr(run.started_at, "isoformat") else str(run.started_at),
        completed_at=(
            run.completed_at.isoformat()
            if run.completed_at and hasattr(run.completed_at, "isoformat")
            else (str(run.completed_at) if run.completed_at else None)
        ),
        total_discovered=run.total_discovered,
        discovered_hosts=[
            h.model_dump(mode="json")
            if hasattr(h, "model_dump")
            else (h.to_dict() if hasattr(h, "to_dict") else dict(h))
            for h in run.discovered_hosts
        ],
        diagnostics=run.diagnostics,
        is_truncated=run.is_truncated,
        pagination_token=run.pagination_token,
        options=run.options,
        error_message=run.error_message,
    )


def _to_reconciliation_plan_response(plan: HostReconciliationPlan) -> HostReconciliationPlanResponse:
    return HostReconciliationPlanResponse(
        plan_id=plan.plan_id,
        tenant_id=plan.tenant_id,
        run_id=plan.run_id,
        status=plan.status.value if hasattr(plan.status, "value") else str(plan.status),
        created_at=plan.created_at.isoformat() if hasattr(plan.created_at, "isoformat") else str(plan.created_at),
        applied_at=(
            plan.applied_at.isoformat()
            if plan.applied_at and hasattr(plan.applied_at, "isoformat")
            else (str(plan.applied_at) if plan.applied_at else None)
        ),
        applied_by=plan.applied_by,
        summary=plan.summary,
        proposed_actions=[
            HostReconciliationActionResponse(
                item_id=a.item_id,
                action_type=a.action_type.value if hasattr(a.action_type, "value") else str(a.action_type),
                host_id=a.host_id,
                hostname=a.hostname,
                existing_version=a.existing_version,
                field_diffs=a.field_diffs,
                description=a.description,
                discovered_host=(
                    a.discovered_host.model_dump(mode="json")
                    if a.discovered_host and hasattr(a.discovered_host, "model_dump")
                    else (a.discovered_host.to_dict() if a.discovered_host and hasattr(a.discovered_host, "to_dict") else a.discovered_host)
                ),
                existing_host=(
                    a.existing_host.model_dump(mode="json")
                    if a.existing_host and hasattr(a.existing_host, "model_dump")
                    else (a.existing_host.to_dict() if a.existing_host and hasattr(a.existing_host, "to_dict") else a.existing_host)
                ),
            )
            for a in plan.proposed_actions
        ],
        execution_results=plan.execution_results,
    )


@app.post(
    "/api/v1/hosts/discovery/scan",
    response_model=HostDiscoveryRunResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["hosts", "discovery"],
    summary="Trigger a governed, read-only host discovery scan",
)
async def trigger_host_discovery_scan(
    request: HostDiscoveryScanRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: HostDiscoveryService = Depends(get_host_discovery_service),
) -> HostDiscoveryRunResponse:
    """
    Trigger a governed, read-only discovery sweep for hosts in the caller's tenant.
    Restricted to operator or admin roles.
    """
    roles = set(context.roles)
    if not (roles & {"admin", "operator"}):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Caller roles {context.roles} are not authorized to trigger host discovery scans.",
        )
    options = HostDiscoveryOptions(
        provider_type=request.provider_type,
        environment=request.environment,
        tags_filter=request.tags_filter,
        limit=request.limit,
        pagination_token=request.pagination_token,
        timeout_seconds=request.timeout_seconds,
    )
    try:
        run = await service.run_discovery(context.tenant_id, options=options)
        return _to_discovery_run_response(run)
    except Exception as exc:
        logger.exception("Host discovery scan failed: %s", exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Host discovery scan failed: {exc}",
        ) from exc


@app.get(
    "/api/v1/hosts/discovery/runs/{run_id}",
    response_model=HostDiscoveryRunResponse,
    tags=["hosts", "discovery"],
    summary="Get a host discovery run by ID",
)
async def get_host_discovery_run(
    run_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: HostDiscoveryService = Depends(get_host_discovery_service),
) -> HostDiscoveryRunResponse:
    """
    Retrieve details and findings of a specific discovery run for the caller's tenant.
    """
    run = await service.get_discovery_run(context.tenant_id, run_id)
    if run is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Discovery run '{run_id}' not found for tenant '{context.tenant_id}'.",
        )
    return _to_discovery_run_response(run)


@app.get(
    "/api/v1/hosts/discovery/runs",
    response_model=HostDiscoveryRunListResponse,
    tags=["hosts", "discovery"],
    summary="List host discovery runs for tenant",
)
async def list_host_discovery_runs(
    limit: int = 50,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: HostDiscoveryService = Depends(get_host_discovery_service),
) -> HostDiscoveryRunListResponse:
    """
    List host discovery sweep runs for the caller's tenant.
    """
    runs = await service.list_discovery_runs(context.tenant_id, limit=limit)
    return HostDiscoveryRunListResponse(
        items=[_to_discovery_run_response(r) for r in runs],
        total=len(runs),
        tenant_id=context.tenant_id,
    )


@app.post(
    "/api/v1/hosts/reconciliation/plans",
    response_model=HostReconciliationPlanResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["hosts", "reconciliation"],
    summary="Generate an advisory reconciliation plan from a discovery run",
)
async def generate_reconciliation_plan(
    request: HostReconciliationPlanGenerateRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: HostDiscoveryService = Depends(get_host_discovery_service),
) -> HostReconciliationPlanResponse:
    """
    Generate an advisory reconciliation plan comparing discovered hosts to authoritative inventory.
    Restricted to operator or admin roles.
    """
    roles = set(context.roles)
    if not (roles & {"admin", "operator"}):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Caller roles {context.roles} are not authorized to generate reconciliation plans.",
        )
    try:
        plan = await service.generate_reconciliation_plan(
            tenant_id=context.tenant_id,
            run_id=request.run_id,
            ignore_missing_when_filtered=request.ignore_missing_when_filtered,
        )
        return _to_reconciliation_plan_response(plan)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception("Failed to generate reconciliation plan: %s", exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to generate reconciliation plan: {exc}",
        ) from exc


@app.get(
    "/api/v1/hosts/reconciliation/plans/{plan_id}",
    response_model=HostReconciliationPlanResponse,
    tags=["hosts", "reconciliation"],
    summary="Get a reconciliation plan by ID",
)
async def get_reconciliation_plan(
    plan_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: HostDiscoveryService = Depends(get_host_discovery_service),
) -> HostReconciliationPlanResponse:
    """
    Retrieve details and proposed actions of a reconciliation plan for the caller's tenant.
    """
    plan = await service.get_reconciliation_plan(context.tenant_id, plan_id)
    if plan is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Reconciliation plan '{plan_id}' not found for tenant '{context.tenant_id}'.",
        )
    return _to_reconciliation_plan_response(plan)


@app.get(
    "/api/v1/hosts/reconciliation/plans",
    response_model=HostReconciliationPlanListResponse,
    tags=["hosts", "reconciliation"],
    summary="List reconciliation plans for tenant",
)
async def list_reconciliation_plans(
    limit: int = 50,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: HostDiscoveryService = Depends(get_host_discovery_service),
) -> HostReconciliationPlanListResponse:
    """
    List advisory reconciliation plans for the caller's tenant.
    """
    plans = await service.list_reconciliation_plans(context.tenant_id, limit=limit)
    return HostReconciliationPlanListResponse(
        items=[_to_reconciliation_plan_response(p) for p in plans],
        total=len(plans),
        tenant_id=context.tenant_id,
    )


@app.post(
    "/api/v1/hosts/reconciliation/plans/{plan_id}/apply",
    response_model=HostReconciliationPlanResponse,
    tags=["hosts", "reconciliation"],
    summary="Apply approved reconciliation actions to inventory",
)
async def apply_reconciliation_plan(
    plan_id: str,
    request: HostReconciliationApplyRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: HostDiscoveryService = Depends(get_host_discovery_service),
) -> HostReconciliationPlanResponse:
    """
    Apply approved reconciliation actions to authoritative host inventory.
    Restricted to operator or admin roles.
    """
    roles = set(context.roles)
    if not (roles & {"admin", "operator"}):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Caller roles {context.roles} are not authorized to apply reconciliation plans.",
        )
    try:
        plan = await service.apply_reconciliation_plan(
            tenant_id=context.tenant_id,
            plan_id=plan_id,
            actor_id=context.user_id or "system",
            selective_item_ids=request.selective_item_ids,
        )
        return _to_reconciliation_plan_response(plan)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception("Failed to apply reconciliation plan %s: %s", plan_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to apply reconciliation plan: {exc}",
        ) from exc


# ---------------------------------------------------------------------------
# M10.5: Host Health Intelligence and Dependency-Aware Assessment Endpoints
# ---------------------------------------------------------------------------

from jarvis.api.dependencies import get_host_health_assessment_service
from jarvis.api.schemas import (
    HostDependencyImpactResponse,
    HostHealthAssessmentListResponse,
    HostHealthAssessmentRequest,
    HostHealthAssessmentResponse,
    HostHealthRecommendationResponse,
    HostHealthSignalResponse,
    HostHistoricalIncidentRefResponse,
)
from jarvis.domain.host_health import HostHealthAssessment
from jarvis.host.health_service import HostHealthAssessmentService


def _to_health_assessment_response(assessment: HostHealthAssessment) -> HostHealthAssessmentResponse:
    impact_resp = None
    if assessment.dependency_impact:
        di = assessment.dependency_impact
        impact_resp = HostDependencyImpactResponse(
            target_host_id=di.target_host_id,
            has_dependencies=di.has_dependencies,
            topology_complete=di.topology_complete,
            direct_dependents=di.direct_dependents,
            transitive_dependents=di.transitive_dependents,
            dependency_paths=di.dependency_paths,
            confirmed_impacts=di.confirmed_impacts,
            inferred_impacts=di.inferred_impacts,
            notes=di.notes,
        )

    signals_resp = [
        HostHealthSignalResponse(
            signal_name=s.signal_name,
            status=s.status.value if hasattr(s.status, "value") else str(s.status),
            observed_value=s.observed_value,
            threshold=s.threshold,
            unit=s.unit,
            details=s.details,
        )
        for s in assessment.health_signals
    ]

    incidents_resp = [
        HostHistoricalIncidentRefResponse(
            incident_id=i.incident_id,
            title=i.title,
            severity=i.severity,
            status=i.status,
            correlation_type=i.correlation_type,
            is_verified_root_cause=i.is_verified_root_cause,
            explanation=i.explanation,
            started_at=i.started_at.isoformat() if i.started_at and hasattr(i.started_at, "isoformat") else (str(i.started_at) if i.started_at else None),
            resolved_at=i.resolved_at.isoformat() if i.resolved_at and hasattr(i.resolved_at, "isoformat") else (str(i.resolved_at) if i.resolved_at else None),
        )
        for i in assessment.historical_incidents
    ]

    recs_resp = [
        HostHealthRecommendationResponse(
            recommendation_id=r.recommendation_id,
            action_type=r.action_type,
            proposed_action=r.proposed_action,
            triggering_evidence=r.triggering_evidence,
            affected_host=r.affected_host,
            affected_dependencies=r.affected_dependencies,
            severity=r.severity,
            rationale=r.rationale,
            confidence=r.confidence,
            limitations=r.limitations,
            required_role=r.required_role,
            requires_approval=r.requires_approval,
            requires_simulation=r.requires_simulation,
            requires_further_observation=r.requires_further_observation,
        )
        for r in assessment.recommendations
    ]

    return HostHealthAssessmentResponse(
        assessment_id=assessment.assessment_id,
        tenant_id=assessment.tenant_id,
        host_id=assessment.host_id,
        hostname=assessment.hostname,
        environment=assessment.environment,
        assessed_at=assessment.assessed_at.isoformat() if hasattr(assessment.assessed_at, "isoformat") else str(assessment.assessed_at),
        classification=assessment.classification.value if hasattr(assessment.classification, "value") else str(assessment.classification),
        inventory_version=assessment.inventory_version,
        is_simulated=assessment.is_simulated,
        freshness_status=assessment.freshness_status,
        confidence=assessment.confidence,
        observation_provenance=assessment.observation_provenance or {},
        health_signals=signals_resp,
        evidence=assessment.evidence or [],
        limitations=assessment.limitations or [],
        dependency_impact=impact_resp,
        historical_incidents=incidents_resp,
        recommendations=recs_resp,
        raw_metrics=assessment.raw_metrics or {},
    )


@app.post(
    "/api/v1/hosts/{host_id}/health/assessments",
    response_model=HostHealthAssessmentResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["hosts", "health"],
    summary="Request a tenant-scoped host health assessment",
)
async def request_host_health_assessment(
    host_id: str,
    request: HostHealthAssessmentRequest = HostHealthAssessmentRequest(),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: HostHealthAssessmentService = Depends(get_host_health_assessment_service),
) -> HostHealthAssessmentResponse:
    """
    Perform a comprehensive, read-only host health assessment integrating telemetry,
    inventory versioning, context graph dependency impact, and historical incident memory.
    Restricted to operator or admin roles.
    """
    roles = set(context.roles)
    if not (roles & {"admin", "operator"}):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Caller roles {context.roles} are not authorized to request host health assessments.",
        )
    caller_role = context.roles[0] if context.roles else "operator"
    try:
        assessment = await service.assess_host_health(
            tenant_id=context.tenant_id,
            host_id=host_id,
            caller_role=caller_role,
            caller_id=context.user_id or "system",
            force_refresh=request.force_refresh,
            max_age_seconds=request.max_age_seconds,
        )
        return _to_health_assessment_response(assessment)
    except HostNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except HostUnauthorizedError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
    except HostUnavailableError as exc:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception("Host health assessment failed for %s: %s", host_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Host health assessment failed: {exc}",
        ) from exc


@app.get(
    "/api/v1/hosts/{host_id}/health/assessments/latest",
    response_model=HostHealthAssessmentResponse,
    tags=["hosts", "health"],
    summary="Get latest health assessment for a host",
)
async def get_latest_host_health_assessment(
    host_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: HostHealthAssessmentService = Depends(get_host_health_assessment_service),
) -> HostHealthAssessmentResponse:
    """
    Retrieve the most recent health assessment for the given host within the caller's tenant.
    """
    caller_role = context.roles[0] if context.roles else "viewer"
    try:
        assessment = await service.get_latest_assessment(
            tenant_id=context.tenant_id,
            host_id=host_id,
            caller_role=caller_role,
        )
        if assessment is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"No health assessment found for host '{host_id}' in tenant '{context.tenant_id}'.",
            )
        return _to_health_assessment_response(assessment)
    except HostNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except HostUnauthorizedError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Failed to retrieve latest assessment for %s: %s", host_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to retrieve latest assessment: {exc}",
        ) from exc


@app.get(
    "/api/v1/hosts/health/assessments/{assessment_id}",
    response_model=HostHealthAssessmentResponse,
    tags=["hosts", "health"],
    summary="Get host health assessment by ID",
)
async def get_host_health_assessment_by_id(
    assessment_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: HostHealthAssessmentService = Depends(get_host_health_assessment_service),
) -> HostHealthAssessmentResponse:
    """
    Retrieve a specific host health assessment by assessment ID within caller's tenant.
    """
    caller_role = context.roles[0] if context.roles else "viewer"
    assessment = await service.get_assessment(
        tenant_id=context.tenant_id,
        assessment_id=assessment_id,
        caller_role=caller_role,
    )
    if assessment is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Assessment '{assessment_id}' not found for tenant '{context.tenant_id}'.",
        )
    return _to_health_assessment_response(assessment)


@app.get(
    "/api/v1/hosts/health/assessments",
    response_model=HostHealthAssessmentListResponse,
    tags=["hosts", "health"],
    summary="List host health assessments for tenant",
)
async def list_host_health_assessments(
    host_id: str | None = None,
    classification: str | None = None,
    limit: int = 50,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: HostHealthAssessmentService = Depends(get_host_health_assessment_service),
) -> HostHealthAssessmentListResponse:
    """
    List host health assessments for the caller's tenant in reverse chronological order.
    """
    caller_role = context.roles[0] if context.roles else "viewer"
    assessments = await service.list_assessments(
        tenant_id=context.tenant_id,
        host_id=host_id,
        classification=classification,
        limit=limit,
        caller_role=caller_role,
    )
    return HostHealthAssessmentListResponse(
        items=[_to_health_assessment_response(a) for a in assessments],
        total=len(assessments),
        tenant_id=context.tenant_id,
    )


@app.get(
    "/api/v1/hosts/{host_id}/health/impact",
    response_model=HostDependencyImpactResponse,
    tags=["hosts", "health"],
    summary="Inspect dependency blast radius for a host",
)
def get_host_dependency_impact(
    host_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    service: HostHealthAssessmentService = Depends(get_host_health_assessment_service),
) -> HostDependencyImpactResponse:
    """
    Inspect dependency blast-radius analysis for a host based on the engineering context graph.
    """
    caller_role = context.roles[0] if context.roles else "viewer"
    impact = service.get_dependency_impact(
        tenant_id=context.tenant_id,
        host_id=host_id,
        caller_role=caller_role,
    )
    return HostDependencyImpactResponse(
        target_host_id=impact.target_host_id,
        has_dependencies=impact.has_dependencies,
        topology_complete=impact.topology_complete,
        direct_dependents=impact.direct_dependents,
        transitive_dependents=impact.transitive_dependents,
        dependency_paths=impact.dependency_paths,
        confirmed_impacts=impact.confirmed_impacts,
        inferred_impacts=impact.inferred_impacts,
        notes=impact.notes,
    )


# ===========================================================================
# M10.8: End-to-End Incident Lifecycle and Governed SRE Decisioning Routes
# ===========================================================================

def _lifecycle_decision_to_response(dec: IncidentDecision | None) -> IncidentDecisionResponse | None:
    if dec is None:
        return None
    return IncidentDecisionResponse(
        decision_id=dec.decision_id,
        incident_id=dec.incident_id,
        tenant_id=dec.tenant_id,
        selected_action=dec.selected_action.value,
        current_state=dec.current_state.value,
        target_state=dec.target_state.value if dec.target_state else None,
        operational_phase=dec.operational_phase,
        object_versions=dec.object_versions,
        evidence=dec.evidence,
        blocking_conditions=dec.blocking_conditions,
        required_role=dec.required_role,
        reason=dec.reason,
        decided_at=dec.decided_at.isoformat(),
    )


def _lifecycle_to_response(rec: IncidentLifecycleRecord) -> IncidentLifecycleResponse:
    closure_summary = None
    if rec.closure_summary is not None:
        closure_summary = IncidentClosureSummaryResponse(
            closed_by=rec.closure_summary.closed_by,
            closed_at=rec.closure_summary.closed_at.isoformat(),
            reason=rec.closure_summary.reason,
            verified_postconditions=rec.closure_summary.verified_postconditions,
            remediation_plan_id=rec.closure_summary.remediation_plan_id,
            analysis_id=rec.closure_summary.analysis_id,
            lessons_learned=rec.closure_summary.lessons_learned,
            evidence_summary=rec.closure_summary.evidence_summary,
        )
    transitions = [
        IncidentLifecycleTransitionResponse(
            transition_id=t.transition_id,
            from_state=t.from_state.value,
            to_state=t.to_state.value,
            actor=t.actor,
            reason=t.reason,
            trigger=t.trigger,
            details=t.details,
            timestamp=t.timestamp.isoformat(),
        )
        for t in rec.transition_history
    ]
    return IncidentLifecycleResponse(
        incident_id=rec.incident_id,
        tenant_id=rec.tenant_id,
        host_id=rec.host_id,
        environment=rec.environment,
        state=rec.state.value,
        operational_phase=rec.latest_decision.operational_phase if rec.latest_decision else None,
        version=rec.version,
        analysis_id=rec.analysis_id,
        plan_id=rec.plan_id,
        approval_id=rec.approval_id,
        task_id=rec.task_id,
        latest_decision=_lifecycle_decision_to_response(rec.latest_decision),
        transition_history=transitions,
        blocking_conditions=rec.blocking_conditions,
        closure_summary=closure_summary,
        metadata=rec.metadata,
        created_at=rec.created_at.isoformat(),
        updated_at=rec.updated_at.isoformat(),
    )


@app.post(
    "/api/v1/incidents/{incident_id}/lifecycle/start",
    response_model=IncidentLifecycleResponse,
    tags=["incident-lifecycle"],
    summary="Start or resume an incident lifecycle workflow",
)
async def start_incident_lifecycle(
    incident_id: str,
    req: IncidentLifecycleStartRequest = IncidentLifecycleStartRequest(),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    coordinator: IncidentLifecycleCoordinator = Depends(get_incident_lifecycle_coordinator),
) -> IncidentLifecycleResponse:
    caller_role = context.roles[0] if context.roles else "operator"
    actor = context.user_id or "system"
    try:
        rec = await coordinator.start_or_resume_lifecycle(
            tenant_id=context.tenant_id,
            incident_id=incident_id,
            host_id=req.host_id,
            environment=req.environment,
            actor=actor,
            caller_role=caller_role,
            metadata=req.metadata,
        )
        return _lifecycle_to_response(rec)
    except IncidentLifecycleConcurrencyError as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    except (InvalidIncidentLifecycleTransitionError, ValueError) as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))
    except UnauthorizedWorkflowActionError as e:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(e))


@app.get(
    "/api/v1/incidents/{incident_id}/lifecycle",
    response_model=IncidentLifecycleResponse,
    tags=["incident-lifecycle"],
    summary="Get current incident lifecycle record",
)
def get_incident_lifecycle(
    incident_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    coordinator: IncidentLifecycleCoordinator = Depends(get_incident_lifecycle_coordinator),
) -> IncidentLifecycleResponse:
    caller_role = context.roles[0] if context.roles else "viewer"
    try:
        rec = coordinator.get_lifecycle(
            tenant_id=context.tenant_id,
            incident_id=incident_id,
            caller_role=caller_role,
        )
    except UnauthorizedWorkflowActionError as e:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(e))

    if rec is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Lifecycle record for incident '{incident_id}' not found",
        )
    return _lifecycle_to_response(rec)


@app.get(
    "/api/v1/incidents/{incident_id}/lifecycle/decision",
    response_model=IncidentDecisionResponse,
    tags=["incident-lifecycle"],
    summary="Evaluate deterministic SRE next-action decision for incident lifecycle",
)
async def get_incident_lifecycle_decision(
    incident_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    coordinator: IncidentLifecycleCoordinator = Depends(get_incident_lifecycle_coordinator),
) -> IncidentDecisionResponse:
    caller_role = context.roles[0] if context.roles else "viewer"
    rec = coordinator.get_lifecycle(
        tenant_id=context.tenant_id,
        incident_id=incident_id,
        caller_role=caller_role,
    )
    if rec is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Lifecycle record for incident '{incident_id}' not found",
        )
    decision = await coordinator.evaluate_decision(
        tenant_id=context.tenant_id,
        incident_id=incident_id,
    )
    res = _lifecycle_decision_to_response(decision)
    if res is None:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to evaluate lifecycle decision",
        )
    return res


@app.post(
    "/api/v1/incidents/{incident_id}/lifecycle/step",
    response_model=IncidentLifecycleResponse,
    tags=["incident-lifecycle"],
    summary="Step incident lifecycle forward based on deterministic decision",
)
async def step_incident_lifecycle(
    incident_id: str,
    req: IncidentLifecycleStepRequest = IncidentLifecycleStepRequest(),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    coordinator: IncidentLifecycleCoordinator = Depends(get_incident_lifecycle_coordinator),
) -> IncidentLifecycleResponse:
    caller_role = context.roles[0] if context.roles else "operator"
    actor = context.user_id or "system"
    try:
        rec = await coordinator.step_lifecycle(
            tenant_id=context.tenant_id,
            incident_id=incident_id,
            actor=actor,
            caller_role=caller_role,
            force_investigation=req.force_investigation,
        )
        return _lifecycle_to_response(rec)
    except IncidentLifecycleConcurrencyError as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    except (InvalidIncidentLifecycleTransitionError, ValueError) as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))
    except UnauthorizedWorkflowActionError as e:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(e))
    except KeyError as e:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(e))


@app.post(
    "/api/v1/incidents/{incident_id}/lifecycle/approve",
    response_model=IncidentLifecycleResponse,
    tags=["incident-lifecycle"],
    summary="Approve remediation plan action within incident lifecycle",
)
def approve_incident_lifecycle_action(
    incident_id: str,
    req: IncidentLifecycleApproveRequest,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    coordinator: IncidentLifecycleCoordinator = Depends(get_incident_lifecycle_coordinator),
) -> IncidentLifecycleResponse:
    caller_role = context.roles[0] if context.roles else "operator"
    actor = context.user_id or "system"
    try:
        rec = coordinator.approve_plan_action(
            tenant_id=context.tenant_id,
            incident_id=incident_id,
            action_id=req.action_id,
            actor=actor,
            caller_role=caller_role,
        )
        return _lifecycle_to_response(rec)
    except IncidentLifecycleConcurrencyError as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    except (InvalidIncidentLifecycleTransitionError, ValueError) as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))
    except UnauthorizedWorkflowActionError as e:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(e))
    except KeyError as e:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(e))


@app.post(
    "/api/v1/incidents/{incident_id}/lifecycle/close",
    response_model=IncidentLifecycleResponse,
    tags=["incident-lifecycle"],
    summary="Close an incident after validating closure eligibility and finalizing organizational memory",
)
async def close_incident_lifecycle(
    incident_id: str,
    req: IncidentLifecycleCloseRequest = IncidentLifecycleCloseRequest(),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    coordinator: IncidentLifecycleCoordinator = Depends(get_incident_lifecycle_coordinator),
) -> IncidentLifecycleResponse:
    caller_role = context.roles[0] if context.roles else "operator"
    actor = context.user_id or "system"
    try:
        rec = await coordinator.close_incident(
            tenant_id=context.tenant_id,
            incident_id=incident_id,
            actor=actor,
            caller_role=caller_role,
            reason=req.reason,
            lessons_learned=req.lessons_learned,
        )
        return _lifecycle_to_response(rec)
    except IncidentLifecycleConcurrencyError as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    except (IncidentClosureIneligibleError, InvalidIncidentLifecycleTransitionError, ValueError) as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))
    except UnauthorizedWorkflowActionError as e:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(e))
    except KeyError as e:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(e))


@app.post(
    "/api/v1/incidents/{incident_id}/lifecycle/reconcile",
    response_model=IncidentLifecycleResponse,
    tags=["incident-lifecycle"],
    summary="Reconcile interrupted or uncertain execution state for incident lifecycle",
)
async def reconcile_incident_lifecycle(
    incident_id: str,
    context: AuthenticatedContext = Depends(get_authenticated_context),
    coordinator: IncidentLifecycleCoordinator = Depends(get_incident_lifecycle_coordinator),
) -> IncidentLifecycleResponse:
    caller_role = context.roles[0] if context.roles else "operator"
    actor = context.user_id or "system"
    try:
        rec = await coordinator.reconcile_incident_execution(
            tenant_id=context.tenant_id,
            incident_id=incident_id,
            actor=actor,
            caller_role=caller_role,
        )
        return _lifecycle_to_response(rec)
    except IncidentLifecycleConcurrencyError as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    except (InvalidIncidentLifecycleTransitionError, ValueError) as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))
    except UnauthorizedWorkflowActionError as e:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(e))
    except KeyError as e:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(e))


@app.get(
    "/api/v1/incidents/lifecycle/active",
    response_model=IncidentLifecycleListResponse,
    tags=["incident-lifecycle"],
    summary="List active incident lifecycles for tenant",
)
def list_active_incident_lifecycles(
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    context: AuthenticatedContext = Depends(get_authenticated_context),
    coordinator: IncidentLifecycleCoordinator = Depends(get_incident_lifecycle_coordinator),
) -> IncidentLifecycleListResponse:
    caller_role = context.roles[0] if context.roles else "viewer"
    try:
        items = coordinator.list_active(
            tenant_id=context.tenant_id,
            limit=limit,
            offset=offset,
            caller_role=caller_role,
        )
        return IncidentLifecycleListResponse(
            items=[_lifecycle_to_response(r) for r in items],
            total=len(items),
            tenant_id=context.tenant_id,
        )
    except UnauthorizedWorkflowActionError as e:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(e))
