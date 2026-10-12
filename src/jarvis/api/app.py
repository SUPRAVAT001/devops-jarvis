import logging
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

logger = logging.getLogger("jarvis.api")

import jwt
from fastapi import Depends, FastAPI, HTTPException, Query, status
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from jarvis.api.auth import (
    AuthenticatedContext,
    get_authenticated_context,
    get_jwt_secret,
)
from jarvis.api.dependencies import (
    get_approval_service,
    get_audit_repository,
    get_canary_coordinator,
    get_canary_repository,
    get_cluster_health_collector,
    get_cluster_health_repository,
    get_cluster_repository,
    get_context_graph_repository,
    get_correlation_service,
    get_cross_environment_intelligence_service,
    get_dependency_safety_analyzer,
    get_engineering_context_service,
    get_evidence_snapshot_service,
    get_incident_timeline_service,
    get_intent_provider,
    get_m1_service,
    get_observability_service,
    get_orchestration_service,
    get_post_change_repository,
    get_post_incident_learning_service,
    get_pre_change_assessment_service,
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
    CapacitySummaryResponse,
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
    RemediationProposalResponse,
    RootCauseProposalResponse,
    RoutingCandidateResponse,
    RoutingDecisionResponse,
    RoutingEvaluationRequest,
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
    ClusterHealthSnapshot,
    ClusterNotFoundError,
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
from jarvis.domain.observability import OperationalEvent
from jarvis.approval.service import ApprovalService
from jarvis.audit.repository import PostgresAuditRepository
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
)
from jarvis.domain.canary import (
    CanaryRollout,
    ConflictingIdempotencyKeyError,
    M7_ADVISORY_DISCLAIMER,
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