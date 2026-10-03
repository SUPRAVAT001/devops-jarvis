import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from uuid import uuid4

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
    get_cluster_health_collector,
    get_cluster_health_repository,
    get_cluster_repository,
    get_correlation_service,
    get_intent_provider,
    get_m1_service,
    get_observability_service,
    get_orchestration_service,
    get_rca_service,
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
    ClusterHealthListResponse,
    ClusterHealthSnapshotResponse,
    ClusterListResponse,
    ClusterRegisterRequest,
    ClusterResponse,
    CorrelationTriggerResponse,
    CreateTaskRequest,
    CreateTaskResponse,
    DiagnosticHypothesisResponse,
    EscalationStatusResponse,
    EventQueryResponse,
    EvidenceReferenceResponse,
    EvidenceRelationshipResponse,
    FailoverEvaluateResponse,
    FailoverProposalListResponse,
    FailoverProposeRequest,
    IncidentEvidenceResponse,
    IncidentListResponse,
    IncidentResponse,
    IngestEventResponse,
    IngestRawEventRequest,
    OperationalEventResponse,
    RCAAnalysisResponse,
    RCAListResponse,
    RecoveryEvaluationResultResponse,
    RecoveryObservationResponse,
    RemediationEvaluationResponse,
    RemediationListResponse,
    RemediationProposalResponse,
    RootCauseProposalResponse,
    RoutingCandidateResponse,
    RoutingDecisionResponse,
    RoutingEvaluationRequest,
    SystemStatusResponse,
    TaskResponse,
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

# Base paths for frontend assets
WEB_DIR = Path(__file__).resolve().parent.parent.parent.parent / "web"
STATIC_DIR = WEB_DIR / "static"
INDEX_FILE = WEB_DIR / "index.html"


def recover_interrupted_tasks() -> None:
    get_task_state_machine().recover_interrupted_tasks()


@asynccontextmanager
async def lifespan(app: FastAPI):
    recover_interrupted_tasks()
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
# M3 Phase 4 — Control Loop API Endpoints (Capability 27)
# ---------------------------------------------------------------------------


@app.get(
    "/api/v1/control-loop/status",
    tags=["control-loop"],
    summary="Control loop worker status and metrics",
    description=(
        "Returns worker metrics for the M3 Phase 4 continuous SRE control loop. "
        "Includes event counts, processing latency, queue depth, and worker health. "
        "Tenant-scoped for queue depth queries."
    ),
)
def get_control_loop_status(
    context: AuthenticatedContext = Depends(get_authenticated_context),
) -> dict:
    try:
        from jarvis.control_loop.metrics import metrics as cl_metrics
        from jarvis.control_loop.queue import PostgresOperationalWorkQueue
        queue = PostgresOperationalWorkQueue()
        queue_depth = queue.get_queue_depth(tenant_id=context.tenant_id)
        return cl_metrics.snapshot(queue_depth=queue_depth)
    except Exception as exc:
        return {
            "error": "Control loop status unavailable",
            "detail": str(exc)[:200],
        }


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