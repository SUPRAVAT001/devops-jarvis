import os
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import uuid4

import jwt
from fastapi import Depends, FastAPI, HTTPException, status
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from jarvis.api.auth import (
    AuthenticatedContext,
    get_authenticated_context,
)
from jarvis.api.dependencies import (
    get_approval_service,
    get_audit_repository,
    get_intent_provider,
    get_m1_service,
    get_orchestration_service,
    get_task_state_machine,
)
from jarvis.api.schemas import (
    ApprovalActionRequest,
    ApprovalResponse,
    AuditEventResponse,
    CreateTaskRequest,
    CreateTaskResponse,
    SystemStatusResponse,
    TaskResponse,
    TokenRequest,
    TokenResponse,
    WorkloadItem,
)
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
    yield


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
    secret = os.environ.get(
        "JARVIS_JWT_SECRET",
        "devops-jarvis-development-secret-key-32-bytes-minimum",
    )
    token = jwt.encode(
        {"sub": body.user_id, "tenant_id": body.tenant_id},
        secret,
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

    return TaskResponse(
        task_id=task.task_id,
        status=task.state.value,
        current_step=task.current_step,
        error=task.error,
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

    intent = intent.model_copy(
        update={
            "request_id": task_id,
            "tenant_id": context.tenant_id,
            "user_id": context.user_id,
        }
    )

    result = orchestration_service.process(intent)

    return CreateTaskResponse(
        task_id=task_id,
        status=result.intent.request_id and "RECEIVED" or "RECEIVED",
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
) -> list[ApprovalResponse]:
    pending = approval_service.list_pending(tenant_id=context.tenant_id)
    return [
        ApprovalResponse(
            approval_id=appr.approval_id,
            task_id=appr.task_id,
            action_id=appr.action_id,
            tenant_id=appr.tenant_id,
            requester_id=appr.requester_id,
            reason=appr.reason,
            status=appr.status.value,
            expires_at=appr.expires_at.isoformat(),
        )
        for appr in pending
    ]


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

    return ApprovalResponse(
        approval_id=approval.approval_id,
        task_id=approval.task_id,
        action_id=approval.action_id,
        tenant_id=approval.tenant_id,
        requester_id=approval.requester_id,
        reason=approval.reason,
        status=approval.status.value,
        expires_at=approval.expires_at.isoformat(),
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