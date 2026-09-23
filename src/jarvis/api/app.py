from uuid import uuid4
from jarvis.orchestration.service import M1OrchestrationService

from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException, status
from jarvis.api.auth import (
    AuthenticatedContext,
    get_authenticated_context,
)
from jarvis.api.dependencies import (
    get_audit_repository,
    get_intent_provider,
    get_m1_service,
    get_task_state_machine,
)
from jarvis.api.schemas import (
    AuditEventResponse,
    CreateTaskRequest,
    CreateTaskResponse,
    TaskResponse,
)

from jarvis.audit.repository import PostgresAuditRepository
from jarvis.domain import intent
from jarvis.domain.intent import IntentSchema
from jarvis.llm.base import BaseLLMProvider
from jarvis.tasks.state_machine import TaskNotFoundError, TaskStateMachine


def recover_interrupted_tasks() -> None:
    get_task_state_machine().recover_interrupted_tasks()


@asynccontextmanager
async def lifespan(app: FastAPI):
    recover_interrupted_tasks()
    yield


app = FastAPI(
    title="DevOps Jarvis",
    version="0.1.0",
    lifespan=lifespan,
)

@app.get("/health")
def health() -> dict[str, str]:
    return {
        "status": "ok",
        "version": "0.1.0",
    }

@app.get("/api/v1/auth-check")
def auth_check(
    context: AuthenticatedContext = Depends(get_authenticated_context),
) -> dict[str, str]:
    return {
        "user_id": context.user_id,
        "tenant_id": context.tenant_id,
    }


@app.get(
    "/api/v1/tasks/{task_id}",
    response_model=TaskResponse,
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
            status_code=404,
            detail="Task not found.",
        ) from exc

    return TaskResponse(
        task_id=task.task_id,
        status=task.state.value,
    )

@app.get(
    "/api/v1/tasks/{task_id}/audit",
    response_model=list[AuditEventResponse],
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
        status="RECEIVED",
        correlation_id=task_id,
    )