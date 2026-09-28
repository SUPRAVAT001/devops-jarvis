from pydantic import BaseModel, Field


class TaskContext(BaseModel):
    namespace: str
    environment: str


class CreateTaskRequest(BaseModel):
    prompt: str = Field(min_length=1)
    context: TaskContext


class CreateTaskResponse(BaseModel):
    task_id: str
    status: str
    correlation_id: str


class TaskResponse(BaseModel):
    task_id: str
    status: str
    current_step: str | None = None
    error: str | None = None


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