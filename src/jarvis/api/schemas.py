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

class AuditEventResponse(BaseModel):
    event_type: str
    actor: str
    timestamp: str
    payload: dict[str, str | None]