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