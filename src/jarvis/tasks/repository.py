from typing import Protocol

from jarvis.domain.task import WAITING_TASK_STATES, Task,TaskState
from jarvis.domain.task import (
    TERMINAL_TASK_STATES,
    WAITING_TASK_STATES,
    Task,
    TaskState,
)

class TaskRepository(Protocol):
    """Storage contract for Jarvis tasks."""

    def create(self, task: Task) -> Task:
        ...

    def get(self, task_id: str, *, tenant_id: str) -> Task:
        ...

    def exists(self, task_id: str, *, tenant_id: str) -> bool:
        ...

    def update(
        self,
        task: Task,
        *,
        previous_state: TaskState,
        reason: str | None = None,
    ) -> Task:
        ...
    def recoverable_tasks(
        self,
        *,
        tenant_id: str | None = None,
    ) -> list[Task]:
        ...
class InMemoryTaskRepository:
    """In-memory task repository used by M1 tests and local development."""

    def __init__(self) -> None:
        self._tasks: dict[str, Task] = {}

    def create(self, task: Task) -> Task:
        if self.exists(
            task.task_id,
            tenant_id=task.tenant_id,
        ):
            raise ValueError(f"Task already exists: {task.task_id}")

        self._tasks[task.task_id] = task
        return task

    def get(self, task_id: str, *, tenant_id: str) -> Task:
        try:
            task = self._tasks[task_id]
            if task.tenant_id == tenant_id:
                return task
            raise KeyError(f"Task not found: {task_id}")
        except KeyError as exc:
            raise KeyError(f"Task not found: {task_id} for tenant: {tenant_id}") from exc

    def exists(self, task_id: str, *, tenant_id: str) -> bool:
        task = self._tasks.get(task_id)
        return task is not None and task.tenant_id == tenant_id


    def update(
        self,
        task: Task,
        *,
        previous_state: TaskState,
        reason: str | None = None,
    ) -> Task:
        if not self.exists(task.task_id, tenant_id=task.tenant_id):           
            raise KeyError(f"Task not found: {task.task_id} for tenant: {task.tenant_id}")

        self._tasks[task.task_id] = task
        return task

    def recoverable_tasks(
        self,
        *,
        tenant_id: str | None = None,
    ) -> list[Task]:
        return [
            task
            for task in self._tasks.values()
            if task.state not in TERMINAL_TASK_STATES
            and task.state not in WAITING_TASK_STATES
            and (tenant_id is None or task.tenant_id == tenant_id)
        ]
