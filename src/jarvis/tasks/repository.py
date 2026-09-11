from typing import Protocol

from jarvis.domain.task import Task,TaskState


class TaskRepository(Protocol):
    """Storage contract for Jarvis tasks."""

    def create(self, task: Task) -> Task:
        ...

    def get(self, task_id: str) -> Task:
        ...

    def exists(self, task_id: str) -> bool:
        ...

    def update(
        self,
        task: Task,
        *,
        previous_state: TaskState,
        reason: str | None = None,
    ) -> Task:
        ...

class InMemoryTaskRepository:
    """In-memory task repository used by M1 tests and local development."""

    def __init__(self) -> None:
        self._tasks: dict[str, Task] = {}

    def create(self, task: Task) -> Task:
        if self.exists(task.task_id):
            raise ValueError(f"Task already exists: {task.task_id}")

        self._tasks[task.task_id] = task
        return task

    def get(self, task_id: str) -> Task:
        try:
            return self._tasks[task_id]
        except KeyError as exc:
            raise KeyError(f"Task not found: {task_id}") from exc

    def exists(self, task_id: str) -> bool:
        return task_id in self._tasks


    def update(
        self,
        task: Task,
        *,
        previous_state: TaskState,
        reason: str | None = None,
    ) -> Task:
        if not self.exists(task.task_id):
            raise KeyError(f"Task not found: {task.task_id}")

        self._tasks[task.task_id] = task
        return task
