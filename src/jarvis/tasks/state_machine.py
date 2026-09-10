from jarvis.domain.task import (
    InvalidTaskTransition,
    Task,
    TaskState,
)


class TaskNotFoundError(KeyError):
    """Raised when a requested task does not exist."""


class TaskStateMachine:
    """
    Manages task lifecycle transitions.

    M1.6 uses in-memory storage intentionally. Durable persistence
    will be introduced behind this boundary in a later step.
    """

    def __init__(self) -> None:
        self._tasks: dict[str, Task] = {}

    def create_task(
        self,
        *,
        task_id: str,
        tenant_id: str,
        user_id: str,
    ) -> Task:
        if task_id in self._tasks:
            raise ValueError(f"Task already exists: {task_id}")

        task = Task(
            task_id=task_id,
            tenant_id=tenant_id,
            user_id=user_id,
        )

        self._tasks[task_id] = task
        return task

    def get_task(self, task_id: str) -> Task:
        try:
            return self._tasks[task_id]
        except KeyError as exc:
            raise TaskNotFoundError(
                f"Task not found: {task_id}"
            ) from exc

    def transition(
        self,
        task_id: str,
        new_state: TaskState,
    ) -> Task:
        task = self.get_task(task_id)

        task.transition_to(new_state)

        return task
