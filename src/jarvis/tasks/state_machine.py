from jarvis.domain.task import Task, TaskState
from jarvis.tasks.repository import (
    InMemoryTaskRepository,
    TaskRepository,
)


class TaskNotFoundError(KeyError):
    """Raised when a requested task does not exist."""


class TaskStateMachine:
    """
    Manages task lifecycle transitions.

    Storage is delegated to a TaskRepository so the state machine
    remains independent of the persistence implementation.
    """

    def __init__(
        self,
        repository: TaskRepository | None = None,
    ) -> None:
        self._repository = repository or InMemoryTaskRepository()

    def create_task(
        self,
        *,
        task_id: str,
        tenant_id: str,
        user_id: str,
    ) -> Task:
        task = Task(
            task_id=task_id,
            tenant_id=tenant_id,
            user_id=user_id,
        )

        try:
            return self._repository.create(task)
        except ValueError:
            raise

    def get_task(
        self,
        task_id: str,
        *,
        tenant_id: str,
    ) -> Task:
        try:
            return self._repository.get(
                task_id,
                tenant_id=tenant_id,
   )
        except KeyError as exc:
            raise TaskNotFoundError(
                f"Task not found: {task_id}"
            ) from exc

    def transition(
        self,
        task_id: str,
        new_state: TaskState,*,
        tenant_id: str,
        reason: str | None = None,
    ) -> Task:
        task = self.get_task(task_id, tenant_id=tenant_id)

        previous_state = task.state

        task.transition_to(new_state)

        return self._repository.update(
            task,
            previous_state=previous_state,
            reason=reason,
        )
    