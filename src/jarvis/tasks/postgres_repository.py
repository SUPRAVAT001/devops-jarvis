from datetime import datetime, timezone

from sqlalchemy import select

from jarvis.db.models import TaskModel, TaskStateTransitionModel
from jarvis.db.session import SessionLocal
from jarvis.domain.task import Task, TaskState


class PostgresTaskRepository:
    """PostgreSQL-backed task repository."""

    def create(self, task: Task) -> Task:
        now = datetime.now(timezone.utc)

        with SessionLocal() as session:
            if session.get(TaskModel, task.task_id) is not None:
                raise ValueError(
                    f"Task already exists: {task.task_id}"
                )

            model = TaskModel(
                task_id=task.task_id,
                tenant_id=task.tenant_id,
                user_id=task.user_id,
                state=task.state.value,
                current_step=task.current_step,
                attempt=task.attempt,
                error=task.error,
                created_at=now,
                updated_at=now,
            )

            session.add(model)
            session.commit()

        return task

    def get(self, task_id: str) -> Task:
        with SessionLocal() as session:
            model = session.get(TaskModel, task_id)

            if model is None:
                raise KeyError(f"Task not found: {task_id}")

            return self._to_domain(model)

    def exists(self, task_id: str) -> bool:
        with SessionLocal() as session:
            statement = select(TaskModel.task_id).where(
                TaskModel.task_id == task_id
            )

            return session.execute(statement).scalar_one_or_none() is not None

    def update(
        self,
        task: Task,
        *,
        previous_state: TaskState,
        reason: str | None = None,
    ) -> Task:
        now = datetime.now(timezone.utc)

        with SessionLocal() as session:
            model = session.get(TaskModel, task.task_id)

            if model is None:
                raise KeyError(
                    f"Task not found: {task.task_id}"
                )

            model.state = task.state.value
            model.current_step = task.current_step
            model.attempt = task.attempt
            model.error = task.error
            model.updated_at = now

            transition = TaskStateTransitionModel(
                task_id=task.task_id,
                tenant_id=task.tenant_id,
                from_state=previous_state.value,
                to_state=task.state.value,
                reason=reason,
                created_at=now,
            )

            session.add(transition)

            session.commit()

        return task

    @staticmethod
    def _to_domain(model: TaskModel) -> Task:
        return Task(
            task_id=model.task_id,
            tenant_id=model.tenant_id,
            user_id=model.user_id,
            state=TaskState(model.state),
            current_step=model.current_step,
            attempt=model.attempt,
            error=model.error,
        )