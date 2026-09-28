from datetime import datetime, timezone

from sqlalchemy import select

from jarvis.db import session
from jarvis.db.models import TaskModel, TaskStateTransitionModel
from jarvis.db.session import SessionLocal
from jarvis.domain.task import (
    TERMINAL_TASK_STATES,
    WAITING_TASK_STATES,
    ExecutionContext,
    Task,
    TaskState,
)


class PostgresTaskRepository:
    """PostgreSQL-backed task repository."""

    def create(self, task: Task) -> Task:
        now = datetime.now(timezone.utc)

        with SessionLocal() as session:
            statement = select(TaskModel).where(
                TaskModel.task_id == task.task_id,
            )

            model = session.execute(statement).scalar_one_or_none()

            if model is not None:
                raise ValueError(
                    f"Task already exists: {task.task_id}"
                )

            ctx = task.execution_context
            if isinstance(ctx, ExecutionContext):
                raw_ctx = ctx.model_dump(mode="json")
            elif isinstance(ctx, dict):
                raw_ctx = ExecutionContext.model_validate(ctx).model_dump(mode="json")
            else:
                raw_ctx = None

            model = TaskModel(
                task_id=task.task_id,
                tenant_id=task.tenant_id,
                user_id=task.user_id,
                state=task.state.value,
                current_step=task.current_step,
                attempt=task.attempt,
                error=task.error,
                execution_context=raw_ctx,
                created_at=now,
                updated_at=now,
            )

            session.add(model)
            session.commit()

        return task

    def get(self, task_id: str,*, tenant_id: str) -> Task:
        with SessionLocal() as session:
            statement = select(TaskModel).where(
                TaskModel.task_id == task_id,
                TaskModel.tenant_id == tenant_id,
            )

            model = session.execute(statement).scalar_one_or_none()

            if model is None:
                raise KeyError(f"Task not found: {task_id} for tenant: {tenant_id}")

            return self._to_domain(model)

    def exists(self, task_id: str,*, tenant_id: str) -> bool:
        with SessionLocal() as session:
            statement = select(TaskModel.task_id).where(
                TaskModel.task_id == task_id,
                TaskModel.tenant_id == tenant_id
            )

            return session.execute(statement).scalar_one_or_none() is not None
    def recoverable_tasks(
        self,
        *,
        tenant_id: str | None = None,
    ) -> list[Task]:
        with SessionLocal() as session:
            statement = select(TaskModel).where(
                TaskModel.state.not_in(
                    {
                        state.value
                        for state in TERMINAL_TASK_STATES | WAITING_TASK_STATES
                    }
                )
            )

            if tenant_id is not None:
                statement = statement.where(
                    TaskModel.tenant_id == tenant_id,
                )

            models = session.execute(statement).scalars().all()

            return [self._to_domain(model) for model in models]

    def update(
        self,
        task: Task,
        *,
        previous_state: TaskState,
        reason: str | None = None,
    ) -> Task:
        now = datetime.now(timezone.utc)

        with SessionLocal() as session:
            statement = select(TaskModel).where(
                TaskModel.task_id == task.task_id,
                TaskModel.tenant_id == task.tenant_id,
            )

            model = session.execute(statement).scalar_one_or_none()

            if model is None:
                raise KeyError(
                    f"Task not found: {task.task_id} for tenant: {task.tenant_id}"
                )

            ctx = task.execution_context
            if isinstance(ctx, ExecutionContext):
                model.execution_context = ctx.model_dump(mode="json")
            elif isinstance(ctx, dict):
                model.execution_context = ExecutionContext.model_validate(ctx).model_dump(mode="json")
            else:
                model.execution_context = None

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
        execution_context = (
            ExecutionContext.model_validate(model.execution_context)
            if model.execution_context is not None
            else None
        )
        return Task(
            task_id=model.task_id,
            tenant_id=model.tenant_id,
            user_id=model.user_id,
            state=TaskState(model.state),
            current_step=model.current_step,
            attempt=model.attempt,
            error=model.error,
            execution_context=execution_context,
        )