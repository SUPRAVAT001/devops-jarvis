from datetime import datetime, timezone

from sqlalchemy import select

from jarvis.db.models import IdempotencyRecordModel
from jarvis.db.session import SessionLocal
from jarvis.domain.execution import ExecutionResult


class PostgresIdempotencyStore:
    """PostgreSQL-backed execution idempotency store."""

    def get(
        self,
        key: str,
        *,
        tenant_id: str,
    ) -> ExecutionResult | None:
        with SessionLocal() as session:
            statement = select(IdempotencyRecordModel).where(
                IdempotencyRecordModel.idempotency_key == key,
                IdempotencyRecordModel.tenant_id == tenant_id,
            )

            model = session.execute(statement).scalar_one_or_none()

            if model is None:
                return None

            return ExecutionResult.model_validate(model.result)

    def save(
        self,
        key: str,
        result: ExecutionResult,
        *,
        tenant_id: str,
    ) -> None:
        now = datetime.now(timezone.utc)

        with SessionLocal() as session:
            model = IdempotencyRecordModel(
                idempotency_key=key,
                tenant_id=tenant_id,
                task_id=result.task_id,
                action_id=result.action_id,
                action_type="unknown",
                result=result.model_dump(mode="json"),
                created_at=now,
            )

            session.add(model)
            session.commit()