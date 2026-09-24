from sqlalchemy import select
from datetime import datetime, timezone

from jarvis.db.models import RollbackStateModel
from jarvis.db.session import SessionLocal
from jarvis.domain.rollback import RollbackState


class PostgresRollbackStateStore:
    """PostgreSQL-backed rollback state store."""

    def get(
        self,
        state_ref: str,
        *,
        tenant_id: str,
    ) -> RollbackState | None:
        with SessionLocal() as session:
            statement = select(RollbackStateModel).where(
                RollbackStateModel.state_ref == state_ref,
                RollbackStateModel.tenant_id == tenant_id,
            )

            model = session.execute(statement).scalar_one_or_none()

            if model is None:
                return None

            return RollbackState(
                state_ref=model.state_ref,
                workload_existed=model.workload_existed,
                deployment=model.deployment,
            )

    def save(
        self,
        state: RollbackState,
        *,
        tenant_id: str,
    ) -> None:
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            model = RollbackStateModel(
                state_ref=state.state_ref,
                tenant_id=tenant_id,
                workload_existed=state.workload_existed,
                deployment=state.deployment,
                created_at=now,
            )

            session.add(model)
            session.commit()