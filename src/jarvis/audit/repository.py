from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import select

from jarvis.db.models import TaskStateTransitionModel
from jarvis.db.session import SessionLocal


@dataclass(frozen=True)
class AuditEvent:
    event_type: str
    actor: str
    timestamp: datetime
    payload: dict[str, str | None]


class PostgresAuditRepository:
    """Read-only access to persisted task state-transition history."""

    def get_task_events(
        self,
        task_id: str,
        *,
        tenant_id: str,
        actor: str,
    ) -> list[AuditEvent]:
        with SessionLocal() as session:
            statement = (
                select(TaskStateTransitionModel)
                .where(
                    TaskStateTransitionModel.task_id == task_id,
                    TaskStateTransitionModel.tenant_id == tenant_id,
                )
                .order_by(TaskStateTransitionModel.created_at)
            )

            transitions = session.execute(statement).scalars().all()

            return [
                AuditEvent(
                    event_type="task.state_transition",
                    actor=actor,
                    timestamp=transition.created_at,
                    payload={
                        "from_state": transition.from_state,
                        "to_state": transition.to_state,
                        "reason": transition.reason,
                    },
                )
                for transition in transitions
            ]