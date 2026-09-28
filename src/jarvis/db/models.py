from datetime import datetime
from uuid import uuid4
from sqlalchemy import JSON

from sqlalchemy import DateTime, ForeignKey, Integer, String, Text
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    """Base class for all Jarvis database models."""


class TaskModel(Base):
    """Persistent representation of a Jarvis task."""

    __tablename__ = "tasks"

    task_id: Mapped[str] = mapped_column(
        String(36),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    user_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
    )

    state: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
    )

    current_step: Mapped[str | None] = mapped_column(
        String(100),
        nullable=True,
    )

    attempt: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
    )

    error: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )

    execution_context: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )


class TaskStateTransitionModel(Base):
    """Persistent history of task state transitions."""

    __tablename__ = "task_state_transitions"

    transition_id: Mapped[str] = mapped_column(
        String(36),
        primary_key=True,
        default=lambda: str(uuid4()),
    )

    task_id: Mapped[str] = mapped_column(
        String(36),
        ForeignKey("tasks.task_id"),
        nullable=False,
        index=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    from_state: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
    )

    to_state: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
    )

    reason: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

class RollbackStateModel(Base):
    """Persistent pre-execution state used for deterministic rollback."""

    __tablename__ = "rollback_states"

    state_ref: Mapped[str] = mapped_column(
        String(255),
        primary_key=True,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    workload_existed: Mapped[bool] = mapped_column(
        nullable=False,
    )

    deployment: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

class IdempotencyRecordModel(Base):
    """Persistent execution result used to prevent duplicate actions."""

    __tablename__ = "idempotency_records"

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        primary_key=True,
    )

    idempotency_key: Mapped[str] = mapped_column(
        String(255),
        primary_key=True,
    )

    task_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
    )

    action_id: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
    )

    action_type: Mapped[str] = mapped_column(
        String(100),
        nullable=False,
    )

    result: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

class ApprovalModel(Base):
    """Persistent human approval request."""

    __tablename__ = "approvals"

    approval_id: Mapped[str] = mapped_column(
        String(255),
        primary_key=True,
    )

    task_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    action_id: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
    )

    tenant_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        index=True,
    )

    requester_id: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
    )

    reason: Mapped[str] = mapped_column(
        Text,
        nullable=False,
    )

    status: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
    )

    expires_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    decided_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    approver_id: Mapped[str | None] = mapped_column(
        String(255),
        nullable=True,
    )

    decision_comment: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )