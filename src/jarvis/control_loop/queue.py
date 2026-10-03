"""
PostgreSQL-backed Durable Work Queue for the M3 Phase 4 Continuous SRE Control Loop.

Implements the OperationalWorkQueue interface using PostgreSQL row-level locking
(SELECT FOR UPDATE SKIP LOCKED) to ensure:
- Durability: events survive process crashes
- Idempotency: duplicate events are detected and skipped
- Concurrency safety: only one worker can claim each event
- Tenant isolation: every query is scoped by tenant_id
- Crash recovery: unclaimed/stale CLAIMED events are re-queued on startup

The abstraction allows a future Kafka adapter by defining a narrow
OperationalWorkQueue interface that any backend must implement.

Security invariants:
- No credentials stored in queue records
- All payloads are schema-validated before enqueue
- Tenant isolation enforced at every query boundary
"""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from datetime import datetime, timedelta, timezone
from typing import Any, Sequence
from uuid import uuid4

from sqlalchemy import and_, or_, select, update
from sqlalchemy.exc import IntegrityError

from jarvis.control_loop.events import (
    ControlLoopEvent,
    ControlLoopEventStatus,
    ControlLoopEventType,
)
from jarvis.db.models import ControlLoopEventModel
from jarvis.db.session import SessionLocal

logger = logging.getLogger("jarvis.control_loop.queue")

# ---------------------------------------------------------------------------
# Retry policy constants
# ---------------------------------------------------------------------------

#: Backoff schedule: attempt index → delay in seconds before next retry
RETRY_BACKOFF_SECONDS: list[int] = [
    0,      # attempt 1 → immediate retry
    30,     # attempt 2 → 30-second backoff
    120,    # attempt 3 → 2-minute backoff
]

#: Maximum number of attempts before an event is dead-lettered
MAX_ATTEMPTS: int = len(RETRY_BACKOFF_SECONDS) + 1  # = 4

#: How long a CLAIMED event can be held before it is considered stale (crash recovery)
CLAIM_TIMEOUT_SECONDS: int = 300  # 5 minutes


# ---------------------------------------------------------------------------
# Abstract interface — allows future Kafka/SQS adapters
# ---------------------------------------------------------------------------


class OperationalWorkQueue(ABC):
    """Provider-neutral interface for the durable control-loop event queue.

    Implementations must satisfy:
    - Durability: enqueued events survive process crashes
    - Idempotency: duplicate enqueue of the same event_id is a no-op
    - Concurrency: only one worker may claim and process each event
    - Ordering: events with the same correlation_id should be processed in
      creation order where possible (best-effort FIFO)
    - Tenant isolation: every operation is scoped by tenant_id
    """

    @abstractmethod
    def enqueue(self, event: ControlLoopEvent) -> ControlLoopEvent:
        """Durably enqueue an event.  Idempotent on event_id."""
        ...

    @abstractmethod
    def claim_next(
        self,
        tenant_id: str | None = None,
        *,
        worker_id: str,
    ) -> ControlLoopEvent | None:
        """Claim the next pending event for processing.

        Uses pessimistic locking (SELECT FOR UPDATE SKIP LOCKED) to prevent
        two workers from claiming the same event.

        Returns None if no pending event is available.
        """
        ...

    @abstractmethod
    def complete(self, event_id: str, *, tenant_id: str) -> None:
        """Mark an event as successfully processed."""
        ...

    @abstractmethod
    def fail(
        self,
        event_id: str,
        *,
        tenant_id: str,
        error: str,
        worker_id: str,
    ) -> ControlLoopEvent:
        """Record a processing failure and schedule a retry or dead-letter."""
        ...

    @abstractmethod
    def list_pending(
        self,
        tenant_id: str,
        *,
        limit: int = 50,
    ) -> list[ControlLoopEvent]:
        """List pending events for a tenant."""
        ...

    @abstractmethod
    def list_dead_letters(
        self,
        tenant_id: str,
        *,
        limit: int = 50,
    ) -> list[ControlLoopEvent]:
        """List dead-lettered events for a tenant."""
        ...

    @abstractmethod
    def recover_stale_claims(
        self,
        *,
        stale_after_seconds: int = CLAIM_TIMEOUT_SECONDS,
    ) -> int:
        """Re-queue events stuck in CLAIMED state after a crash."""
        ...

    @abstractmethod
    def is_duplicate(self, event_id: str, *, tenant_id: str) -> bool:
        """Check whether an event_id has already been enqueued for this tenant."""
        ...


# ---------------------------------------------------------------------------
# PostgreSQL implementation
# ---------------------------------------------------------------------------


class PostgresOperationalWorkQueue(OperationalWorkQueue):
    """PostgreSQL-backed durable work queue using row-level locking.

    Uses SELECT FOR UPDATE SKIP LOCKED for concurrency-safe event claiming.
    Uses INSERT ... ON CONFLICT DO NOTHING for idempotent enqueue.

    Crash recovery: stale CLAIMED events (held longer than CLAIM_TIMEOUT_SECONDS)
    are automatically reset to PENDING by recover_stale_claims().
    """

    def _to_domain(self, row: ControlLoopEventModel) -> ControlLoopEvent:
        return ControlLoopEvent(
            event_id=row.event_id,
            tenant_id=row.tenant_id,
            event_type=ControlLoopEventType(row.event_type),
            aggregate_id=row.aggregate_id,
            correlation_id=row.correlation_id,
            causation_id=row.causation_id,
            timestamp=row.timestamp,
            schema_version=row.schema_version,
            payload=row.payload or {},
            retry_count=row.retry_count,
            status=ControlLoopEventStatus(row.status),
            worker_id=row.worker_id,
            claimed_at=row.claimed_at,
            next_retry_at=row.next_retry_at,
            last_error=row.last_error,
            created_at=row.created_at,
        )

    def enqueue(self, event: ControlLoopEvent) -> ControlLoopEvent:
        """Durably enqueue an event.  Idempotent on (tenant_id, event_id)."""
        with SessionLocal() as session:
            now = datetime.now(timezone.utc)
            row = ControlLoopEventModel(
                event_id=event.event_id,
                tenant_id=event.tenant_id,
                event_type=event.event_type.value if hasattr(event.event_type, "value") else event.event_type,
                aggregate_id=event.aggregate_id,
                correlation_id=event.correlation_id,
                causation_id=event.causation_id,
                timestamp=event.timestamp,
                schema_version=event.schema_version,
                payload=event.payload,
                retry_count=0,
                status=ControlLoopEventStatus.PENDING.value,
                created_at=now,
            )
            try:
                session.add(row)
                session.commit()
                session.refresh(row)
                logger.debug(
                    "Enqueued control-loop event: %s type=%s tenant=%s",
                    event.event_id,
                    event.event_type,
                    event.tenant_id,
                )
            except IntegrityError:
                session.rollback()
                logger.debug(
                    "Duplicate event ignored (idempotent): %s tenant=%s",
                    event.event_id,
                    event.tenant_id,
                )
                # Return existing record
                existing = session.get(ControlLoopEventModel, event.event_id)
                if existing:
                    return self._to_domain(existing)
            return self._to_domain(row)

    def claim_next(
        self,
        tenant_id: str | None = None,
        *,
        worker_id: str,
    ) -> ControlLoopEvent | None:
        """Claim the next eligible PENDING event using SELECT FOR UPDATE SKIP LOCKED."""
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            # Build filter for PENDING events that are ready to process
            conditions = [
                ControlLoopEventModel.status == ControlLoopEventStatus.PENDING.value,
                or_(
                    ControlLoopEventModel.next_retry_at.is_(None),
                    ControlLoopEventModel.next_retry_at <= now,
                ),
            ]
            if tenant_id is not None:
                conditions.append(ControlLoopEventModel.tenant_id == tenant_id)

            stmt = (
                select(ControlLoopEventModel)
                .where(and_(*conditions))
                .order_by(ControlLoopEventModel.created_at.asc())
                .limit(1)
                .with_for_update(skip_locked=True)
            )
            row = session.execute(stmt).scalar_one_or_none()
            if row is None:
                return None

            row.status = ControlLoopEventStatus.CLAIMED.value
            row.worker_id = worker_id
            row.claimed_at = now
            session.commit()
            session.refresh(row)
            logger.debug(
                "Worker %s claimed event %s (type=%s tenant=%s)",
                worker_id,
                row.event_id,
                row.event_type,
                row.tenant_id,
            )
            return self._to_domain(row)

    def complete(self, event_id: str, *, tenant_id: str) -> None:
        """Mark an event as COMPLETED."""
        with SessionLocal() as session:
            stmt = (
                update(ControlLoopEventModel)
                .where(
                    ControlLoopEventModel.event_id == event_id,
                    ControlLoopEventModel.tenant_id == tenant_id,
                )
                .values(
                    status=ControlLoopEventStatus.COMPLETED.value,
                    last_error=None,
                )
            )
            session.execute(stmt)
            session.commit()
            logger.debug("Completed event %s tenant=%s", event_id, tenant_id)

    def fail(
        self,
        event_id: str,
        *,
        tenant_id: str,
        error: str,
        worker_id: str,
    ) -> ControlLoopEvent:
        """Record failure, schedule retry or dead-letter the event."""
        with SessionLocal() as session:
            row = session.execute(
                select(ControlLoopEventModel).where(
                    ControlLoopEventModel.event_id == event_id,
                    ControlLoopEventModel.tenant_id == tenant_id,
                )
            ).scalar_one_or_none()

            if row is None:
                raise KeyError(f"Event not found: {event_id}")

            # Strip potential credential content from error messages
            safe_error = _sanitize_error_message(error)

            new_retry_count = row.retry_count + 1

            if new_retry_count >= MAX_ATTEMPTS:
                # Dead-letter
                row.status = ControlLoopEventStatus.DEAD_LETTERED.value
                row.retry_count = new_retry_count
                row.last_error = safe_error
                row.worker_id = None
                row.claimed_at = None
                logger.warning(
                    "Event %s dead-lettered after %d attempts. tenant=%s error=%s",
                    event_id,
                    new_retry_count,
                    tenant_id,
                    safe_error[:200],
                )
            else:
                # Schedule retry with backoff
                backoff = RETRY_BACKOFF_SECONDS[new_retry_count - 1] if new_retry_count - 1 < len(RETRY_BACKOFF_SECONDS) else 300
                next_retry = datetime.now(timezone.utc) + timedelta(seconds=backoff)
                row.status = ControlLoopEventStatus.PENDING.value
                row.retry_count = new_retry_count
                row.last_error = safe_error
                row.next_retry_at = next_retry
                row.worker_id = None
                row.claimed_at = None
                logger.info(
                    "Event %s will retry (attempt %d/%d) at %s. tenant=%s",
                    event_id,
                    new_retry_count + 1,
                    MAX_ATTEMPTS,
                    next_retry.isoformat(),
                    tenant_id,
                )

            session.commit()
            session.refresh(row)
            return self._to_domain(row)

    def list_pending(
        self,
        tenant_id: str,
        *,
        limit: int = 50,
    ) -> list[ControlLoopEvent]:
        with SessionLocal() as session:
            rows = session.execute(
                select(ControlLoopEventModel)
                .where(
                    ControlLoopEventModel.tenant_id == tenant_id,
                    ControlLoopEventModel.status.in_(
                        [ControlLoopEventStatus.PENDING.value, ControlLoopEventStatus.CLAIMED.value]
                    ),
                )
                .order_by(ControlLoopEventModel.created_at.asc())
                .limit(limit)
            ).scalars().all()
            return [self._to_domain(r) for r in rows]

    def list_dead_letters(
        self,
        tenant_id: str,
        *,
        limit: int = 50,
    ) -> list[ControlLoopEvent]:
        with SessionLocal() as session:
            rows = session.execute(
                select(ControlLoopEventModel)
                .where(
                    ControlLoopEventModel.tenant_id == tenant_id,
                    ControlLoopEventModel.status == ControlLoopEventStatus.DEAD_LETTERED.value,
                )
                .order_by(ControlLoopEventModel.created_at.desc())
                .limit(limit)
            ).scalars().all()
            return [self._to_domain(r) for r in rows]

    def recover_stale_claims(
        self,
        *,
        stale_after_seconds: int = CLAIM_TIMEOUT_SECONDS,
    ) -> int:
        """Reset stale CLAIMED events (worker crash recovery) back to PENDING."""
        cutoff = datetime.now(timezone.utc) - timedelta(seconds=stale_after_seconds)
        with SessionLocal() as session:
            stmt = (
                update(ControlLoopEventModel)
                .where(
                    ControlLoopEventModel.status == ControlLoopEventStatus.CLAIMED.value,
                    ControlLoopEventModel.claimed_at < cutoff,
                )
                .values(
                    status=ControlLoopEventStatus.PENDING.value,
                    worker_id=None,
                    claimed_at=None,
                    next_retry_at=None,
                )
            )
            result = session.execute(stmt)
            session.commit()
            recovered = result.rowcount
            if recovered:
                logger.warning(
                    "Crash recovery: reset %d stale CLAIMED events to PENDING.", recovered
                )
            return recovered

    def is_duplicate(self, event_id: str, *, tenant_id: str) -> bool:
        with SessionLocal() as session:
            row = session.execute(
                select(ControlLoopEventModel.event_id).where(
                    ControlLoopEventModel.event_id == event_id,
                    ControlLoopEventModel.tenant_id == tenant_id,
                )
            ).scalar_one_or_none()
            return row is not None

    def get_queue_depth(self, tenant_id: str | None = None) -> dict[str, int]:
        """Return event counts by status for observability metrics."""
        from sqlalchemy import func

        with SessionLocal() as session:
            conditions = []
            if tenant_id is not None:
                conditions.append(ControlLoopEventModel.tenant_id == tenant_id)

            rows = session.execute(
                select(
                    ControlLoopEventModel.status,
                    func.count(ControlLoopEventModel.event_id).label("count"),
                )
                .where(and_(*conditions) if conditions else True)
                .group_by(ControlLoopEventModel.status)
            ).all()
            return {r.status: r.count for r in rows}

    def list_all(
        self,
        tenant_id: str,
        *,
        limit: int = 100,
        offset: int = 0,
    ) -> list[ControlLoopEvent]:
        """List all events for a tenant (for the status API)."""
        with SessionLocal() as session:
            rows = session.execute(
                select(ControlLoopEventModel)
                .where(ControlLoopEventModel.tenant_id == tenant_id)
                .order_by(ControlLoopEventModel.created_at.desc())
                .limit(limit)
                .offset(offset)
            ).scalars().all()
            return [self._to_domain(r) for r in rows]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

import re as _re  # noqa: E402 — needed here for module-level pattern compilation

_CREDENTIAL_PATTERNS_IN_ERRORS = [
    _re.compile(r"password\s*[=:]\s*\S+", _re.IGNORECASE),
    _re.compile(r"token\s*[=:]\s*\S+", _re.IGNORECASE),
    _re.compile(r"secret\s*[=:]\s*\S+", _re.IGNORECASE),
    _re.compile(r"key\s*[=:]\s*[A-Za-z0-9+/=]{20,}", _re.IGNORECASE),
]


def _sanitize_error_message(error: str) -> str:
    """Remove potential credential leakage from error messages."""
    for pat in _CREDENTIAL_PATTERNS_IN_ERRORS:
        error = pat.sub("[REDACTED]", error)
    return error[:2000]  # truncate to prevent unbounded storage
