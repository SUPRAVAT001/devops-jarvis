"""
PostgreSQL-backed Durable Work Queue for M4 Phase 1 Continuous SRE Control Loop.

Implements the OperationalWorkQueue interface using PostgreSQL row-level locking
(SELECT FOR UPDATE SKIP LOCKED) with M4 Phase 1 reliability capabilities:
- Durable work leases (lease_expires_at, heartbeat_at, processing_attempt)
- Heartbeat mechanism for long-running work
- Stale work recovery (inline reclaim + periodic recovery)
- Crash safety around execution and acknowledgement
- Transient database failure retry with exponential backoff
- Queue backpressure and depth diagnostics
- Priority-based scheduling (CRITICAL=0 > HIGH=1 > MEDIUM=2 > LOW=3)
- Safe dead-letter requeue with explicit authorization
- Tenant isolation enforced at every query boundary
- Zero credentials stored in queue records
"""

from __future__ import annotations

import functools
import logging
import re as _re
import time
from abc import ABC, abstractmethod
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Sequence, TypeVar
from uuid import uuid4

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.exc import DBAPIError, IntegrityError, OperationalError

from jarvis.control_loop.config import DEFAULT_CONFIG
from jarvis.control_loop.events import (
    ControlLoopEvent,
    ControlLoopEventStatus,
    ControlLoopEventType,
    EventPriority,
)
from jarvis.db.models import ControlLoopEventModel
from jarvis.db.session import SessionLocal

logger = logging.getLogger("jarvis.control_loop.queue")

# ---------------------------------------------------------------------------
# Constants & Defaults
# ---------------------------------------------------------------------------

RETRY_BACKOFF_SECONDS: tuple[int, ...] = DEFAULT_CONFIG.retry.backoff_seconds
MAX_ATTEMPTS: int = DEFAULT_CONFIG.retry.max_attempts
CLAIM_TIMEOUT_SECONDS: int = DEFAULT_CONFIG.lease.lease_duration_seconds

F = TypeVar("F", bound=Callable[..., Any])


def with_db_retry(func: F) -> F:
    """Decorator to retry transient database errors with exponential backoff (Capability 6)."""

    @functools.wraps(func)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        cfg = DEFAULT_CONFIG.database
        last_exc: Exception | None = None
        delay = cfg.db_retry_base_seconds
        for attempt in range(cfg.max_db_retries + 1):
            try:
                return func(*args, **kwargs)
            except (OperationalError, DBAPIError) as exc:
                last_exc = exc
                from jarvis.control_loop.metrics import metrics

                metrics.record_database_failure()
                if attempt >= cfg.max_db_retries:
                    logger.error(
                        "Database operation '%s' failed after %d retries: %s",
                        func.__name__,
                        cfg.max_db_retries,
                        exc,
                    )
                    raise
                logger.warning(
                    "Database operation '%s' failed (attempt %d/%d), retrying in %.2fs: %s",
                    func.__name__,
                    attempt + 1,
                    cfg.max_db_retries,
                    delay,
                    exc,
                )
                time.sleep(delay)
                delay = min(delay * 2, cfg.db_retry_max_seconds)
        if last_exc:
            raise last_exc

    return wrapper  # type: ignore[return-value]


# ---------------------------------------------------------------------------
# Abstract Interface
# ---------------------------------------------------------------------------


class OperationalWorkQueue(ABC):
    """Provider-neutral interface for the durable control-loop event queue.

    Implementations must satisfy:
    - Durability: enqueued events survive process crashes
    - Idempotency: duplicate enqueue of the same event_id is a no-op
    - Concurrency: only one worker may claim and process each event
    - Leases: work claimed has a durable expiry; long work heartbeats
    - Ordering: priority scheduling with best-effort aggregate FIFO
    - Tenant isolation: every operation is scoped by tenant_id
    """

    @abstractmethod
    def enqueue(self, event: ControlLoopEvent) -> ControlLoopEvent:
        """Durably enqueue an event. Idempotent on event_id."""
        ...

    @abstractmethod
    def claim_next(
        self,
        tenant_id: str | None = None,
        *,
        worker_id: str,
        lease_duration_seconds: int | None = None,
    ) -> ControlLoopEvent | None:
        """Claim the next pending or expired-lease event for processing."""
        ...

    @abstractmethod
    def heartbeat(
        self,
        event_id: str,
        *,
        tenant_id: str,
        worker_id: str,
        lease_duration_seconds: int | None = None,
        max_processing_seconds: int | None = None,
    ) -> bool:
        """Renew the work lease for an active operation."""
        ...

    @abstractmethod
    def complete(
        self,
        event_id: str,
        *,
        tenant_id: str,
        worker_id: str | None = None,
    ) -> None:
        """Mark an event as successfully completed (idempotent)."""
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
        """Record a failure and schedule retry or dead-letter."""
        ...

    @abstractmethod
    def relinquish_lease(
        self,
        event_id: str,
        *,
        tenant_id: str,
        worker_id: str,
    ) -> bool:
        """Safely relinquish a lease during graceful shutdown."""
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
    def requeue_dead_letter(
        self,
        event_id: str,
        *,
        tenant_id: str,
        authorized_by: str,
    ) -> ControlLoopEvent:
        """Authorized requeue of a dead-lettered event."""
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

    @abstractmethod
    def get_queue_stats(self, tenant_id: str | None = None) -> dict[str, Any]:
        """Return comprehensive queue statistics for backpressure monitoring."""
        ...

    @abstractmethod
    def get_stuck_work(
        self,
        tenant_id: str | None = None,
        threshold_seconds: int | None = None,
    ) -> list[dict[str, Any]]:
        """Return stalled or expired operations exceeding threshold."""
        ...

    @abstractmethod
    def has_active_event_for_aggregate(
        self,
        aggregate_id: str,
        *,
        tenant_id: str,
        event_types: list[str] | None = None,
    ) -> bool:
        """Return True if an event for aggregate_id is in PENDING or CLAIMED status."""
        ...


# ---------------------------------------------------------------------------
# PostgreSQL Implementation
# ---------------------------------------------------------------------------


class PostgresOperationalWorkQueue(OperationalWorkQueue):
    """PostgreSQL-backed durable work queue using row-level locking."""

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
            # M4 fields
            lease_expires_at=row.lease_expires_at,
            heartbeat_at=row.heartbeat_at,
            processing_attempt=row.processing_attempt or 0,
            priority=row.priority if row.priority is not None else EventPriority.MEDIUM,
            dead_lettered_at=row.dead_lettered_at,
            completed_at=row.completed_at,
            slo_breach_at=row.slo_breach_at,
            enqueued_at=row.enqueued_at or row.created_at,
        )

    @with_db_retry
    def enqueue(self, event: ControlLoopEvent) -> ControlLoopEvent:
        """Durably enqueue an event. Idempotent on (tenant_id, event_id)."""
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
                enqueued_at=now,
                priority=getattr(event, "priority", EventPriority.MEDIUM),
                processing_attempt=0,
                next_retry_at=getattr(event, "next_retry_at", None),
            )
            try:
                session.add(row)
                session.commit()
                session.refresh(row)
                logger.debug(
                    "Enqueued control-loop event: %s type=%s tenant=%s priority=%d",
                    event.event_id,
                    event.event_type,
                    event.tenant_id,
                    row.priority,
                )
            except IntegrityError:
                session.rollback()
                logger.debug(
                    "Duplicate event ignored (idempotent): %s tenant=%s",
                    event.event_id,
                    event.tenant_id,
                )
                from jarvis.control_loop.metrics import metrics

                metrics.record_duplicate_prevented()
                existing = session.get(ControlLoopEventModel, event.event_id)
                if existing:
                    return self._to_domain(existing)
            return self._to_domain(row)

    @with_db_retry
    def claim_next(
        self,
        tenant_id: str | None = None,
        *,
        worker_id: str,
        lease_duration_seconds: int | None = None,
    ) -> ControlLoopEvent | None:
        """Claim the next eligible PENDING or stale-lease event using SELECT FOR UPDATE SKIP LOCKED.

        Ordering: priority ASC (CRITICAL first), then created_at ASC (FIFO).
        """
        now = datetime.now(timezone.utc)
        lease_dur = lease_duration_seconds or DEFAULT_CONFIG.lease.lease_duration_seconds
        lease_expiry = now + timedelta(seconds=lease_dur)

        with SessionLocal() as session:
            # Eligible events:
            # 1) Ready PENDING events
            # 2) Stale CLAIMED events whose lease has expired
            # 3) Legacy CLAIMED events without lease whose claim_at exceeds CLAIM_TIMEOUT_SECONDS
            legacy_cutoff = now - timedelta(seconds=CLAIM_TIMEOUT_SECONDS)
            eligible_condition = or_(
                and_(
                    ControlLoopEventModel.status == ControlLoopEventStatus.PENDING.value,
                    or_(
                        ControlLoopEventModel.next_retry_at.is_(None),
                        ControlLoopEventModel.next_retry_at <= now,
                    ),
                ),
                and_(
                    ControlLoopEventModel.status == ControlLoopEventStatus.CLAIMED.value,
                    or_(
                        and_(
                            ControlLoopEventModel.lease_expires_at.is_not(None),
                            ControlLoopEventModel.lease_expires_at < now,
                        ),
                        and_(
                            ControlLoopEventModel.lease_expires_at.is_(None),
                            ControlLoopEventModel.claimed_at < legacy_cutoff,
                        ),
                    ),
                ),
            )

            conditions = [eligible_condition]
            if tenant_id is not None:
                conditions.append(ControlLoopEventModel.tenant_id == tenant_id)

            stmt = (
                select(ControlLoopEventModel)
                .where(and_(*conditions))
                .order_by(
                    ControlLoopEventModel.priority.asc(),
                    ControlLoopEventModel.created_at.asc(),
                )
                .limit(1)
                .with_for_update(skip_locked=True)
            )
            row = session.execute(stmt).scalar_one_or_none()
            if row is None:
                return None

            is_stale_reclaim = row.status == ControlLoopEventStatus.CLAIMED.value
            if is_stale_reclaim:
                from jarvis.control_loop.metrics import metrics

                metrics.record_stale_recovered()
                logger.info(
                    "Worker %s reclaimed stale event %s (previous holder: %s, expired lease: %s)",
                    worker_id,
                    row.event_id,
                    row.worker_id,
                    row.lease_expires_at,
                )

            row.status = ControlLoopEventStatus.CLAIMED.value
            row.worker_id = worker_id
            row.claimed_at = now
            row.heartbeat_at = now
            row.lease_expires_at = lease_expiry
            row.processing_attempt = (row.processing_attempt or 0) + 1

            session.commit()
            session.refresh(row)
            logger.debug(
                "Worker %s claimed event %s (attempt=%d, priority=%d, lease_expires=%s)",
                worker_id,
                row.event_id,
                row.processing_attempt,
                row.priority,
                lease_expiry.isoformat(),
            )
            return self._to_domain(row)

    @with_db_retry
    def heartbeat(
        self,
        event_id: str,
        *,
        tenant_id: str,
        worker_id: str,
        lease_duration_seconds: int | None = None,
        max_processing_seconds: int | None = None,
    ) -> bool:
        """Renew work lease if owned by worker and within maximum processing bounds (Capability 2)."""
        now = datetime.now(timezone.utc)
        lease_dur = lease_duration_seconds or DEFAULT_CONFIG.lease.lease_duration_seconds
        max_proc = max_processing_seconds or DEFAULT_CONFIG.lease.max_processing_seconds

        with SessionLocal() as session:
            row = session.execute(
                select(ControlLoopEventModel).where(
                    ControlLoopEventModel.event_id == event_id,
                    ControlLoopEventModel.tenant_id == tenant_id,
                )
            ).scalar_one_or_none()

            if row is None:
                return False

            # Unauthorized lease takeover protection
            if row.worker_id != worker_id or row.status != ControlLoopEventStatus.CLAIMED.value:
                logger.warning(
                    "Heartbeat rejected: worker %s does not own lease for event %s (holder: %s, status: %s)",
                    worker_id,
                    event_id,
                    row.worker_id,
                    row.status,
                )
                return False

            # Stuck work prevention: bound maximum processing duration
            if row.claimed_at:
                c_at = row.claimed_at if row.claimed_at.tzinfo else row.claimed_at.replace(tzinfo=timezone.utc)
                if (now - c_at).total_seconds() > max_proc:
                    logger.error(
                        "Heartbeat refused: event %s exceeded max processing duration (%ds)",
                        event_id,
                        max_proc,
                    )
                    return False

            row.heartbeat_at = now
            row.lease_expires_at = now + timedelta(seconds=lease_dur)
            session.commit()
            return True

    @with_db_retry
    def complete(
        self,
        event_id: str,
        *,
        tenant_id: str,
        worker_id: str | None = None,
    ) -> None:
        """Mark an event as COMPLETED (Idempotent Acknowledgement — Capability 10)."""
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            row = session.execute(
                select(ControlLoopEventModel).where(
                    ControlLoopEventModel.event_id == event_id,
                    ControlLoopEventModel.tenant_id == tenant_id,
                )
            ).scalar_one_or_none()

            if row is None:
                return

            if row.status == ControlLoopEventStatus.COMPLETED.value:
                logger.debug("Event %s already COMPLETED (idempotent ack)", event_id)
                return

            # If worker_id provided, verify lease ownership
            if worker_id is not None and row.worker_id is not None and row.worker_id != worker_id:
                logger.warning(
                    "Complete rejected: worker %s does not match lease holder %s for event %s",
                    worker_id,
                    row.worker_id,
                    event_id,
                )
                return

            row.status = ControlLoopEventStatus.COMPLETED.value
            row.completed_at = now
            row.last_error = None
            row.lease_expires_at = None
            session.commit()
            logger.debug("Completed event %s tenant=%s", event_id, tenant_id)

    @with_db_retry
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

            safe_error = _sanitize_error_message(error)
            new_retry_count = row.retry_count + 1
            now = datetime.now(timezone.utc)

            row.lease_expires_at = None
            row.heartbeat_at = None

            if new_retry_count >= MAX_ATTEMPTS:
                # Dead-letter
                row.status = ControlLoopEventStatus.DEAD_LETTERED.value
                row.retry_count = new_retry_count
                row.last_error = safe_error
                row.dead_lettered_at = now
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
                backoff_idx = new_retry_count - 1
                backoff = RETRY_BACKOFF_SECONDS[backoff_idx] if backoff_idx < len(RETRY_BACKOFF_SECONDS) else 300
                next_retry = now + timedelta(seconds=backoff)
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

    @with_db_retry
    def relinquish_lease(
        self,
        event_id: str,
        *,
        tenant_id: str,
        worker_id: str,
    ) -> bool:
        """Release lease back to PENDING during graceful worker shutdown (Capability 5)."""
        with SessionLocal() as session:
            row = session.execute(
                select(ControlLoopEventModel).where(
                    ControlLoopEventModel.event_id == event_id,
                    ControlLoopEventModel.tenant_id == tenant_id,
                )
            ).scalar_one_or_none()

            if row is None or row.worker_id != worker_id or row.status != ControlLoopEventStatus.CLAIMED.value:
                return False

            row.status = ControlLoopEventStatus.PENDING.value
            row.worker_id = None
            row.claimed_at = None
            row.heartbeat_at = None
            row.lease_expires_at = None
            session.commit()
            logger.info("Worker %s relinquished lease on event %s", worker_id, event_id)
            return True

    @with_db_retry
    def requeue_dead_letter(
        self,
        event_id: str,
        *,
        tenant_id: str,
        authorized_by: str,
    ) -> ControlLoopEvent:
        """Explicitly authorized requeue of a dead-lettered event (Capability 16)."""
        if not authorized_by or not authorized_by.strip():
            raise PermissionError("Requeuing dead letters requires explicit authorized_by operator identity.")

        with SessionLocal() as session:
            row = session.execute(
                select(ControlLoopEventModel).where(
                    ControlLoopEventModel.event_id == event_id,
                    ControlLoopEventModel.tenant_id == tenant_id,
                )
            ).scalar_one_or_none()

            if row is None:
                raise KeyError(f"Dead letter event not found: {event_id}")

            if row.status != ControlLoopEventStatus.DEAD_LETTERED.value:
                raise ValueError(f"Event {event_id} is not in DEAD_LETTERED status (current: {row.status})")

            row.status = ControlLoopEventStatus.PENDING.value
            row.retry_count = 0
            row.next_retry_at = None
            row.worker_id = None
            row.claimed_at = None
            row.lease_expires_at = None
            row.heartbeat_at = None
            row.dead_lettered_at = None
            row.last_error = None
            row.processing_attempt = (row.processing_attempt or 0) + 1

            session.commit()
            session.refresh(row)
            logger.info(
                "Event %s requeued from dead-letter by '%s' (tenant=%s)",
                event_id,
                authorized_by,
                tenant_id,
            )
            return self._to_domain(row)

    @with_db_retry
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
                .order_by(
                    ControlLoopEventModel.priority.asc(),
                    ControlLoopEventModel.created_at.asc(),
                )
                .limit(limit)
            ).scalars().all()
            return [self._to_domain(r) for r in rows]

    @with_db_retry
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

    @with_db_retry
    def recover_stale_claims(
        self,
        *,
        stale_after_seconds: int = CLAIM_TIMEOUT_SECONDS,
    ) -> int:
        """Reset stale CLAIMED events back to PENDING (Capability 3 & Crash Recovery)."""
        now = datetime.now(timezone.utc)
        cutoff = now - timedelta(seconds=stale_after_seconds)
        with SessionLocal() as session:
            stmt = (
                update(ControlLoopEventModel)
                .where(
                    ControlLoopEventModel.status == ControlLoopEventStatus.CLAIMED.value,
                    or_(
                        ControlLoopEventModel.claimed_at < cutoff,
                        and_(
                            ControlLoopEventModel.lease_expires_at.is_not(None),
                            ControlLoopEventModel.lease_expires_at < now,
                        ),
                    ),
                )
                .values(
                    status=ControlLoopEventStatus.PENDING.value,
                    worker_id=None,
                    claimed_at=None,
                    heartbeat_at=None,
                    lease_expires_at=None,
                    next_retry_at=None,
                )
            )
            result = session.execute(stmt)
            session.commit()
            recovered = result.rowcount
            if recovered:
                from jarvis.control_loop.metrics import metrics

                metrics.record_stale_recovered(recovered)
                logger.warning(
                    "Crash recovery: reset %d stale CLAIMED events to PENDING.", recovered
                )
            return recovered

    @with_db_retry
    def is_duplicate(self, event_id: str, *, tenant_id: str) -> bool:
        with SessionLocal() as session:
            row = session.execute(
                select(ControlLoopEventModel.event_id).where(
                    ControlLoopEventModel.event_id == event_id,
                    ControlLoopEventModel.tenant_id == tenant_id,
                )
            ).scalar_one_or_none()
            return row is not None

    @with_db_retry
    def has_active_event_for_aggregate(
        self,
        aggregate_id: str,
        *,
        tenant_id: str,
        event_types: list[str] | None = None,
    ) -> bool:
        """Check whether an active (PENDING or CLAIMED) event exists for an aggregate."""
        with SessionLocal() as session:
            stmt = select(ControlLoopEventModel.event_id).where(
                ControlLoopEventModel.aggregate_id == aggregate_id,
                ControlLoopEventModel.tenant_id == tenant_id,
                ControlLoopEventModel.status.in_(
                    [ControlLoopEventStatus.PENDING.value, ControlLoopEventStatus.CLAIMED.value]
                ),
            )
            if event_types:
                stmt = stmt.where(ControlLoopEventModel.event_type.in_(event_types))
            row = session.execute(stmt).scalar_one_or_none()
            return row is not None

    @with_db_retry
    def get_queue_depth(self, tenant_id: str | None = None) -> dict[str, int]:
        """Return event counts by status for observability metrics."""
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

    @with_db_retry
    def get_queue_stats(self, tenant_id: str | None = None) -> dict[str, Any]:
        """Return comprehensive queue stats for backpressure monitoring (Capability 7)."""
        now = datetime.now(timezone.utc)
        counts = self.get_queue_depth(tenant_id=tenant_id)

        with SessionLocal() as session:
            conditions = [
                ControlLoopEventModel.status.in_([
                    ControlLoopEventStatus.PENDING.value,
                    ControlLoopEventStatus.CLAIMED.value,
                ])
            ]
            if tenant_id is not None:
                conditions.append(ControlLoopEventModel.tenant_id == tenant_id)

            oldest_created = session.execute(
                select(ControlLoopEventModel.created_at)
                .where(and_(*conditions))
                .order_by(ControlLoopEventModel.created_at.asc())
                .limit(1)
            ).scalar_one_or_none()

            oldest_age = 0.0
            if oldest_created:
                c_at = oldest_created if oldest_created.tzinfo else oldest_created.replace(tzinfo=timezone.utc)
                oldest_age = max(0.0, (now - c_at).total_seconds())

            ready_count = counts.get(ControlLoopEventStatus.PENDING.value, 0)
            processing_count = counts.get(ControlLoopEventStatus.CLAIMED.value, 0)
            dead_letter_count = counts.get(ControlLoopEventStatus.DEAD_LETTERED.value, 0)
            total_depth = sum(counts.values())

            backpressure_active = ready_count >= DEFAULT_CONFIG.queue.backpressure_threshold

            return {
                "queue_depth": total_depth,
                "ready_events": ready_count,
                "processing_events": processing_count,
                "retrying_events": 0,
                "dead_letter_count": dead_letter_count,
                "oldest_event_age_seconds": round(oldest_age, 2),
                "backpressure_threshold": DEFAULT_CONFIG.queue.backpressure_threshold,
                "backpressure_active": backpressure_active,
                "counts_by_status": counts,
            }

    @with_db_retry
    def get_stuck_work(
        self,
        tenant_id: str | None = None,
        threshold_seconds: int | None = None,
    ) -> list[dict[str, Any]]:
        """Return diagnostic records for stalled operations (Capability 13)."""
        thresh = threshold_seconds or DEFAULT_CONFIG.queue.stuck_event_threshold_seconds
        now = datetime.now(timezone.utc)
        cutoff = now - timedelta(seconds=thresh)

        with SessionLocal() as session:
            conditions = [
                ControlLoopEventModel.status == ControlLoopEventStatus.CLAIMED.value,
                or_(
                    ControlLoopEventModel.claimed_at < cutoff,
                    and_(
                        ControlLoopEventModel.lease_expires_at.is_not(None),
                        ControlLoopEventModel.lease_expires_at < now,
                    ),
                ),
            ]
            if tenant_id is not None:
                conditions.append(ControlLoopEventModel.tenant_id == tenant_id)

            rows = session.execute(
                select(ControlLoopEventModel)
                .where(and_(*conditions))
                .order_by(ControlLoopEventModel.claimed_at.asc())
            ).scalars().all()

            results = []
            for r in rows:
                c_at = r.claimed_at or r.created_at
                c_at = c_at if c_at.tzinfo else c_at.replace(tzinfo=timezone.utc)
                results.append({
                    "event_id": r.event_id,
                    "tenant_id": r.tenant_id,
                    "event_type": r.event_type,
                    "status": "STALLED",
                    "worker_id": r.worker_id,
                    "claimed_at": c_at.isoformat(),
                    "age_seconds": round((now - c_at).total_seconds(), 1),
                    "lease_expires_at": r.lease_expires_at.isoformat() if r.lease_expires_at else None,
                })
            return results

    @with_db_retry
    def list_all(
        self,
        tenant_id: str,
        *,
        limit: int = 100,
        offset: int = 0,
    ) -> list[ControlLoopEvent]:
        """List all events for a tenant (for status API)."""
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
    return error[:2000]
