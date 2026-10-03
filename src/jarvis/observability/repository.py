"""
PostgreSQL Persistence Repository for M2 Normalized Operational Events.

Provides tenant-scoped persistence, duplicate prevention via deterministic fingerprints,
and indexed filtering for future correlation and incident detection.
"""

from datetime import datetime, timezone
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError

from jarvis.db.models import OperationalEventModel
from jarvis.db.session import SessionLocal
from jarvis.domain.observability import EventSeverity, OperationalEvent, OperationalEventType


class PostgresOperationalEventRepository:
    """PostgreSQL storage and query engine for operational events."""

    MAX_LIMIT = 500

    def _to_domain(self, model: OperationalEventModel) -> OperationalEvent:
        """Map SQLAlchemy model to Pydantic domain model."""
        ts = model.timestamp
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)

        return OperationalEvent(
            event_id=model.event_id,
            tenant_id=model.tenant_id,
            timestamp=ts,
            source=model.source,
            event_type=OperationalEventType(model.event_type),
            severity=EventSeverity(model.severity),
            environment=model.environment,
            cluster_id=model.cluster_id,
            namespace=model.namespace,
            workload=model.workload,
            service=model.service,
            pod=model.pod,
            message=model.message,
            labels=model.labels or {},
            attributes=model.attributes or {},
            trace_id=model.trace_id,
            span_id=model.span_id,
            correlation_id=model.correlation_id,
            source_event_id=model.source_event_id,
            fingerprint=model.fingerprint,
        )

    def save(self, event: OperationalEvent) -> tuple[OperationalEvent, bool]:
        """
        Persist an operational event.

        Returns (event, created):
        - If an event with the same (tenant_id, fingerprint) exists, returns (existing_event, False).
        - If new, inserts and returns (event, True).
        """
        with SessionLocal() as session:
            # Check for existing duplicate by tenant and fingerprint
            existing = session.execute(
                select(OperationalEventModel).where(
                    OperationalEventModel.tenant_id == event.tenant_id,
                    OperationalEventModel.fingerprint == event.fingerprint,
                )
            ).scalar_one_or_none()

            if existing is not None:
                return self._to_domain(existing), False

            model = OperationalEventModel(
                event_id=event.event_id,
                tenant_id=event.tenant_id,
                timestamp=event.timestamp,
                source=event.source,
                event_type=event.event_type.value,
                severity=event.severity.value,
                environment=event.environment,
                cluster_id=event.cluster_id,
                namespace=event.namespace,
                workload=event.workload,
                service=event.service,
                pod=event.pod,
                message=event.message,
                labels=event.labels,
                attributes=event.attributes,
                trace_id=event.trace_id,
                span_id=event.span_id,
                correlation_id=event.correlation_id,
                source_event_id=event.source_event_id,
                fingerprint=event.fingerprint,
                created_at=datetime.now(timezone.utc),
            )

            try:
                session.add(model)
                session.commit()
                session.refresh(model)
                return self._to_domain(model), True
            except IntegrityError:
                session.rollback()
                # Race condition: another thread inserted the same fingerprint concurrently
                existing = session.execute(
                    select(OperationalEventModel).where(
                        OperationalEventModel.tenant_id == event.tenant_id,
                        OperationalEventModel.fingerprint == event.fingerprint,
                    )
                ).scalar_one_or_none()
                if existing is not None:
                    return self._to_domain(existing), False
                raise

    def get_by_id(self, event_id: str, *, tenant_id: str) -> OperationalEvent | None:
        """Fetch a single event by ID scoped strictly to the tenant."""
        with SessionLocal() as session:
            model = session.execute(
                select(OperationalEventModel).where(
                    OperationalEventModel.event_id == event_id,
                    OperationalEventModel.tenant_id == tenant_id,
                )
            ).scalar_one_or_none()

            return self._to_domain(model) if model else None

    def query(
        self,
        tenant_id: str,
        *,
        time_from: datetime | None = None,
        time_to: datetime | None = None,
        event_type: str | None = None,
        severity: str | None = None,
        service: str | None = None,
        workload: str | None = None,
        namespace: str | None = None,
        correlation_id: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[list[OperationalEvent], int]:
        """
        Query operational events with strict tenant isolation and deterministic filtering.

        Returns (items, total_count).
        """
        safe_limit = min(max(1, limit), self.MAX_LIMIT)
        safe_offset = max(0, offset)

        with SessionLocal() as session:
            stmt = select(OperationalEventModel).where(
                OperationalEventModel.tenant_id == tenant_id
            )

            if time_from is not None:
                stmt = stmt.where(OperationalEventModel.timestamp >= time_from)
            if time_to is not None:
                stmt = stmt.where(OperationalEventModel.timestamp <= time_to)
            if event_type is not None:
                stmt = stmt.where(OperationalEventModel.event_type == event_type)
            if severity is not None:
                stmt = stmt.where(OperationalEventModel.severity == severity)
            if service is not None:
                stmt = stmt.where(OperationalEventModel.service == service)
            if workload is not None:
                stmt = stmt.where(OperationalEventModel.workload == workload)
            if namespace is not None:
                stmt = stmt.where(OperationalEventModel.namespace == namespace)
            if correlation_id is not None:
                stmt = stmt.where(OperationalEventModel.correlation_id == correlation_id)

            # Count total matching records
            count_stmt = select(func.count()).select_from(stmt.subquery())
            total_count = session.execute(count_stmt).scalar() or 0

            # Execute paginated query ordered by timestamp descending
            paged_stmt = stmt.order_by(OperationalEventModel.timestamp.desc()).limit(safe_limit).offset(safe_offset)
            models = session.execute(paged_stmt).scalars().all()

            return [self._to_domain(m) for m in models], total_count
