"""
DevOps Jarvis — M10.8: End-to-End Incident Lifecycle and Governed SRE Decisioning
Repository Protocol and Implementations (PostgreSQL and In-Memory).
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
import logging
from typing import Any, Protocol, runtime_checkable

from sqlalchemy import and_, desc, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from jarvis.db.models import IncidentLifecycleRecordModel
from jarvis.db.session import SessionLocal
from jarvis.domain.incident_lifecycle import (
    IncidentClosureSummary,
    IncidentDecision,
    IncidentLifecycleRecord,
    IncidentLifecycleState,
    IncidentLifecycleTransition,
    NextActionType,
)

logger = logging.getLogger("jarvis.incident.repository")


class IncidentLifecycleStorageUnavailableError(RuntimeError):
    """Raised when the persistent lifecycle storage backend is unavailable."""


class IncidentLifecycleConcurrencyError(ValueError):
    """Raised when an optimistic concurrency conflict occurs (version mismatch)."""


def _to_json_safe(val: Any) -> Any:
    """Recursively serialize objects to JSON-compatible data."""
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.isoformat()
    if isinstance(val, Enum):
        return val.value
    if hasattr(val, "model_dump"):
        return _to_json_safe(val.model_dump(mode="json"))
    if isinstance(val, dict):
        return {k: _to_json_safe(v) for k, v in val.items()}
    if isinstance(val, (list, tuple, set)):
        return [_to_json_safe(x) for x in val]
    return val


@runtime_checkable
class IncidentLifecycleRepository(Protocol):
    """Protocol for incident lifecycle state persistence."""

    def save(
        self,
        record: IncidentLifecycleRecord,
        *,
        expected_version: int | None = None,
    ) -> IncidentLifecycleRecord:
        """Save or update an incident lifecycle record with optimistic concurrency."""
        ...

    def get(
        self,
        tenant_id: str,
        incident_id: str,
    ) -> IncidentLifecycleRecord | None:
        """Retrieve an incident lifecycle record by ID within a tenant boundary."""
        ...

    def list_for_tenant(
        self,
        tenant_id: str,
        *,
        state: IncidentLifecycleState | str | None = None,
        limit: int = 100,
    ) -> list[IncidentLifecycleRecord]:
        """List lifecycle records for a tenant, optionally filtered by state."""
        ...

    def list_active(
        self,
        tenant_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> list[IncidentLifecycleRecord]:
        """List active (non-closed) lifecycle records for a tenant."""
        ...


class PostgresIncidentLifecycleRepository:
    """Production PostgreSQL persistence repository for incident lifecycle records."""

    def save(
        self,
        record: IncidentLifecycleRecord,
        *,
        expected_version: int | None = None,
    ) -> IncidentLifecycleRecord:
        try:
            with SessionLocal() as session:
                existing = session.execute(
                    select(IncidentLifecycleRecordModel).where(
                        and_(
                            IncidentLifecycleRecordModel.incident_id == record.incident_id,
                            IncidentLifecycleRecordModel.tenant_id == record.tenant_id,
                        )
                    )
                ).scalar_one_or_none()

                now = datetime.now(timezone.utc)

                if existing is not None:
                    # Optimistic concurrency verification
                    if expected_version is not None and existing.version != expected_version:
                        raise IncidentLifecycleConcurrencyError(
                            f"Concurrency conflict for incident '{record.incident_id}': "
                            f"expected version {expected_version}, but database is at version {existing.version}."
                        )

                    existing.host_id = record.host_id
                    existing.environment = record.environment
                    existing.state = record.state.value if isinstance(record.state, Enum) else str(record.state)
                    existing.version = record.version
                    existing.analysis_id = record.analysis_id
                    existing.plan_id = record.plan_id
                    existing.approval_id = record.approval_id
                    existing.task_id = record.task_id
                    existing.latest_decision = _to_json_safe(record.latest_decision)
                    existing.transition_history = _to_json_safe(record.transition_history)
                    existing.blocking_conditions = _to_json_safe(record.blocking_conditions)
                    existing.closure_summary = _to_json_safe(record.closure_summary)
                    existing.metadata_json = _to_json_safe(record.metadata)
                    existing.updated_at = now
                else:
                    new_model = IncidentLifecycleRecordModel(
                        incident_id=record.incident_id,
                        tenant_id=record.tenant_id,
                        host_id=record.host_id,
                        environment=record.environment,
                        state=record.state.value if isinstance(record.state, Enum) else str(record.state),
                        version=record.version,
                        analysis_id=record.analysis_id,
                        plan_id=record.plan_id,
                        approval_id=record.approval_id,
                        task_id=record.task_id,
                        latest_decision=_to_json_safe(record.latest_decision),
                        transition_history=_to_json_safe(record.transition_history),
                        blocking_conditions=_to_json_safe(record.blocking_conditions),
                        closure_summary=_to_json_safe(record.closure_summary),
                        metadata_json=_to_json_safe(record.metadata),
                        created_at=record.created_at,
                        updated_at=now,
                    )
                    session.add(new_model)

                session.commit()
                return record
        except OperationalError as exc:
            logger.error("Postgres database unavailable during lifecycle save: %s", exc)
            raise IncidentLifecycleStorageUnavailableError(
                "Persistent storage is temporarily unavailable."
            ) from exc

    def get(
        self,
        tenant_id: str,
        incident_id: str,
    ) -> IncidentLifecycleRecord | None:
        try:
            with SessionLocal() as session:
                model = session.execute(
                    select(IncidentLifecycleRecordModel).where(
                        and_(
                            IncidentLifecycleRecordModel.incident_id == incident_id,
                            IncidentLifecycleRecordModel.tenant_id == tenant_id,
                        )
                    )
                ).scalar_one_or_none()
                if model is None:
                    return None
                return self._model_to_domain(model)
        except OperationalError as exc:
            logger.error("Postgres database unavailable during lifecycle get: %s", exc)
            raise IncidentLifecycleStorageUnavailableError(
                "Persistent storage is temporarily unavailable."
            ) from exc

    def list_for_tenant(
        self,
        tenant_id: str,
        *,
        state: IncidentLifecycleState | str | None = None,
        limit: int = 100,
    ) -> list[IncidentLifecycleRecord]:
        try:
            with SessionLocal() as session:
                stmt = select(IncidentLifecycleRecordModel).where(
                    IncidentLifecycleRecordModel.tenant_id == tenant_id
                )
                if state:
                    s_val = state.value if isinstance(state, Enum) else str(state)
                    stmt = stmt.where(IncidentLifecycleRecordModel.state == s_val)
                stmt = stmt.order_by(desc(IncidentLifecycleRecordModel.updated_at)).limit(limit)
                models = session.execute(stmt).scalars().all()
                return [self._model_to_domain(m) for m in models]
        except OperationalError as exc:
            logger.error("Postgres database unavailable during lifecycle list: %s", exc)
            raise IncidentLifecycleStorageUnavailableError(
                "Persistent storage is temporarily unavailable."
            ) from exc

    def list_active(
        self,
        tenant_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> list[IncidentLifecycleRecord]:
        try:
            with SessionLocal() as session:
                stmt = (
                    select(IncidentLifecycleRecordModel)
                    .where(
                        IncidentLifecycleRecordModel.tenant_id == tenant_id,
                        IncidentLifecycleRecordModel.state != IncidentLifecycleState.CLOSED.value,
                    )
                    .order_by(desc(IncidentLifecycleRecordModel.updated_at))
                    .offset(offset)
                    .limit(limit)
                )
                models = session.execute(stmt).scalars().all()
                return [self._model_to_domain(m) for m in models]
        except OperationalError as exc:
            logger.error("Postgres database unavailable during lifecycle list_active: %s", exc)
            raise IncidentLifecycleStorageUnavailableError(
                "Persistent storage is temporarily unavailable."
            ) from exc

    def _model_to_domain(self, model: IncidentLifecycleRecordModel) -> IncidentLifecycleRecord:
        decision = None
        if model.latest_decision:
            decision = IncidentDecision.model_validate(model.latest_decision)

        transitions = []
        if model.transition_history:
            for t in model.transition_history:
                transitions.append(IncidentLifecycleTransition.model_validate(t))

        closure = None
        if model.closure_summary:
            closure = IncidentClosureSummary.model_validate(model.closure_summary)

        return IncidentLifecycleRecord(
            incident_id=model.incident_id,
            tenant_id=model.tenant_id,
            host_id=model.host_id,
            environment=model.environment,
            state=IncidentLifecycleState(model.state),
            version=model.version,
            analysis_id=model.analysis_id,
            plan_id=model.plan_id,
            approval_id=model.approval_id,
            task_id=model.task_id,
            latest_decision=decision,
            transition_history=transitions,
            blocking_conditions=model.blocking_conditions or [],
            closure_summary=closure,
            metadata=model.metadata_json or {},
            created_at=model.created_at,
            updated_at=model.updated_at,
        )


class InMemoryIncidentLifecycleRepository:
    """Thread-safe in-memory lifecycle repository for unit tests and deterministic simulations."""

    def __init__(self) -> None:
        self._records: dict[tuple[str, str], IncidentLifecycleRecord] = {}

    def save(
        self,
        record: IncidentLifecycleRecord,
        *,
        expected_version: int | None = None,
    ) -> IncidentLifecycleRecord:
        key = (record.tenant_id, record.incident_id)
        existing = self._records.get(key)
        if existing is not None and expected_version is not None:
            if existing.version != expected_version:
                raise IncidentLifecycleConcurrencyError(
                    f"Concurrency conflict for incident '{record.incident_id}': "
                    f"expected version {expected_version}, but memory record is at {existing.version}."
                )

        # Deep clone via model_dump / model_validate to prevent shared state side-effects
        cloned = IncidentLifecycleRecord.model_validate(record.model_dump())
        self._records[key] = cloned
        return cloned

    def get(
        self,
        tenant_id: str,
        incident_id: str,
    ) -> IncidentLifecycleRecord | None:
        key = (tenant_id, incident_id)
        existing = self._records.get(key)
        if existing is None:
            return None
        return IncidentLifecycleRecord.model_validate(existing.model_dump())

    def list_for_tenant(
        self,
        tenant_id: str,
        *,
        state: IncidentLifecycleState | str | None = None,
        limit: int = 100,
    ) -> list[IncidentLifecycleRecord]:
        s_val = state.value if isinstance(state, Enum) else (str(state) if state else None)
        results = [
            IncidentLifecycleRecord.model_validate(rec.model_dump())
            for (t_id, _), rec in self._records.items()
            if t_id == tenant_id and (s_val is None or rec.state.value == s_val)
        ]
        results.sort(key=lambda r: r.updated_at, reverse=True)
        return results[:limit]

    def list_active(
        self,
        tenant_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> list[IncidentLifecycleRecord]:
        results = [
            IncidentLifecycleRecord.model_validate(rec.model_dump())
            for (t_id, _), rec in self._records.items()
            if t_id == tenant_id and rec.state != IncidentLifecycleState.CLOSED
        ]
        results.sort(key=lambda r: r.updated_at, reverse=True)
        return results[offset : offset + limit]
