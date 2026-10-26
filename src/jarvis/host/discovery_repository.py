"""
Repository protocol and PostgreSQL implementation for host discovery runs and reconciliation plans.

M10.4 — Governed Host Discovery and Inventory Reconciliation.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from enum import Enum
import logging
from typing import Any, Callable, Protocol, Sequence, runtime_checkable

from sqlalchemy import desc, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from jarvis.db.models import HostDiscoveryRunModel, HostReconciliationPlanModel
from jarvis.db.session import SessionLocal
from jarvis.domain.host_discovery import (
    DiscoveredHost,
    DiscoveryDiagnostic,
    DiscoveryRun,
    DiscoveryRunStatus,
    DiscoverySourceType,
    HostReconciliationPlan,
    ReconciliationActionItem,
    ReconciliationActionType,
    ReconciliationPlanStatus,
)

logger = logging.getLogger("jarvis.host.discovery_repository")


def _to_json_safe(val: Any) -> Any:
    if val is None:
        return None
    if isinstance(val, (datetime, date)):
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


class DiscoveryStorageUnavailableError(Exception):
    """Raised when the persistent discovery storage backend is unavailable."""


@runtime_checkable
class HostDiscoveryRepository(Protocol):
    """Protocol for persisting and retrieving discovery runs and reconciliation plans."""

    async def save_discovery_run(self, run: DiscoveryRun) -> DiscoveryRun:
        """Save a new or completed discovery run."""
        ...

    async def get_discovery_run(self, tenant_id: str, run_id: str) -> DiscoveryRun | None:
        """Get a discovery run scoped by tenant_id."""
        ...

    async def list_discovery_runs(
        self,
        tenant_id: str,
        limit: int = 50,
        provider_type: str | None = None,
    ) -> Sequence[DiscoveryRun]:
        """List discovery runs for a tenant in reverse chronological order."""
        ...

    async def save_reconciliation_plan(self, plan: HostReconciliationPlan) -> HostReconciliationPlan:
        """Save or update an advisory reconciliation plan."""
        ...

    async def get_reconciliation_plan(self, tenant_id: str, plan_id: str) -> HostReconciliationPlan | None:
        """Get a reconciliation plan scoped by tenant_id."""
        ...

    async def list_reconciliation_plans(
        self,
        tenant_id: str,
        limit: int = 50,
        status: ReconciliationPlanStatus | str | None = None,
    ) -> Sequence[HostReconciliationPlan]:
        """List reconciliation plans for a tenant in reverse chronological order."""
        ...


class PostgresHostDiscoveryRepository:
    """PostgreSQL-backed durable discovery runs and reconciliation plans repository."""

    def __init__(self, session_factory: Callable[[], Session] | None = None) -> None:
        self._session_factory = session_factory or SessionLocal
        self._backend_available: bool = True

    def set_backend_available(self, available: bool) -> None:
        self._backend_available = available

    def _ensure_backend_available(self) -> None:
        if not self._backend_available:
            raise DiscoveryStorageUnavailableError("Discovery persistence backend is unavailable.")

    def _run_model_to_domain(self, model: HostDiscoveryRunModel) -> DiscoveryRun:
        discovered_hosts = [
            DiscoveredHost.model_validate(h) if isinstance(h, dict) else h
            for h in (model.discovered_hosts or [])
        ]
        diagnostics = [
            DiscoveryDiagnostic.model_validate(d) if isinstance(d, dict) else d
            for d in (model.diagnostics or [])
        ]
        return DiscoveryRun(
            run_id=model.run_id,
            tenant_id=model.tenant_id,
            provider_type=model.provider_type,
            status=DiscoveryRunStatus(model.status),
            started_at=model.started_at,
            completed_at=model.completed_at,
            total_discovered=model.total_discovered,
            discovered_hosts=discovered_hosts,
            diagnostics=diagnostics,
            is_truncated=model.is_truncated,
            pagination_token=model.pagination_token,
            options=model.options or {},
            error_message=model.error_message,
        )

    def _plan_model_to_domain(self, model: HostReconciliationPlanModel) -> HostReconciliationPlan:
        actions = [
            ReconciliationActionItem.model_validate(a) if isinstance(a, dict) else a
            for a in (model.proposed_actions or [])
        ]
        return HostReconciliationPlan(
            plan_id=model.plan_id,
            tenant_id=model.tenant_id,
            run_id=model.run_id,
            status=ReconciliationPlanStatus(model.status),
            created_at=model.created_at,
            applied_at=model.applied_at,
            applied_by=model.applied_by,
            summary=model.summary or {},
            proposed_actions=actions,
            execution_results=model.execution_results or [],
        )

    async def save_discovery_run(self, run: DiscoveryRun) -> DiscoveryRun:
        self._ensure_backend_available()
        session = self._session_factory()
        try:
            model = session.get(HostDiscoveryRunModel, run.run_id)
            if model is None:
                model = HostDiscoveryRunModel(
                    run_id=run.run_id,
                    tenant_id=run.tenant_id,
                    provider_type=str(run.provider_type),
                    status=run.status.value,
                    total_discovered=run.total_discovered,
                    discovered_hosts=[_to_json_safe(h) for h in run.discovered_hosts],
                    diagnostics=[_to_json_safe(d) for d in run.diagnostics],
                    is_truncated=run.is_truncated,
                    pagination_token=run.pagination_token,
                    options=_to_json_safe(run.options) or {},
                    error_message=run.error_message,
                    started_at=run.started_at,
                    completed_at=run.completed_at,
                    created_at=datetime.now(timezone.utc),
                )
                session.add(model)
            else:
                model.status = run.status.value
                model.total_discovered = run.total_discovered
                model.discovered_hosts = [_to_json_safe(h) for h in run.discovered_hosts]
                model.diagnostics = [_to_json_safe(d) for d in run.diagnostics]
                model.is_truncated = run.is_truncated
                model.pagination_token = run.pagination_token
                model.options = _to_json_safe(run.options) or {}
                model.error_message = run.error_message
                model.completed_at = run.completed_at

            session.commit()
            return self._run_model_to_domain(model)
        except OperationalError as exc:
            session.rollback()
            raise DiscoveryStorageUnavailableError(f"Database operational error: {exc}") from exc
        finally:
            session.close()

    async def get_discovery_run(self, tenant_id: str, run_id: str) -> DiscoveryRun | None:
        self._ensure_backend_available()
        session = self._session_factory()
        try:
            stmt = select(HostDiscoveryRunModel).where(
                HostDiscoveryRunModel.tenant_id == tenant_id,
                HostDiscoveryRunModel.run_id == run_id,
            )
            model = session.scalar(stmt)
            if model is None:
                return None
            return self._run_model_to_domain(model)
        except OperationalError as exc:
            raise DiscoveryStorageUnavailableError(f"Database operational error: {exc}") from exc
        finally:
            session.close()

    async def list_discovery_runs(
        self,
        tenant_id: str,
        limit: int = 50,
        provider_type: str | None = None,
    ) -> Sequence[DiscoveryRun]:
        self._ensure_backend_available()
        session = self._session_factory()
        try:
            stmt = select(HostDiscoveryRunModel).where(HostDiscoveryRunModel.tenant_id == tenant_id)
            if provider_type:
                stmt = stmt.where(HostDiscoveryRunModel.provider_type == provider_type)
            stmt = stmt.order_by(desc(HostDiscoveryRunModel.created_at)).limit(limit)
            results = session.scalars(stmt).all()
            return [self._run_model_to_domain(m) for m in results]
        except OperationalError as exc:
            raise DiscoveryStorageUnavailableError(f"Database operational error: {exc}") from exc
        finally:
            session.close()

    async def save_reconciliation_plan(self, plan: HostReconciliationPlan) -> HostReconciliationPlan:
        self._ensure_backend_available()
        session = self._session_factory()
        try:
            model = session.get(HostReconciliationPlanModel, plan.plan_id)
            if model is None:
                model = HostReconciliationPlanModel(
                    plan_id=plan.plan_id,
                    tenant_id=plan.tenant_id,
                    run_id=plan.run_id,
                    status=plan.status.value,
                    summary=_to_json_safe(plan.summary) or {},
                    proposed_actions=[_to_json_safe(a) for a in plan.proposed_actions],
                    execution_results=_to_json_safe(plan.execution_results) or [],
                    applied_by=plan.applied_by,
                    applied_at=plan.applied_at,
                    created_at=plan.created_at,
                )
                session.add(model)
            else:
                model.status = plan.status.value
                model.summary = _to_json_safe(plan.summary) or {}
                model.proposed_actions = [_to_json_safe(a) for a in plan.proposed_actions]
                model.execution_results = _to_json_safe(plan.execution_results) or []
                model.applied_by = plan.applied_by
                model.applied_at = plan.applied_at

            session.commit()
            return self._plan_model_to_domain(model)
        except OperationalError as exc:
            session.rollback()
            raise DiscoveryStorageUnavailableError(f"Database operational error: {exc}") from exc
        finally:
            session.close()

    async def get_reconciliation_plan(self, tenant_id: str, plan_id: str) -> HostReconciliationPlan | None:
        self._ensure_backend_available()
        session = self._session_factory()
        try:
            stmt = select(HostReconciliationPlanModel).where(
                HostReconciliationPlanModel.tenant_id == tenant_id,
                HostReconciliationPlanModel.plan_id == plan_id,
            )
            model = session.scalar(stmt)
            if model is None:
                return None
            return self._plan_model_to_domain(model)
        except OperationalError as exc:
            raise DiscoveryStorageUnavailableError(f"Database operational error: {exc}") from exc
        finally:
            session.close()

    async def list_reconciliation_plans(
        self,
        tenant_id: str,
        limit: int = 50,
        status: ReconciliationPlanStatus | str | None = None,
    ) -> Sequence[HostReconciliationPlan]:
        self._ensure_backend_available()
        session = self._session_factory()
        try:
            stmt = select(HostReconciliationPlanModel).where(HostReconciliationPlanModel.tenant_id == tenant_id)
            if status is not None:
                status_str = status.value if hasattr(status, "value") else str(status)
                stmt = stmt.where(HostReconciliationPlanModel.status == status_str)
            stmt = stmt.order_by(desc(HostReconciliationPlanModel.created_at)).limit(limit)
            results = session.scalars(stmt).all()
            return [self._plan_model_to_domain(m) for m in results]
        except OperationalError as exc:
            raise DiscoveryStorageUnavailableError(f"Database operational error: {exc}") from exc
        finally:
            session.close()

    async def get_run(self, run_id: str, tenant_id: str = "") -> DiscoveryRun | None:
        return await self.get_discovery_run(tenant_id, run_id)

    async def list_runs_for_tenant(self, tenant_id: str, limit: int = 50) -> Sequence[DiscoveryRun]:
        return await self.list_discovery_runs(tenant_id, limit=limit)

    async def get_plan(self, plan_id: str, tenant_id: str = "") -> HostReconciliationPlan | None:
        return await self.get_reconciliation_plan(tenant_id, plan_id)

    async def list_plans_for_tenant(self, tenant_id: str, limit: int = 50) -> Sequence[HostReconciliationPlan]:
        return await self.list_reconciliation_plans(tenant_id, limit=limit)

    async def save_run(self, run: DiscoveryRun) -> DiscoveryRun:
        return await self.save_discovery_run(run)

    async def save_plan(self, plan: HostReconciliationPlan) -> HostReconciliationPlan:
        return await self.save_reconciliation_plan(plan)


class InMemoryHostDiscoveryRepository:
    """In-memory implementation of HostDiscoveryRepository for fast test isolation."""

    def __init__(self) -> None:
        self._runs: dict[str, DiscoveryRun] = {}
        self._plans: dict[str, HostReconciliationPlan] = {}

    async def save_discovery_run(self, run: DiscoveryRun) -> DiscoveryRun:
        self._runs[run.run_id] = run
        return run

    async def get_discovery_run(self, tenant_id: str, run_id: str) -> DiscoveryRun | None:
        run = self._runs.get(run_id)
        if run and run.tenant_id == tenant_id:
            return run
        return None

    async def list_discovery_runs(
        self,
        tenant_id: str,
        limit: int = 50,
        provider_type: str | None = None,
    ) -> Sequence[DiscoveryRun]:
        matching = [
            r for r in self._runs.values()
            if r.tenant_id == tenant_id and (not provider_type or r.provider_type == provider_type)
        ]
        matching.sort(key=lambda r: r.started_at, reverse=True)
        return matching[:limit]

    async def save_reconciliation_plan(self, plan: HostReconciliationPlan) -> HostReconciliationPlan:
        self._plans[plan.plan_id] = plan
        return plan

    async def get_reconciliation_plan(self, tenant_id: str, plan_id: str) -> HostReconciliationPlan | None:
        plan = self._plans.get(plan_id)
        if plan and plan.tenant_id == tenant_id:
            return plan
        return None

    async def list_reconciliation_plans(
        self,
        tenant_id: str,
        limit: int = 50,
        status: ReconciliationPlanStatus | str | None = None,
    ) -> Sequence[HostReconciliationPlan]:
        status_val = status.value if hasattr(status, "value") else (str(status) if status else None)
        matching = [
            p for p in self._plans.values()
            if p.tenant_id == tenant_id and (status_val is None or p.status.value == status_val)
        ]
        matching.sort(key=lambda p: p.created_at, reverse=True)
        return matching[:limit]

    async def get_run(self, run_id: str, tenant_id: str = "") -> DiscoveryRun | None:
        return await self.get_discovery_run(tenant_id, run_id)

    async def list_runs_for_tenant(self, tenant_id: str, limit: int = 50) -> Sequence[DiscoveryRun]:
        return await self.list_discovery_runs(tenant_id, limit=limit)

    async def get_plan(self, plan_id: str, tenant_id: str = "") -> HostReconciliationPlan | None:
        return await self.get_reconciliation_plan(tenant_id, plan_id)

    async def list_plans_for_tenant(self, tenant_id: str, limit: int = 50) -> Sequence[HostReconciliationPlan]:
        return await self.list_reconciliation_plans(tenant_id, limit=limit)

    async def save_run(self, run: DiscoveryRun) -> DiscoveryRun:
        return await self.save_discovery_run(run)

    async def save_plan(self, plan: HostReconciliationPlan) -> HostReconciliationPlan:
        return await self.save_reconciliation_plan(plan)
