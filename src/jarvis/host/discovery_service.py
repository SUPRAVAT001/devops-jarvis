"""
Host discovery and inventory reconciliation orchestration service.

M10.4 — Governed Host Discovery and Inventory Reconciliation.
Coordinates provider-neutral read-only discovery sweeps, records execution runs,
generates advisory reconciliation plans, and safely applies approved inventory actions.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import inspect
import logging
from typing import Any, Sequence
from uuid import uuid4

from jarvis.domain.host import Host
from jarvis.domain.host_discovery import (
    DiscoveryOptions,
    DiscoveryRun,
    DiscoveryRunStatus,
    HostReconciliationPlan,
    ReconciliationPlanStatus,
)
from jarvis.host.discovery import (
    AgentBeaconHostDiscoveryProvider,
    HostDiscoveryError,
    HostDiscoveryProvider,
    HostDiscoveryTimeoutError,
    SimulatedHostDiscoveryProvider,
)
from jarvis.host.discovery_repository import (
    HostDiscoveryRepository,
    InMemoryHostDiscoveryRepository,
)
from jarvis.host.reconciliation import (
    HostReconciliationEngine,
    ReconciliationExecutionError,
    ReconciliationPlanNotFoundError,
)
from jarvis.host.repository import HostRepository

logger = logging.getLogger("jarvis.host.discovery_service")


class HostDiscoveryServiceError(Exception):
    """Base exception for discovery service orchestration errors."""


class ProviderNotFoundError(HostDiscoveryServiceError, ValueError):
    """Raised when an unregistered discovery provider type is requested."""


class DiscoveryRunNotFoundError(HostDiscoveryServiceError, ValueError):
    """Raised when a requested discovery run is not found in the tenant scope."""


async def _invoke_repo(func, *args, **kwargs):
    """Helper to cleanly invoke repository methods whether synchronous or asynchronous."""
    res = func(*args, **kwargs)
    if inspect.isawaitable(res):
        return await res
    return res


class HostDiscoveryService:
    """
    High-level service coordinating host discovery sweeps and inventory reconciliation.
    Strictly tenant-isolated, bounded, non-destructive, and governed.
    """

    def __init__(
        self,
        discovery_repository: HostDiscoveryRepository | None = None,
        host_repository: HostRepository | None = None,
        providers: dict[str, HostDiscoveryProvider] | None = None,
        reconciliation_engine: HostReconciliationEngine | None = None,
    ) -> None:
        self._discovery_repo = discovery_repository or InMemoryHostDiscoveryRepository()
        self._host_repo = host_repository
        self._providers: dict[str, HostDiscoveryProvider] = dict(providers or {})
        if "simulated" not in self._providers:
            self._providers["simulated"] = SimulatedHostDiscoveryProvider()
        if "agent_beacon" not in self._providers:
            self._providers["agent_beacon"] = AgentBeaconHostDiscoveryProvider()
        self._reconciliation_engine = reconciliation_engine or HostReconciliationEngine()

    @property
    def discovery_repository(self) -> HostDiscoveryRepository:
        return self._discovery_repo

    @property
    def host_repository(self) -> HostRepository | None:
        return self._host_repo

    def set_host_repository(self, host_repo: HostRepository) -> None:
        self._host_repo = host_repo

    def register_provider(self, provider_type: str, provider: HostDiscoveryProvider) -> None:
        self._providers[provider_type.lower()] = provider

    def get_provider(self, provider_type: str) -> HostDiscoveryProvider | None:
        return self._providers.get(provider_type.lower())

    async def run_discovery(
        self,
        tenant_id: str,
        options: DiscoveryOptions | None = None,
        provider_type: str | None = None,
    ) -> DiscoveryRun:
        """Convenience alias for execute_discovery, matching API handler conventions."""
        opts = options or DiscoveryOptions()
        p_type = provider_type or getattr(opts, "provider_type", None) or "simulated"
        return await self.execute_discovery(tenant_id=tenant_id, provider_type=p_type, options=opts)

    async def execute_discovery(
        self,
        tenant_id: str,
        provider_type: str = "simulated",
        options: DiscoveryOptions | None = None,
    ) -> DiscoveryRun:
        """
        Execute a bounded, read-only discovery sweep for a tenant.
        Does NOT alter authoritative host inventory.
        """
        provider = self.get_provider(provider_type)
        if provider is None:
            raise ProviderNotFoundError(f"Discovery provider '{provider_type}' is not registered.")

        opts = options or DiscoveryOptions()
        run_id = f"disc-{uuid4().hex[:12]}"
        started_at = datetime.now(timezone.utc)

        try:
            if hasattr(provider, "discover"):
                coro = provider.discover(tenant_id, opts, run_id=run_id)
            else:
                coro = provider.discover_hosts(tenant_id, opts, run_id=run_id)
            run = await asyncio.wait_for(coro, timeout=opts.timeout_seconds)
        except asyncio.TimeoutError:
            logger.warning(
                "Discovery sweep timed out for tenant=%s provider=%s timeout=%ss",
                tenant_id,
                provider_type,
                opts.timeout_seconds,
            )
            run = DiscoveryRun(
                run_id=run_id,
                tenant_id=tenant_id,
                provider_type=provider_type,
                status=DiscoveryRunStatus.TIMED_OUT,
                started_at=started_at,
                completed_at=datetime.now(timezone.utc),
                total_discovered=0,
                discovered_hosts=[],
                diagnostics=[],
                options=opts.model_dump(),
                error_message=f"Discovery sweep timed out after {opts.timeout_seconds} seconds.",
            )
        except Exception as exc:
            logger.error(
                "Discovery sweep failed for tenant=%s provider=%s error=%s",
                tenant_id,
                provider_type,
                exc,
                exc_info=True,
            )
            run = DiscoveryRun(
                run_id=run_id,
                tenant_id=tenant_id,
                provider_type=provider_type,
                status=DiscoveryRunStatus.FAILED,
                started_at=started_at,
                completed_at=datetime.now(timezone.utc),
                total_discovered=0,
                discovered_hosts=[],
                diagnostics=[],
                options=opts.model_dump(),
                error_message=str(exc),
            )

        # Persist run in durable discovery repository
        await self._discovery_repo.save_discovery_run(run)
        return run

    async def get_discovery_run(self, tenant_id: str, run_id: str) -> DiscoveryRun | None:
        return await self._discovery_repo.get_discovery_run(tenant_id, run_id)

    async def list_discovery_runs(
        self,
        tenant_id: str,
        limit: int = 50,
        provider_type: str | None = None,
    ) -> Sequence[DiscoveryRun]:
        return await self._discovery_repo.list_discovery_runs(
            tenant_id=tenant_id,
            limit=limit,
            provider_type=provider_type,
        )

    async def generate_reconciliation_plan(
        self,
        tenant_id: str,
        run_id: str,
        ignore_missing_when_filtered: bool = True,
    ) -> HostReconciliationPlan:
        """
        Compare a completed discovery run against the authoritative host inventory
        to produce an advisory, non-destructive reconciliation plan.
        """
        run = await self._discovery_repo.get_discovery_run(tenant_id, run_id)
        if run is None:
            raise DiscoveryRunNotFoundError(f"Discovery run '{run_id}' not found for tenant '{tenant_id}'.")

        existing_hosts: list[Host] = []
        if self._host_repo is not None:
            raw_hosts = await _invoke_repo(self._host_repo.list_for_tenant, tenant_id)
            existing_hosts = list(raw_hosts)

        plan = self._reconciliation_engine.generate_plan(
            tenant_id=tenant_id,
            discovery_run=run,
            authoritative_hosts=existing_hosts,
            ignore_missing_when_filtered=ignore_missing_when_filtered,
        )

        await self._discovery_repo.save_reconciliation_plan(plan)
        return plan

    async def get_reconciliation_plan(self, tenant_id: str, plan_id: str) -> HostReconciliationPlan | None:
        return await self._discovery_repo.get_reconciliation_plan(tenant_id, plan_id)

    async def list_reconciliation_plans(
        self,
        tenant_id: str,
        limit: int = 50,
        status: ReconciliationPlanStatus | str | None = None,
    ) -> Sequence[HostReconciliationPlan]:
        return await self._discovery_repo.list_reconciliation_plans(
            tenant_id=tenant_id,
            limit=limit,
            status=status,
        )

    async def apply_reconciliation_plan(
        self,
        tenant_id: str,
        plan_id: str,
        applied_by: str | None = None,
        actor_id: str | None = None,
        selective_item_ids: Sequence[str] | None = None,
    ) -> HostReconciliationPlan:
        """
        Apply approved actions from an advisory reconciliation plan into authoritative inventory.
        Enforces optimistic concurrency checks and updates plan status.
        """
        if self._host_repo is None:
            raise ReconciliationExecutionError("Authoritative host repository is not configured on discovery service.")

        plan = await self._discovery_repo.get_reconciliation_plan(tenant_id, plan_id)
        if plan is None:
            raise ReconciliationPlanNotFoundError(f"Reconciliation plan '{plan_id}' not found for tenant '{tenant_id}'.")

        actor = applied_by or actor_id or "operator"
        updated_plan = await self._reconciliation_engine.apply_plan(
            tenant_id=tenant_id,
            plan=plan,
            host_repo=self._host_repo,
            applied_by=actor,
            selective_item_ids=selective_item_ids,
        )

        await self._discovery_repo.save_reconciliation_plan(updated_plan)
        return updated_plan
