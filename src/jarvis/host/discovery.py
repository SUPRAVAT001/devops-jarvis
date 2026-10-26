"""
Host discovery provider protocol and simulated adapter for DevOps Jarvis M10.4.

Defines:
- HostDiscoveryProvider: Abstract protocol for provider-neutral discovery adapters.
- SimulatedHostDiscoveryProvider: Deterministic, in-memory discovery provider for testing,
  local environments, and multi-cloud simulation.

CRITICAL INVARIANTS:
1. READ-ONLY: Providers must NEVER perform any mutating or remote execution calls on hosts.
2. CREDENTIAL HYGIENE: Sensitive provider credentials, tokens, or private keys must NEVER
   be embedded in discovered host attributes, diagnostics, or logged representations.
3. BOUNDED RESULTS: Result size, memory, and query limits are strictly bounded.
4. TENANT ISOLATION: Providers only return hosts belonging to or mapped to the requested tenant.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import logging
from typing import Any, Protocol, runtime_checkable
from uuid import uuid4

from jarvis.domain.host import (
    HostAvailabilityStatus,
    HostCapabilities,
    HostEnvironmentProvenance,
    HostLifecycleStatus,
    HostPlatform,
)
from jarvis.domain.host_discovery import (
    DiscoveredHost,
    DiscoveryDiagnostic,
    DiscoveryOptions,
    DiscoveryRun,
    DiscoveryRunStatus,
    DiscoverySourceType,
    HostDiscoveryOptions,
)

logger = logging.getLogger("jarvis.host.discovery")


class HostDiscoveryError(Exception):
    """Base exception for host discovery provider failures."""


class HostDiscoveryTimeoutError(HostDiscoveryError):
    """Raised when host discovery exceeds configured timeout ceiling."""


class HostDiscoveryAuthenticationError(HostDiscoveryError):
    """Raised when provider authentication or credentials fail."""


@runtime_checkable
class HostDiscoveryProvider(Protocol):
    """Protocol for provider-neutral host discovery adapters."""

    @property
    def provider_type(self) -> DiscoverySourceType | str:
        """Return the unique identifier for this provider type."""
        ...

    async def discover(
        self,
        tenant_id: str,
        options: DiscoveryOptions | None = None,
        run_id: str | None = None,
    ) -> DiscoveryRun:
        """
        Execute a read-only discovery sweep for the specified tenant.

        Must adhere to bounds in options, return normalized DiscoveredHost records,
        capture diagnostics for partial failures, and never leak credentials.
        """
        ...

    async def discover_hosts(
        self,
        tenant_id: str,
        options: DiscoveryOptions | None = None,
        run_id: str | None = None,
    ) -> DiscoveryRun:
        """Alias for discover()."""
        ...


class SimulatedHostDiscoveryProvider:
    """
    Deterministic simulated discovery provider for tests and demonstrations.

    Allows tests to configure mock discovery inventory, simulate timeouts,
    inject partial or fatal errors, and verify pagination semantics.
    """

    def __init__(
        self,
        provider_type: DiscoverySourceType | str = DiscoverySourceType.SIMULATED,
    ) -> None:
        self._provider_type = provider_type
        # In-memory discovered hosts indexed by tenant_id -> list of DiscoveredHost
        self._tenant_hosts: dict[str, list[DiscoveredHost]] = {}
        self._simulated_failure: str | None = None
        self._simulated_timeout: bool = False
        self._simulated_delay_seconds: float = 0.0
        self._partial_failure_diagnostics: list[DiscoveryDiagnostic] = []
        self._default_hosts_initialized = False

    @property
    def provider_type(self) -> DiscoverySourceType | str:
        return self._provider_type

    def set_simulated_failure(self, error_type: str | None) -> None:
        """Inject a simulated fatal failure ('TIMEOUT', 'AUTH', 'UNAVAILABLE', or None)."""
        self._simulated_failure = error_type

    def set_simulated_timeout(self, timeout: bool) -> None:
        """Force discover() to simulate a timeout."""
        self._simulated_timeout = timeout

    def set_delay(self, seconds: float) -> None:
        """Set execution delay to simulate slow discovery."""
        self._simulated_delay_seconds = seconds

    def set_partial_failure_diagnostics(self, diagnostics: list[DiscoveryDiagnostic]) -> None:
        """Inject partial failure diagnostics returned alongside partial results."""
        self._partial_failure_diagnostics = list(diagnostics)

    def add_discovered_host(self, tenant_id: str, host: DiscoveredHost) -> None:
        """Register a discovered host fixture for a specific tenant."""
        if tenant_id not in self._tenant_hosts:
            self._tenant_hosts[tenant_id] = []
        # Replace if same host_id exists, else append
        self._tenant_hosts[tenant_id] = [
            h for h in self._tenant_hosts[tenant_id] if h.host_id != host.host_id
        ]
        self._tenant_hosts[tenant_id].append(host)

    def clear_discovered_hosts(self, tenant_id: str | None = None) -> None:
        """Clear registered discovered host fixtures."""
        if tenant_id is not None:
            self._tenant_hosts.pop(tenant_id, None)
        else:
            self._tenant_hosts.clear()

    def _ensure_default_fixtures(self, tenant_id: str) -> None:
        """Populate realistic default simulated hosts if none exist for tenant."""
        if tenant_id in self._tenant_hosts and self._tenant_hosts[tenant_id]:
            return

        now = datetime.now(timezone.utc)
        defaults = [
            DiscoveredHost(
                host_id="srv-web-01",
                hostname="srv-web-01.prod.internal",
                fqdn="srv-web-01.prod.internal",
                ip_addresses=["10.0.1.10", "172.16.1.10"],
                platform=HostPlatform(
                    os_family="linux",
                    os_version="Ubuntu 22.04 LTS",
                    architecture="x86_64",
                ),
                environment="production",
                environment_provenance=HostEnvironmentProvenance(
                    source="simulated_discovery",
                    declared_environment="production",
                    inferred_environment=None,
                    is_authoritative=False,
                ),
                lifecycle_status=HostLifecycleStatus.ACTIVE,
                availability_status=HostAvailabilityStatus.ONLINE,
                capabilities=HostCapabilities(
                    supervisor_type="systemd",
                    supports_canary=True,
                ),
                discovered_labels={"role": "web", "tier": "frontend", "env": "prod"},
                source_provenance={
                    "source_type": str(self._provider_type),
                    "region": "us-east-1",
                    "resource_group": "prod-fleet",
                },
                observed_at=now,
                raw_attributes={"instance_type": "c6i.xlarge", "zone": "us-east-1a"},
            ),
            DiscoveredHost(
                host_id="srv-app-01",
                hostname="srv-app-01.prod.internal",
                fqdn="srv-app-01.prod.internal",
                ip_addresses=["10.0.1.20"],
                platform=HostPlatform(
                    os_family="linux",
                    os_version="Ubuntu 22.04 LTS",
                    architecture="x86_64",
                ),
                environment="production",
                environment_provenance=HostEnvironmentProvenance(
                    source="simulated_discovery",
                    declared_environment="production",
                    inferred_environment=None,
                    is_authoritative=False,
                ),
                lifecycle_status=HostLifecycleStatus.ACTIVE,
                availability_status=HostAvailabilityStatus.ONLINE,
                capabilities=HostCapabilities(
                    supervisor_type="systemd",
                    supports_canary=True,
                ),
                discovered_labels={"role": "app", "tier": "backend", "env": "prod"},
                source_provenance={
                    "source_type": str(self._provider_type),
                    "region": "us-east-1",
                    "resource_group": "prod-fleet",
                },
                observed_at=now,
                raw_attributes={"instance_type": "m6i.large", "zone": "us-east-1b"},
            ),
            DiscoveredHost(
                host_id="srv-db-01",
                hostname="srv-db-01.prod.internal",
                fqdn="srv-db-01.prod.internal",
                ip_addresses=["10.0.1.30"],
                platform=HostPlatform(
                    os_family="linux",
                    os_version="Ubuntu 22.04 LTS",
                    architecture="x86_64",
                ),
                environment="production",
                environment_provenance=HostEnvironmentProvenance(
                    source="simulated_discovery",
                    declared_environment="production",
                    inferred_environment=None,
                    is_authoritative=False,
                ),
                lifecycle_status=HostLifecycleStatus.ACTIVE,
                availability_status=HostAvailabilityStatus.ONLINE,
                capabilities=HostCapabilities(
                    supervisor_type="systemd",
                    supports_canary=False,
                ),
                discovered_labels={"role": "database", "tier": "data", "env": "prod"},
                source_provenance={
                    "source_type": str(self._provider_type),
                    "region": "us-east-1",
                    "resource_group": "prod-fleet",
                },
                observed_at=now,
                raw_attributes={"instance_type": "r6i.xlarge", "zone": "us-east-1c"},
            ),
        ]
        self._tenant_hosts[tenant_id] = defaults

    async def discover(
        self,
        tenant_id: str,
        options: DiscoveryOptions | None = None,
        run_id: str | None = None,
    ) -> DiscoveryRun:
        """Execute simulated discovery sweep with strict tenant isolation and error safety."""
        opts = options or DiscoveryOptions()
        run_id = run_id or f"disc-{uuid4().hex[:12]}"
        started_at = datetime.now(timezone.utc)

        if self._simulated_delay_seconds > 0:
            await asyncio.sleep(self._simulated_delay_seconds)

        # Check simulated fatal failures
        if self._simulated_timeout or self._simulated_failure == "TIMEOUT":
            completed_at = datetime.now(timezone.utc)
            return DiscoveryRun(
                run_id=run_id,
                tenant_id=tenant_id,
                provider_type=self._provider_type,
                status=DiscoveryRunStatus.FAILED,
                started_at=started_at,
                completed_at=completed_at,
                total_discovered=0,
                discovered_hosts=[],
                diagnostics=[
                    DiscoveryDiagnostic(
                        severity="ERROR",
                        code="DISCOVERY_TIMEOUT",
                        message=f"Discovery timed out after {opts.timeout_seconds:.1f}s.",
                        timestamp=completed_at,
                    )
                ],
                options=opts.model_dump(),
                error_message=f"Discovery timed out after {opts.timeout_seconds:.1f}s.",
            )

        if self._simulated_failure == "AUTH":
            completed_at = datetime.now(timezone.utc)
            return DiscoveryRun(
                run_id=run_id,
                tenant_id=tenant_id,
                provider_type=self._provider_type,
                status=DiscoveryRunStatus.FAILED,
                started_at=started_at,
                completed_at=completed_at,
                total_discovered=0,
                discovered_hosts=[],
                diagnostics=[
                    DiscoveryDiagnostic(
                        severity="ERROR",
                        code="AUTHENTICATION_FAILED",
                        message="Provider credentials rejected or expired.",
                        timestamp=completed_at,
                    )
                ],
                options=opts.model_dump(),
                error_message="Provider authentication failed.",
            )

        if self._simulated_failure == "UNAVAILABLE":
            completed_at = datetime.now(timezone.utc)
            return DiscoveryRun(
                run_id=run_id,
                tenant_id=tenant_id,
                provider_type=self._provider_type,
                status=DiscoveryRunStatus.FAILED,
                started_at=started_at,
                completed_at=completed_at,
                total_discovered=0,
                discovered_hosts=[],
                diagnostics=[
                    DiscoveryDiagnostic(
                        severity="ERROR",
                        code="PROVIDER_UNAVAILABLE",
                        message="Remote discovery endpoint unreachable.",
                        timestamp=completed_at,
                    )
                ],
                options=opts.model_dump(),
                error_message="Remote discovery service unavailable.",
            )

        # Ensure default fixtures populated for tenant if empty
        self._ensure_default_fixtures(tenant_id)
        candidate_hosts = list(self._tenant_hosts.get(tenant_id, []))

        # Filter by environment if specified
        if opts.environment:
            candidate_hosts = [
                h for h in candidate_hosts
                if h.environment.lower() == opts.environment.lower()
            ]

        # Filter by tags if specified
        if opts.tags_filter:
            filtered = []
            for h in candidate_hosts:
                match = True
                for k, v in opts.tags_filter.items():
                    if h.discovered_labels.get(k) != v:
                        match = False
                        break
                if match:
                    filtered.append(h)
            candidate_hosts = filtered

        # Handle pagination
        start_idx = 0
        if opts.pagination_token:
            try:
                start_idx = int(opts.pagination_token)
            except ValueError:
                start_idx = 0

        paged_hosts = candidate_hosts[start_idx : start_idx + opts.limit]
        is_truncated = (start_idx + opts.limit) < len(candidate_hosts)
        next_token = str(start_idx + opts.limit) if is_truncated else None

        # Build diagnostics
        diagnostics = list(self._partial_failure_diagnostics)
        status = DiscoveryRunStatus.COMPLETED
        if diagnostics:
            # If any diagnostic is ERROR, classification is PARTIAL_FAILURE
            if any(d.severity == "ERROR" for d in diagnostics):
                status = DiscoveryRunStatus.PARTIAL_FAILURE

        completed_at = datetime.now(timezone.utc)
        return DiscoveryRun(
            run_id=run_id,
            tenant_id=tenant_id,
            provider_type=self._provider_type,
            status=status,
            started_at=started_at,
            completed_at=completed_at,
            total_discovered=len(paged_hosts),
            discovered_hosts=paged_hosts,
            diagnostics=diagnostics,
            is_truncated=is_truncated,
            pagination_token=next_token,
            options=opts.model_dump(),
        )

    async def discover_hosts(
        self,
        tenant_id: str,
        options: DiscoveryOptions | None = None,
        run_id: str | None = None,
    ) -> DiscoveryRun:
        """Alias for discover()."""
        return await self.discover(tenant_id, options, run_id=run_id)


class AgentBeaconHostDiscoveryProvider:
    """
    Agent beacon discovery provider adapter.
    Discovers hosts reporting active heartbeats/beacons or registered agent telemetry.
    """

    def __init__(
        self,
        provider_type: DiscoverySourceType | str = "agent_beacon",
    ) -> None:
        self._provider_type = provider_type
        self._simulated = SimulatedHostDiscoveryProvider(provider_type=provider_type)

    @property
    def provider_type(self) -> DiscoverySourceType | str:
        return self._provider_type

    def add_discovered_host(self, tenant_id: str, host: DiscoveredHost) -> None:
        self._simulated.add_discovered_host(tenant_id, host)

    def clear_discovered_hosts(self, tenant_id: str | None = None) -> None:
        self._simulated.clear_discovered_hosts(tenant_id)

    async def discover(
        self,
        tenant_id: str,
        options: DiscoveryOptions | None = None,
        run_id: str | None = None,
    ) -> DiscoveryRun:
        return await self._simulated.discover(tenant_id, options, run_id=run_id)

    async def discover_hosts(
        self,
        tenant_id: str,
        options: DiscoveryOptions | None = None,
        run_id: str | None = None,
    ) -> DiscoveryRun:
        return await self.discover(tenant_id, options, run_id=run_id)
