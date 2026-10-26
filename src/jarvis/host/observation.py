"""
Host observation provider abstractions and service implementation for DevOps Jarvis M10.2.

Provides trustworthy, tenant-scoped, read-only observations of host reachability,
health metrics, and system service states without live host mutation.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import logging
from typing import Any, Protocol, runtime_checkable
from uuid import uuid4

from jarvis.domain.host import (
    Host,
    HostAvailabilityStatus,
    HostNotFoundError,
    HostUnauthorizedError,
)
from jarvis.domain.host_observation import (
    HostHealthIndicators,
    HostObservation,
    HostObservationProvenance,
    HostReachability,
    ObservationErrorCategory,
    ObservationStatus,
    ServiceObservation,
)
from jarvis.host.repository import HostRepository
from jarvis.host.resolver import HostResolutionRequest, HostResolver
from jarvis.host.transport import ObservedServiceState

logger = logging.getLogger("jarvis.host.observation")


@runtime_checkable
class HostObservationProvider(Protocol):
    """Protocol for provider-neutral host telemetry collection."""

    async def probe_host(
        self,
        host: Host,
        *,
        correlation_id: str | None = None,
        timeout_seconds: float = 5.0,
    ) -> HostObservation:
        """Probe host reachability, system health indicators, and core services."""
        ...

    async def probe_service(
        self,
        host: Host,
        service_name: str,
        *,
        correlation_id: str | None = None,
        timeout_seconds: float = 5.0,
    ) -> ServiceObservation:
        """Probe the steady-state of an individual service on a host."""
        ...


class SimulatedHostObservationProvider:
    """
    Deterministic in-memory host observation provider for simulation and testing.

    - 100% in-process: zero network/SSH/subprocess/I/O.
    - Explicitly sets is_simulated=True.
    - Configurable fault injection for all failure modes and anomaly test cases.
    """

    def __init__(self) -> None:
        self._provider_unavailable: bool = False
        self._unreachable_hosts: set[str] = set()
        self._timeout_hosts: set[str] = set()
        self._malformed_hosts: set[str] = set()
        self._partial_hosts: set[str] = set()
        self._degraded_hosts: set[str] = set()
        self._stale_offsets: dict[str, float] = {}  # host_id -> seconds in the past
        self._service_overrides: dict[tuple[str, str], ServiceObservation] = {}
        self._health_overrides: dict[str, HostHealthIndicators] = {}
        self._simulated_delay: float = 0.0

    # -----------------------------------------------------------------------
    # Fault Injection Controls
    # -----------------------------------------------------------------------

    def set_provider_unavailable(self, unavailable: bool = True) -> None:
        """Simulate telemetry provider service outage."""
        self._provider_unavailable = unavailable

    def set_host_unreachable(self, host_id: str, unreachable: bool = True) -> None:
        """Simulate host network/transport unreachability."""
        if unreachable:
            self._unreachable_hosts.add(host_id)
        else:
            self._unreachable_hosts.discard(host_id)

    def set_timeout(self, host_id: str, timeout: bool = True) -> None:
        """Simulate probe timeout on target host."""
        if timeout:
            self._timeout_hosts.add(host_id)
        else:
            self._timeout_hosts.discard(host_id)

    def set_malformed_response(self, host_id: str, malformed: bool = True) -> None:
        """Simulate corrupt or malformed telemetry payload from target host."""
        if malformed:
            self._malformed_hosts.add(host_id)
        else:
            self._malformed_hosts.discard(host_id)

    def set_partial_observation(self, host_id: str, partial: bool = True) -> None:
        """Simulate partial telemetry failure (e.g., supervisor query failed)."""
        if partial:
            self._partial_hosts.add(host_id)
        else:
            self._partial_hosts.discard(host_id)

    def set_host_degraded(self, host_id: str, degraded: bool = True) -> None:
        """Simulate degraded host health (e.g. resource saturation)."""
        if degraded:
            self._degraded_hosts.add(host_id)
        else:
            self._degraded_hosts.discard(host_id)

    def set_stale_offset(self, host_id: str, age_seconds: float) -> None:
        """Set an artificial age offset to produce an observation in the past."""
        self._stale_offsets[host_id] = age_seconds

    def set_service_state(
        self,
        host_id: str,
        service_name: str,
        state: ObservedServiceState | str,
        *,
        sub_state: str | None = None,
        pid: int | None = None,
        message: str = "",
        error_details: str | None = None,
    ) -> None:
        """Configure observed state for a specific service on a host."""
        self._service_overrides[(host_id, service_name)] = ServiceObservation(
            service_name=service_name,
            state=state,
            sub_state=sub_state,
            pid=pid,
            message=message,
            error_details=error_details,
            last_changed_at=datetime.now(timezone.utc),
        )

    def set_service_fault(self, host_id: str, service_name: str, state: ObservedServiceState | str) -> None:
        """Alias for set_service_state."""
        self.set_service_state(host_id, service_name, state)

    def set_reachability_fault(self, host_id: str, reachability: HostReachability | str) -> None:
        """Alias for setting host reachability faults."""
        if reachability in (HostReachability.UNREACHABLE, "UNREACHABLE"):
            self.set_host_unreachable(host_id, True)
        elif reachability in (HostReachability.DEGRADED, "DEGRADED"):
            self.set_host_degraded(host_id, True)

    def set_provider_error(self, host_id: str = "", message: str = "") -> None:
        """Alias for set_provider_unavailable."""
        self.set_provider_unavailable(True)

    def set_health_indicators(self, host_id: str, indicators: HostHealthIndicators) -> None:
        """Override health metrics for a host."""
        self._health_overrides[host_id] = indicators

    def set_simulated_delay(self, delay_seconds: float) -> None:
        """Introduce artificial async delay for testing latency / timeouts."""
        self._simulated_delay = delay_seconds

    def reset_faults(self) -> None:
        """Reset all fault injections to nominal baseline."""
        self._provider_unavailable = False
        self._unreachable_hosts.clear()
        self._timeout_hosts.clear()
        self._malformed_hosts.clear()
        self._partial_hosts.clear()
        self._degraded_hosts.clear()
        self._stale_offsets.clear()
        self._service_overrides.clear()
        self._health_overrides.clear()
        self._simulated_delay = 0.0

    # -----------------------------------------------------------------------
    # Probing Implementation
    # -----------------------------------------------------------------------

    async def probe_host(
        self,
        host: Host,
        *,
        correlation_id: str | None = None,
        timeout_seconds: float = 5.0,
    ) -> HostObservation:
        """Probe host reachability, health, and services."""
        start_time = datetime.now(timezone.utc)
        corr_id = correlation_id or str(uuid4())

        if self._simulated_delay > 0:
            await asyncio.sleep(min(self._simulated_delay, timeout_seconds))

        # Check provider outage
        if self._provider_unavailable:
            return HostObservation(
                tenant_id=host.tenant_id,
                host_id=host.host_id,
                hostname=host.hostname,
                environment=host.environment,
                reachability=HostReachability.UNKNOWN,
                overall_status=ObservationStatus.FAILED,
                health_indicators=HostHealthIndicators(supervisor_responsive=False),
                services={},
                provenance=HostObservationProvenance(
                    provider="simulated_probe",
                    correlation_id=corr_id,
                ),
                collection_duration_ms=1.5,
                error_category=ObservationErrorCategory.PROVIDER_UNAVAILABLE,
                error_message="Host telemetry provider is unavailable or down.",
                diagnostic_details="Provider error: Simulated observation agent crash or unreachable endpoint.",
                is_simulated=True,
            )

        # Check timeout
        if host.host_id in self._timeout_hosts:
            return HostObservation(
                tenant_id=host.tenant_id,
                host_id=host.host_id,
                hostname=host.hostname,
                environment=host.environment,
                reachability=HostReachability.UNKNOWN,
                overall_status=ObservationStatus.FAILED,
                health_indicators=HostHealthIndicators(supervisor_responsive=False),
                services={},
                provenance=HostObservationProvenance(
                    provider="simulated_probe",
                    correlation_id=corr_id,
                ),
                collection_duration_ms=timeout_seconds * 1000.0,
                error_category=ObservationErrorCategory.TIMEOUT,
                error_message=f"Host probe timed out after {timeout_seconds:.1f} seconds.",
                diagnostic_details=f"Observation timed out after {timeout_seconds:.1f} seconds waiting for host agent.",
                is_simulated=True,
            )

        # Check unreachable
        if host.host_id in self._unreachable_hosts:
            return HostObservation(
                tenant_id=host.tenant_id,
                host_id=host.host_id,
                hostname=host.hostname,
                environment=host.environment,
                reachability=HostReachability.UNREACHABLE,
                overall_status=ObservationStatus.UNREACHABLE,
                health_indicators=HostHealthIndicators(supervisor_responsive=False),
                services={},
                provenance=HostObservationProvenance(
                    provider="simulated_probe",
                    correlation_id=corr_id,
                ),
                collection_duration_ms=5.0,
                error_category=ObservationErrorCategory.HOST_UNREACHABLE,
                error_message=f"Host '{host.host_id}' ({host.hostname}) is unreachable via network transport.",
                diagnostic_details="Connectivity check failed: TCP connection refused or network route unreachable.",
                is_simulated=True,
            )

        # Check malformed response
        if host.host_id in self._malformed_hosts:
            return HostObservation(
                tenant_id=host.tenant_id,
                host_id=host.host_id,
                hostname=host.hostname,
                environment=host.environment,
                reachability=HostReachability.UNKNOWN,
                overall_status=ObservationStatus.FAILED,
                health_indicators=HostHealthIndicators(supervisor_responsive=False),
                services={},
                provenance=HostObservationProvenance(
                    provider="simulated_probe",
                    correlation_id=corr_id,
                ),
                collection_duration_ms=3.2,
                error_category=ObservationErrorCategory.MALFORMED_RESPONSE,
                error_message="Corrupted or malformed telemetry payload received from host.",
                diagnostic_details="Malformed response: corrupt json payload received.",
                is_simulated=True,
            )

        # Calculate observation timestamp (incorporating simulated stale offset if set)
        collected_at = datetime.now(timezone.utc)
        if host.host_id in self._stale_offsets:
            offset = self._stale_offsets[host.host_id]
            collected_at = collected_at - timedelta(seconds=offset)

        # Check partial observation
        if host.host_id in self._partial_hosts:
            health = HostHealthIndicators(
                cpu_utilization_percent=28.0,
                memory_utilization_percent=45.0,
                disk_utilization_percent=39.0,
                load_average=[0.35, 0.40, 0.38],
                supervisor_responsive=False,
            )
            return HostObservation(
                tenant_id=host.tenant_id,
                host_id=host.host_id,
                hostname=host.hostname,
                environment=host.environment,
                reachability=HostReachability.REACHABLE,
                overall_status=ObservationStatus.PARTIAL,
                health_indicators=health,
                services={},
                provenance=HostObservationProvenance(
                    provider="simulated_probe",
                    collected_at=collected_at,
                    correlation_id=corr_id,
                ),
                collected_at=collected_at,
                collection_duration_ms=8.5,
                error_category=ObservationErrorCategory.PARTIAL_OBSERVATION,
                error_message="Host responded to ping/metrics, but service supervisor failed to respond.",
                is_simulated=True,
            )

        # Nominal or degraded health calculation
        is_degraded = host.host_id in self._degraded_hosts
        if host.host_id in self._health_overrides:
            health = self._health_overrides[host.host_id]
        elif is_degraded:
            health = HostHealthIndicators(
                cpu_utilization_percent=94.5,
                memory_utilization_percent=91.2,
                disk_utilization_percent=88.0,
                load_average=[8.50, 7.20, 5.10],
                supervisor_responsive=True,
            )
        else:
            health = HostHealthIndicators(
                cpu_utilization_percent=24.5,
                memory_utilization_percent=42.1,
                disk_utilization_percent=35.0,
                load_average=[0.12, 0.18, 0.22],
                supervisor_responsive=True,
            )

        # Core services baseline
        default_services = {
            "nginx": ServiceObservation(
                service_name="nginx",
                state=ObservedServiceState.ACTIVE,
                sub_state="running",
                pid=1420,
                message="active (running)",
                last_changed_at=collected_at,
            ),
            "sshd": ServiceObservation(
                service_name="sshd",
                state=ObservedServiceState.ACTIVE,
                sub_state="running",
                pid=982,
                message="active (running)",
                last_changed_at=collected_at,
            ),
        }

        # Apply service overrides for this host
        for (h_id, s_name), s_obs in self._service_overrides.items():
            if h_id == host.host_id:
                default_services[s_name] = s_obs

        # Synthesize overall status
        any_failed_service = any(
            s.state in (ObservedServiceState.FAILED, "failed")
            for s in default_services.values()
        )
        any_degraded_service = any(
            s.state in (ObservedServiceState.DEGRADED, "degraded")
            for s in default_services.values()
        )
        any_unknown_service = any(
            s.state in (ObservedServiceState.UNKNOWN, "unknown")
            for s in default_services.values()
        )

        error_category = None
        diagnostic_details = ""
        if any_failed_service:
            overall_status = ObservationStatus.UNHEALTHY
            error_category = ObservationErrorCategory.PARTIAL_OBSERVATION
            diagnostic_details = "One or more probed services failed."
        elif is_degraded or any_degraded_service or (
            health.cpu_utilization_percent and health.cpu_utilization_percent > 90.0
        ) or (
            health.memory_utilization_percent and health.memory_utilization_percent > 90.0
        ):
            overall_status = ObservationStatus.DEGRADED
            error_category = ObservationErrorCategory.PARTIAL_OBSERVATION
            diagnostic_details = "One or more probed services or resources are degraded."
        elif any_unknown_service:
            overall_status = ObservationStatus.DEGRADED
            error_category = ObservationErrorCategory.UNKNOWN_SERVICE_STATE
            diagnostic_details = "One or more probed services reported an unknown steady-state."
        else:
            overall_status = ObservationStatus.HEALTHY

        # If observation age exceeds threshold, mark status STALE
        stale_threshold = 300
        age = (datetime.now(timezone.utc) - collected_at).total_seconds()
        if age > stale_threshold:
            overall_status = ObservationStatus.STALE

        duration_ms = (datetime.now(timezone.utc) - start_time).total_seconds() * 1000.0

        return HostObservation(
            tenant_id=host.tenant_id,
            host_id=host.host_id,
            hostname=host.hostname,
            environment=host.environment,
            reachability=HostReachability.REACHABLE,
            overall_status=overall_status,
            health_indicators=health,
            services=default_services,
            provenance=HostObservationProvenance(
                provider="simulated_probe",
                collected_at=collected_at,
                correlation_id=corr_id,
            ),
            collected_at=collected_at,
            collection_duration_ms=max(duration_ms, 2.0),
            stale_threshold_seconds=stale_threshold,
            error_category=error_category,
            diagnostic_details=diagnostic_details,
            is_simulated=True,
        )

    async def probe_service(
        self,
        host: Host,
        service_name: str,
        *,
        correlation_id: str | None = None,
        timeout_seconds: float = 5.0,
    ) -> ServiceObservation:
        """Probe an individual service state on the host."""
        if self._provider_unavailable:
            return ServiceObservation(
                service_name=service_name,
                state=ObservedServiceState.UNKNOWN,
                message="Observation provider unavailable.",
                error_details="PROVIDER_UNAVAILABLE",
            )

        if host.host_id in self._unreachable_hosts:
            return ServiceObservation(
                service_name=service_name,
                state=ObservedServiceState.UNKNOWN,
                message="Host unreachable.",
                error_details="HOST_UNREACHABLE",
            )

        override = self._service_overrides.get((host.host_id, service_name))
        if override:
            return override

        # Default fallback: known standard services vs unknown service
        if service_name in ("nginx", "sshd", "systemd-journald"):
            return ServiceObservation(
                service_name=service_name,
                state=ObservedServiceState.ACTIVE,
                sub_state="running",
                pid=1234,
                message="active (running)",
                last_changed_at=datetime.now(timezone.utc),
            )

        return ServiceObservation(
            service_name=service_name,
            state=ObservedServiceState.UNKNOWN,
            sub_state="not-found",
            message=f"Unit {service_name}.service could not be found.",
            error_details="UNKNOWN_SERVICE_STATE",
        )


class HostObservationService:
    """
    Authoritative service orchestrating read-only host telemetry probing.

    Invariants:
    - Strictly scoped to authenticated tenant.
    - Resolves host targets via HostResolver (rejects cross-tenant access).
    - Caches the most recent observation snapshot per (tenant_id, host_id).
    - Emits structured audit events for every observation action.
    - Never authorizes or performs live host mutations.
    """

    ALLOWED_ROLES = {"admin", "operator", "viewer"}

    def __init__(
        self,
        host_resolver: HostResolver | None = None,
        provider: HostObservationProvider | None = None,
        audit_repository: Any | None = None,
        resolver: HostResolver | None = None,
    ) -> None:
        resolved_resolver = host_resolver or resolver
        if resolved_resolver is None:
            raise ValueError("host_resolver is required")
        if provider is None:
            raise ValueError("provider is required")
        self._host_resolver = resolved_resolver
        self._provider = provider
        self._audit_repository = audit_repository
        self._latest_cache: dict[tuple[str, str], HostObservation] = {}
        self._audit_events: list[dict[str, Any]] = []

    def _check_caller_role(self, caller_role: str) -> None:
        """Verify caller role is authorized for read-only observations."""
        norm_role = caller_role.strip().lower()
        if norm_role not in self.ALLOWED_ROLES:
            raise HostUnauthorizedError(
                f"Role '{caller_role}' is not authorized to observe host telemetry."
            )

    def _run_coro(self, coro: Any) -> Any:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None
        if loop and loop.is_running():
            from concurrent.futures import ThreadPoolExecutor
            with ThreadPoolExecutor(max_workers=1) as pool:
                return pool.submit(asyncio.run, coro).result()
        return asyncio.run(coro)

    def probe_host(
        self,
        tenant_id: str,
        host_id: str,
        principal: AuthenticatedPrincipal | None = None,
        *,
        correlation_id: str | None = None,
        expected_environment: str | None = None,
        timeout_seconds: float = 5.0,
    ) -> HostObservation:
        """Synchronous convenience method for probing a host."""
        caller_role = principal.roles[0] if (principal and principal.roles) else "operator"
        caller_id = principal.user_id if principal else "system"
        return self._run_coro(
            self.observe_host(
                tenant_id=tenant_id,
                host_id=host_id,
                caller_role=caller_role,
                caller_id=caller_id,
                correlation_id=correlation_id,
                expected_environment=expected_environment,
                timeout_seconds=timeout_seconds,
            )
        )

    async def observe_host(
        self,
        tenant_id: str,
        host_id: str,
        *,
        caller_role: str = "operator",
        caller_id: str = "system",
        correlation_id: str | None = None,
        expected_environment: str | None = None,
        timeout_seconds: float = 5.0,
    ) -> HostObservation:
        """
        Probe a host's availability, health, and services in a read-only manner.
        """
        self._check_caller_role(caller_role)
        corr_id = correlation_id or str(uuid4())

        # Authoritatively resolve host within tenant scope (offline hosts can still be probed)
        resolution = self._host_resolver.resolve(
            HostResolutionRequest(
                tenant_id=tenant_id,
                host_id=host_id,
                expected_environment=expected_environment,
                require_online=False,
                require_active=False,
            )
        )
        host = resolution.host

        # Probe host state via telemetry provider
        observation = await self._provider.probe_host(
            host,
            correlation_id=corr_id,
            timeout_seconds=timeout_seconds,
        )

        # Store in latest cache
        self._latest_cache[(tenant_id, host_id)] = observation

        # Record structured audit event
        audit_event = {
            "event_type": "HOST_OBSERVATION_AUDIT",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "actor": caller_id,
            "caller_id": caller_id,
            "tenant_id": tenant_id,
            "host_id": host_id,
            "correlation_id": corr_id,
            "reachability": observation.reachability.value if hasattr(observation.reachability, "value") else str(observation.reachability),
            "overall_status": observation.overall_status.value if hasattr(observation.overall_status, "value") else str(observation.overall_status),
            "status": observation.overall_status.value if hasattr(observation.overall_status, "value") else str(observation.overall_status),
            "is_fresh": observation.is_fresh if not callable(observation.is_fresh) else observation.is_fresh(),
            "is_simulated": observation.is_simulated,
        }
        self._audit_events.append(audit_event)
        if self._audit_repository and hasattr(self._audit_repository, "record_event"):
            try:
                self._audit_repository.record_event(
                    event_type="HOST_OBSERVATION_AUDIT",
                    actor=caller_id,
                    payload=audit_event,
                )
            except Exception as e:
                logger.warning(f"Failed to record audit event to repository: {e}")

        return observation

    def get_latest_observation(
        self,
        tenant_id: str,
        host_id: str,
        *,
        caller_role: str = "viewer",
    ) -> HostObservation | None:
        """
        Retrieve the latest cached host observation snapshot.
        Enforces tenant validation via HostResolver.
        """
        self._check_caller_role(caller_role)

        # Validate host exists for tenant
        self._host_resolver.resolve(
            HostResolutionRequest(
                tenant_id=tenant_id,
                host_id=host_id,
                require_online=False,
                require_active=False,
            )
        )

        return self._latest_cache.get((tenant_id, host_id))

    async def observe_service(
        self,
        tenant_id: str,
        host_id: str,
        service_name: str,
        *,
        caller_role: str = "operator",
        caller_id: str = "system",
        correlation_id: str | None = None,
        timeout_seconds: float = 5.0,
    ) -> ServiceObservation:
        """
        Probe the steady-state of an individual service on a host.
        """
        self._check_caller_role(caller_role)
        corr_id = correlation_id or str(uuid4())

        resolution = self._host_resolver.resolve(
            HostResolutionRequest(
                tenant_id=tenant_id,
                host_id=host_id,
                require_online=False,
                require_active=False,
            )
        )
        host = resolution.host

        service_obs = await self._provider.probe_service(
            host,
            service_name,
            correlation_id=corr_id,
            timeout_seconds=timeout_seconds,
        )

        # Update service in cached host observation if present
        cached = self._latest_cache.get((tenant_id, host_id))
        if cached:
            cached.services[service_name] = service_obs

        # Record audit event
        audit_event = {
            "event_type": "HOST_SERVICE_OBSERVATION_PROBED",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "actor": caller_id,
            "caller_id": caller_id,
            "tenant_id": tenant_id,
            "host_id": host_id,
            "service_name": service_name,
            "correlation_id": corr_id,
            "service_state": str(service_obs.state),
        }
        self._audit_events.append(audit_event)

        return service_obs

    def list_observations(
        self,
        tenant_id: str,
        *,
        caller_role: str = "viewer",
    ) -> list[HostObservation]:
        """
        List all cached host observations for the given tenant.
        """
        self._check_caller_role(caller_role)
        return [
            obs for (t_id, _), obs in self._latest_cache.items()
            if t_id == tenant_id
        ]

    def get_audit_events(self, tenant_id: str | None = None) -> list[dict[str, Any]]:
        """Return recorded observation audit events, optionally filtered by tenant."""
        if tenant_id:
            return [e for e in self._audit_events if e.get("tenant_id") == tenant_id]
        return list(self._audit_events)
