"""
Host inventory repository for DevOps Jarvis M10.1C.

Provides tenant-scoped persistence and retrieval of host inventory models.
No un-scoped global host lookups are permitted.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Protocol

from jarvis.domain.host import (
    DuplicateHostError,
    Host,
    HostAvailabilityStatus,
    HostConcurrencyConflictError,
    HostLifecycleStatus,
    HostNotFoundError,
    HostUnavailableError,
    InvalidHostConfigurationError,
)


class HostRepository(Protocol):
    """Storage interface for host inventory registry records."""

    def register(self, host: Host, *, actor_id: str | None = None) -> Host:
        """Register a new host for a tenant."""
        ...

    def get(
        self,
        host_id: str,
        *,
        tenant_id: str,
    ) -> Host | None:
        """Retrieve a host by ID strictly scoped to tenant."""
        ...

    def get_by_hostname(
        self,
        hostname: str,
        *,
        tenant_id: str,
    ) -> Host | None:
        """Retrieve a host by hostname strictly scoped to tenant."""
        ...

    def list_for_tenant(
        self,
        tenant_id: str,
        *,
        environment: str | None = None,
        enabled_only: bool = False,
        lifecycle_status: str | None = None,
    ) -> list[Host]:
        """List all hosts for a tenant with optional filtering."""
        ...

    def update(
        self,
        host: Host,
        *,
        expected_version: int | None = None,
        actor_id: str | None = None,
    ) -> Host:
        """Update an existing host registration with concurrency check."""
        ...

    def set_enabled(
        self,
        host_id: str,
        enabled: bool,
        *,
        tenant_id: str,
        actor_id: str | None = None,
    ) -> Host:
        """Enable or disable a host."""
        ...

    def set_lifecycle_status(
        self,
        host_id: str,
        lifecycle_status: HostLifecycleStatus | str,
        *,
        tenant_id: str,
        actor_id: str | None = None,
    ) -> Host:
        """Update lifecycle status of a host."""
        ...

    def set_availability_status(
        self,
        host_id: str,
        availability_status: HostAvailabilityStatus | str,
        *,
        tenant_id: str,
        actor_id: str | None = None,
    ) -> Host:
        """Update availability status of a host."""
        ...

    def decommission(
        self,
        host_id: str,
        *,
        tenant_id: str,
        actor_id: str | None = None,
    ) -> Host:
        """Decommission a host without deleting record."""
        ...

    def delete(
        self,
        host_id: str,
        *,
        tenant_id: str,
    ) -> bool:
        """Delete a host registration."""
        ...


class InMemoryHostRepository:
    """
    Deterministic in-memory host inventory repository for tests and local execution.

    Enforces strict tenant scoping and rejects cross-tenant visibility.
    """

    def __init__(self) -> None:
        self._hosts: dict[tuple[str, str], Host] = {}  # (tenant_id, host_id) -> Host
        self._transitions: list[dict[str, Any]] = []
        self._backend_available: bool = True

    def set_backend_available(self, available: bool) -> None:
        """Simulate backend availability / outage for testing resilience."""
        self._backend_available = available

    def _ensure_backend_available(self) -> None:
        if not self._backend_available:
            raise HostUnavailableError("Host inventory storage backend is unavailable.")

    def register(self, host: Host, *, actor_id: str | None = None) -> Host:
        self._ensure_backend_available()
        # Verify no duplicate host_id within the same tenant
        key = (host.tenant_id, host.host_id)
        if key in self._hosts:
            raise DuplicateHostError(
                f"Host '{host.host_id}' is already registered for tenant '{host.tenant_id}'."
            )

        # Verify no duplicate hostname within the same tenant (case-insensitive)
        for existing in self._hosts.values():
            if existing.tenant_id == host.tenant_id and existing.hostname.lower() == host.hostname.lower():
                raise DuplicateHostError(
                    f"Host with hostname '{host.hostname}' is already registered for tenant '{host.tenant_id}'."
                )

        now = datetime.now(timezone.utc)
        saved = host.model_copy(
            update={
                "registered_at": now,
                "updated_at": now,
                "inventory_version": 1,
            }
        )
        self._hosts[key] = saved
        self._transitions.append({
            "transition_id": f"t-{len(self._transitions)+1}",
            "tenant_id": host.tenant_id,
            "host_id": host.host_id,
            "transition_type": "REGISTRATION",
            "from_state": None,
            "to_state": str(saved.lifecycle_status.value if hasattr(saved.lifecycle_status, "value") else saved.lifecycle_status),
            "actor_id": actor_id,
            "details": {"hostname": host.hostname},
            "created_at": now.isoformat(),
        })
        return saved

    def save(self, host: Host, *, actor_id: str | None = None) -> Host:
        """Alias for register to support callers expecting a save interface."""
        return self.register(host, actor_id=actor_id)

    def get(
        self,
        host_id: str,
        *,
        tenant_id: str,
    ) -> Host | None:
        self._ensure_backend_available()
        return self._hosts.get((tenant_id, host_id))

    def get_by_hostname(
        self,
        hostname: str,
        *,
        tenant_id: str,
    ) -> Host | None:
        self._ensure_backend_available()
        target = hostname.lower()
        for host in self._hosts.values():
            if host.tenant_id == tenant_id and host.hostname.lower() == target:
                return host
        return None

    def list_for_tenant(
        self,
        tenant_id: str,
        *,
        environment: str | None = None,
        enabled_only: bool = False,
        lifecycle_status: str | None = None,
    ) -> list[Host]:
        self._ensure_backend_available()
        results = [
            h for h in self._hosts.values()
            if h.tenant_id == tenant_id
            and (environment is None or h.environment == environment)
            and (not enabled_only or h.enabled)
            and (lifecycle_status is None or str(h.lifecycle_status.value if hasattr(h.lifecycle_status, "value") else h.lifecycle_status) == lifecycle_status)
        ]
        return sorted(results, key=lambda h: h.hostname)

    def update(
        self,
        host: Host,
        *,
        expected_version: int | None = None,
        actor_id: str | None = None,
    ) -> Host:
        self._ensure_backend_available()
        key = (host.tenant_id, host.host_id)
        existing = self._hosts.get(key)
        if existing is None:
            raise HostNotFoundError(
                f"Host '{host.host_id}' not found for tenant '{host.tenant_id}'."
            )

        target_expected = expected_version if expected_version is not None else host.inventory_version
        if existing.inventory_version != target_expected:
            raise HostConcurrencyConflictError(
                f"Concurrent update conflict on host '{host.host_id}': "
                f"expected version {target_expected}, current storage version is {existing.inventory_version}."
            )

        if host.hostname.lower() != existing.hostname.lower():
            for other_key, other in self._hosts.items():
                if other_key != key and other.tenant_id == host.tenant_id and other.hostname.lower() == host.hostname.lower():
                    raise DuplicateHostError(
                        f"Host with hostname '{host.hostname}' is already registered for tenant '{host.tenant_id}'."
                    )

        now = datetime.now(timezone.utc)
        old_version = existing.inventory_version
        new_version = old_version + 1
        updated = host.model_copy(
            update={
                "updated_at": now,
                "inventory_version": new_version,
            }
        )
        self._hosts[key] = updated
        self._transitions.append({
            "transition_id": f"t-{len(self._transitions)+1}",
            "tenant_id": host.tenant_id,
            "host_id": host.host_id,
            "transition_type": "UPDATE",
            "from_state": f"v{old_version}",
            "to_state": f"v{new_version}",
            "actor_id": actor_id,
            "details": {"version_transition": [old_version, new_version]},
            "created_at": now.isoformat(),
        })
        return updated

    def set_enabled(
        self,
        host_id: str,
        enabled: bool,
        *,
        tenant_id: str,
        actor_id: str | None = None,
    ) -> Host:
        self._ensure_backend_available()
        key = (tenant_id, host_id)
        existing = self._hosts.get(key)
        if existing is None:
            raise HostNotFoundError(
                f"Host '{host_id}' not found for tenant '{tenant_id}'."
            )
        now = datetime.now(timezone.utc)
        updated = existing.model_copy(
            update={
                "enabled": enabled,
                "updated_at": now,
                "inventory_version": existing.inventory_version + 1,
            }
        )
        self._hosts[key] = updated
        self._transitions.append({
            "transition_id": f"t-{len(self._transitions)+1}",
            "tenant_id": tenant_id,
            "host_id": host_id,
            "transition_type": "ENABLE" if enabled else "DISABLE",
            "from_state": str(existing.enabled),
            "to_state": str(enabled),
            "actor_id": actor_id,
            "details": {"enabled": enabled},
            "created_at": now.isoformat(),
        })
        return updated

    def set_lifecycle_status(
        self,
        host_id: str,
        lifecycle_status: HostLifecycleStatus | str,
        *,
        tenant_id: str,
        actor_id: str | None = None,
    ) -> Host:
        self._ensure_backend_available()
        key = (tenant_id, host_id)
        existing = self._hosts.get(key)
        if existing is None:
            raise HostNotFoundError(
                f"Host '{host_id}' not found for tenant '{tenant_id}'."
            )
        now = datetime.now(timezone.utc)
        target = HostLifecycleStatus(lifecycle_status) if isinstance(lifecycle_status, str) else lifecycle_status
        updated = existing.model_copy(
            update={
                "lifecycle_status": target,
                "updated_at": now,
                "inventory_version": existing.inventory_version + 1,
            }
        )
        self._hosts[key] = updated
        self._transitions.append({
            "transition_id": f"t-{len(self._transitions)+1}",
            "tenant_id": tenant_id,
            "host_id": host_id,
            "transition_type": "LIFECYCLE_CHANGE",
            "from_state": str(existing.lifecycle_status.value if hasattr(existing.lifecycle_status, "value") else existing.lifecycle_status),
            "to_state": str(target.value if hasattr(target, "value") else target),
            "actor_id": actor_id,
            "details": {"lifecycle_status": str(target)},
            "created_at": now.isoformat(),
        })
        return updated

    def set_availability_status(
        self,
        host_id: str,
        availability_status: HostAvailabilityStatus | str,
        *,
        tenant_id: str,
        actor_id: str | None = None,
    ) -> Host:
        self._ensure_backend_available()
        key = (tenant_id, host_id)
        existing = self._hosts.get(key)
        if existing is None:
            raise HostNotFoundError(
                f"Host '{host_id}' not found for tenant '{tenant_id}'."
            )
        now = datetime.now(timezone.utc)
        target = HostAvailabilityStatus(availability_status) if isinstance(availability_status, str) else availability_status
        updated = existing.model_copy(
            update={
                "availability_status": target,
                "updated_at": now,
                "inventory_version": existing.inventory_version + 1,
            }
        )
        self._hosts[key] = updated
        self._transitions.append({
            "transition_id": f"t-{len(self._transitions)+1}",
            "tenant_id": tenant_id,
            "host_id": host_id,
            "transition_type": "AVAILABILITY_CHANGE",
            "from_state": str(existing.availability_status.value if hasattr(existing.availability_status, "value") else existing.availability_status),
            "to_state": str(target.value if hasattr(target, "value") else target),
            "actor_id": actor_id,
            "details": {"availability_status": str(target)},
            "created_at": now.isoformat(),
        })
        return updated

    def decommission(
        self,
        host_id: str,
        *,
        tenant_id: str,
        actor_id: str | None = None,
    ) -> Host:
        self._ensure_backend_available()
        key = (tenant_id, host_id)
        existing = self._hosts.get(key)
        if existing is None:
            raise HostNotFoundError(
                f"Host '{host_id}' not found for tenant '{tenant_id}'."
            )
        now = datetime.now(timezone.utc)
        updated = existing.model_copy(
            update={
                "lifecycle_status": HostLifecycleStatus.DECOMMISSIONED,
                "enabled": False,
                "updated_at": now,
                "inventory_version": existing.inventory_version + 1,
            }
        )
        self._hosts[key] = updated
        self._transitions.append({
            "transition_id": f"t-{len(self._transitions)+1}",
            "tenant_id": tenant_id,
            "host_id": host_id,
            "transition_type": "DECOMMISSION",
            "from_state": str(existing.lifecycle_status.value if hasattr(existing.lifecycle_status, "value") else existing.lifecycle_status),
            "to_state": HostLifecycleStatus.DECOMMISSIONED.value,
            "actor_id": actor_id,
            "details": {"enabled": False, "lifecycle_status": HostLifecycleStatus.DECOMMISSIONED.value},
            "created_at": now.isoformat(),
        })
        return updated

    def delete(
        self,
        host_id: str,
        *,
        tenant_id: str,
    ) -> bool:
        self._ensure_backend_available()
        key = (tenant_id, host_id)
        if key in self._hosts:
            del self._hosts[key]
            return True
        return False

    def get_state_transitions(
        self,
        host_id: str,
        *,
        tenant_id: str,
    ) -> list[dict[str, Any]]:
        self._ensure_backend_available()
        return [
            t for t in self._transitions
            if t["tenant_id"] == tenant_id and t["host_id"] == host_id
        ]


# Re-export PostgreSQL persistent implementation
from jarvis.host.postgres_repository import PostgresHostRepository
