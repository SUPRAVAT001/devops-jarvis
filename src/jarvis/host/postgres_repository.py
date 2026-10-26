"""
PostgreSQL-backed persistent, tenant-isolated host inventory repository.

Provides durable, transactional host persistence for DevOps Jarvis M10.3:
- Strict tenant boundary enforcement across all reads, writes, updates, and deletes.
- Optimistic concurrency control and version conflict detection.
- Duplicate host ID and duplicate hostname detection per tenant.
- Audit history tracking via host state transitions.
- Graceful error mapping for storage backend unavailability.
"""

from __future__ import annotations

from datetime import datetime, timezone
import logging
from typing import Any, Callable

from sqlalchemy import delete, func, select
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import Session

from jarvis.db.models import HostModel, HostStateTransitionModel
from jarvis.db.session import SessionLocal
from jarvis.domain.host import (
    DuplicateHostError,
    Host,
    HostAvailabilityStatus,
    HostCapabilities,
    HostConcurrencyConflictError,
    HostEnvironmentProvenance,
    HostLifecycleStatus,
    HostNotFoundError,
    HostPlatform,
    HostUnavailableError,
    InvalidHostConfigurationError,
)

logger = logging.getLogger("jarvis.host.postgres_repository")


class PostgresHostRepository:
    """
    Durable PostgreSQL implementation of the HostRepository protocol.

    Guarantees:
    - Zero cross-tenant data leakage: All SQL queries strictly filter by tenant_id.
    - Transactional consistency and atomic registration/updates.
    - Safe concurrency handling with row-level locks and monotonic inventory_version increments.
    - Audit transition logging so lifecycle and state updates preserve traceability.
    """

    def __init__(
        self,
        session_factory: Callable[[], Session] | None = None,
    ) -> None:
        self._session_factory = session_factory or SessionLocal
        self._backend_available: bool = True

    def set_backend_available(self, available: bool) -> None:
        """Simulate backend availability / outage for testing resilience."""
        self._backend_available = available

    def _ensure_backend_available(self) -> None:
        if not self._backend_available:
            raise HostUnavailableError("Host inventory storage backend is unavailable.")

    def _to_domain(self, model: HostModel) -> Host:
        """Convert a persistent HostModel into an immutable domain Host."""
        platform_data = model.platform
        if isinstance(platform_data, dict):
            platform = HostPlatform.model_validate(platform_data)
        else:
            platform = platform_data

        prov_data = model.environment_provenance
        if isinstance(prov_data, dict):
            provenance = HostEnvironmentProvenance.model_validate(prov_data)
        else:
            provenance = prov_data

        cap_data = model.capabilities
        if isinstance(cap_data, dict):
            capabilities = HostCapabilities.model_validate(cap_data)
        else:
            capabilities = cap_data

        return Host(
            host_id=model.host_id,
            tenant_id=model.tenant_id,
            hostname=model.hostname,
            fqdn=model.fqdn,
            ip_addresses=model.ip_addresses or [],
            platform=platform,
            environment=model.environment,
            environment_provenance=provenance,
            lifecycle_status=HostLifecycleStatus(model.lifecycle_status),
            availability_status=HostAvailabilityStatus(model.availability_status),
            capabilities=capabilities,
            enabled=model.enabled,
            inventory_version=model.inventory_version,
            stale_threshold_seconds=model.stale_threshold_seconds,
            registered_at=model.registered_at,
            updated_at=model.updated_at,
        )

    def register(self, host: Host, *, actor_id: str | None = None) -> Host:
        """
        Register a new host for a tenant in durable storage.

        Enforces:
        - Strict tenant isolation.
        - Rejection of duplicate host_id within the tenant.
        - Rejection of duplicate hostname within the tenant (case-insensitive).
        - Monotonic initial inventory_version = 1.
        - Audit record in host_state_transitions.
        """
        self._ensure_backend_available()
        now = datetime.now(timezone.utc)

        try:
            with self._session_factory() as session:
                # 1. Check duplicate host_id within tenant
                existing_id = session.execute(
                    select(HostModel.host_id).where(
                        HostModel.tenant_id == host.tenant_id,
                        HostModel.host_id == host.host_id,
                    )
                ).scalar_one_or_none()

                if existing_id is not None:
                    raise DuplicateHostError(
                        f"Host '{host.host_id}' is already registered for tenant '{host.tenant_id}'."
                    )

                # 2. Check duplicate hostname within tenant (case-insensitive)
                existing_hostname = session.execute(
                    select(HostModel.hostname).where(
                        HostModel.tenant_id == host.tenant_id,
                        func.lower(HostModel.hostname) == host.hostname.lower(),
                    )
                ).scalar_one_or_none()

                if existing_hostname is not None:
                    raise DuplicateHostError(
                        f"Host with hostname '{host.hostname}' is already registered for tenant '{host.tenant_id}'."
                    )

                # 3. Create persistent model
                model = HostModel(
                    tenant_id=host.tenant_id,
                    host_id=host.host_id,
                    hostname=host.hostname,
                    fqdn=host.fqdn,
                    ip_addresses=list(host.ip_addresses),
                    platform=host.platform.model_dump(mode="json"),
                    environment=host.environment,
                    environment_provenance=host.environment_provenance.model_dump(mode="json"),
                    lifecycle_status=str(host.lifecycle_status.value if hasattr(host.lifecycle_status, "value") else host.lifecycle_status),
                    availability_status=str(host.availability_status.value if hasattr(host.availability_status, "value") else host.availability_status),
                    capabilities=host.capabilities.model_dump(mode="json"),
                    enabled=host.enabled,
                    inventory_version=1,
                    stale_threshold_seconds=host.stale_threshold_seconds,
                    registered_at=now,
                    updated_at=now,
                )
                session.add(model)

                # 4. Record audit state transition
                transition = HostStateTransitionModel(
                    tenant_id=host.tenant_id,
                    host_id=host.host_id,
                    transition_type="REGISTRATION",
                    from_state=None,
                    to_state=str(host.lifecycle_status.value if hasattr(host.lifecycle_status, "value") else host.lifecycle_status),
                    actor_id=actor_id,
                    details={"hostname": host.hostname, "environment": host.environment},
                    created_at=now,
                )
                session.add(transition)

                session.commit()
                session.refresh(model)
                return self._to_domain(model)

        except (DuplicateHostError, InvalidHostConfigurationError):
            raise
        except IntegrityError as exc:
            logger.warning("Integrity error registering host %s: %s", host.host_id, exc)
            raise DuplicateHostError(
                f"Integrity conflict registering host '{host.host_id}' in tenant '{host.tenant_id}': {exc}"
            ) from exc
        except OperationalError as exc:
            logger.error("Database operational error during host registration: %s", exc)
            raise HostUnavailableError(
                f"Host inventory storage backend is unavailable: {exc}"
            ) from exc
        except Exception as exc:
            logger.error("Unexpected error registering host %s: %s", host.host_id, exc)
            raise

    def save(self, host: Host, *, actor_id: str | None = None) -> Host:
        """Alias for register to support callers expecting a save interface."""
        return self.register(host, actor_id=actor_id)

    def get(
        self,
        host_id: str,
        *,
        tenant_id: str,
    ) -> Host | None:
        """
        Retrieve a host by ID strictly scoped to the tenant.
        Returns None if host does not exist for the given tenant.
        """
        self._ensure_backend_available()
        try:
            with self._session_factory() as session:
                stmt = select(HostModel).where(
                    HostModel.tenant_id == tenant_id,
                    HostModel.host_id == host_id,
                )
                model = session.execute(stmt).scalar_one_or_none()
                if model is None:
                    return None
                return self._to_domain(model)
        except OperationalError as exc:
            raise HostUnavailableError(
                f"Host inventory storage backend is unavailable: {exc}"
            ) from exc

    def get_by_hostname(
        self,
        hostname: str,
        *,
        tenant_id: str,
    ) -> Host | None:
        """
        Retrieve a host by hostname strictly scoped to the tenant (case-insensitive).
        """
        self._ensure_backend_available()
        try:
            with self._session_factory() as session:
                stmt = select(HostModel).where(
                    HostModel.tenant_id == tenant_id,
                    func.lower(HostModel.hostname) == hostname.lower(),
                )
                model = session.execute(stmt).scalar_one_or_none()
                if model is None:
                    return None
                return self._to_domain(model)
        except OperationalError as exc:
            raise HostUnavailableError(
                f"Host inventory storage backend is unavailable: {exc}"
            ) from exc

    def list_for_tenant(
        self,
        tenant_id: str,
        *,
        environment: str | None = None,
        enabled_only: bool = False,
        lifecycle_status: str | None = None,
    ) -> list[Host]:
        """
        List all hosts belonging strictly to the tenant with optional filtering.
        """
        self._ensure_backend_available()
        try:
            with self._session_factory() as session:
                stmt = select(HostModel).where(HostModel.tenant_id == tenant_id)
                if environment is not None:
                    stmt = stmt.where(HostModel.environment == environment)
                if enabled_only:
                    stmt = stmt.where(HostModel.enabled.is_(True))
                if lifecycle_status is not None:
                    stmt = stmt.where(HostModel.lifecycle_status == lifecycle_status)
                stmt = stmt.order_by(HostModel.hostname)

                models = session.execute(stmt).scalars().all()
                return [self._to_domain(m) for m in models]
        except OperationalError as exc:
            raise HostUnavailableError(
                f"Host inventory storage backend is unavailable: {exc}"
            ) from exc

    def update(
        self,
        host: Host,
        *,
        expected_version: int | None = None,
        actor_id: str | None = None,
    ) -> Host:
        """
        Update an existing host registration in durable storage.

        Enforces:
        - Strict tenant isolation (host.tenant_id).
        - Existence check (raises HostNotFoundError).
        - Optimistic concurrency control: if expected_version is specified or
          if host.inventory_version differs from storage, raises HostConcurrencyConflictError.
        - Hostname uniqueness check if hostname was modified.
        - Monotonic increment of inventory_version.
        - Audit transition logged in host_state_transitions.
        """
        self._ensure_backend_available()
        now = datetime.now(timezone.utc)

        try:
            with self._session_factory() as session:
                # Lock row for update
                stmt = (
                    select(HostModel)
                    .where(
                        HostModel.tenant_id == host.tenant_id,
                        HostModel.host_id == host.host_id,
                    )
                    .with_for_update()
                )
                model = session.execute(stmt).scalar_one_or_none()

                if model is None:
                    raise HostNotFoundError(
                        f"Host '{host.host_id}' not found for tenant '{host.tenant_id}'."
                    )

                # Optimistic concurrency check
                target_expected = expected_version if expected_version is not None else host.inventory_version
                if model.inventory_version != target_expected:
                    raise HostConcurrencyConflictError(
                        f"Concurrent update conflict on host '{host.host_id}': "
                        f"expected version {target_expected}, current storage version is {model.inventory_version}."
                    )

                # Duplicate hostname check if hostname changed
                if host.hostname.lower() != model.hostname.lower():
                    dup = session.execute(
                        select(HostModel.host_id).where(
                            HostModel.tenant_id == host.tenant_id,
                            func.lower(HostModel.hostname) == host.hostname.lower(),
                            HostModel.host_id != host.host_id,
                        )
                    ).scalar_one_or_none()
                    if dup is not None:
                        raise DuplicateHostError(
                            f"Host with hostname '{host.hostname}' is already registered for tenant '{host.tenant_id}'."
                        )

                old_version = model.inventory_version
                new_version = old_version + 1

                # Update fields
                model.hostname = host.hostname
                model.fqdn = host.fqdn
                model.ip_addresses = list(host.ip_addresses)
                model.platform = host.platform.model_dump(mode="json")
                model.environment = host.environment
                model.environment_provenance = host.environment_provenance.model_dump(mode="json")
                model.lifecycle_status = str(host.lifecycle_status.value if hasattr(host.lifecycle_status, "value") else host.lifecycle_status)
                model.availability_status = str(host.availability_status.value if hasattr(host.availability_status, "value") else host.availability_status)
                model.capabilities = host.capabilities.model_dump(mode="json")
                model.enabled = host.enabled
                model.stale_threshold_seconds = host.stale_threshold_seconds
                model.inventory_version = new_version
                model.updated_at = now

                # Audit transition
                transition = HostStateTransitionModel(
                    tenant_id=host.tenant_id,
                    host_id=host.host_id,
                    transition_type="UPDATE",
                    from_state=f"v{old_version}",
                    to_state=f"v{new_version}",
                    actor_id=actor_id,
                    details={"version_transition": [old_version, new_version]},
                    created_at=now,
                )
                session.add(transition)

                session.commit()
                session.refresh(model)
                return self._to_domain(model)

        except (HostNotFoundError, HostConcurrencyConflictError, DuplicateHostError, InvalidHostConfigurationError):
            raise
        except IntegrityError as exc:
            logger.warning("Integrity error updating host %s: %s", host.host_id, exc)
            raise DuplicateHostError(
                f"Integrity conflict updating host '{host.host_id}' in tenant '{host.tenant_id}': {exc}"
            ) from exc
        except OperationalError as exc:
            raise HostUnavailableError(
                f"Host inventory storage backend is unavailable: {exc}"
            ) from exc

    def set_enabled(
        self,
        host_id: str,
        enabled: bool,
        *,
        tenant_id: str,
        actor_id: str | None = None,
    ) -> Host:
        """
        Enable or disable a host in inventory with version bump and audit record.
        """
        self._ensure_backend_available()
        now = datetime.now(timezone.utc)

        try:
            with self._session_factory() as session:
                stmt = (
                    select(HostModel)
                    .where(
                        HostModel.tenant_id == tenant_id,
                        HostModel.host_id == host_id,
                    )
                    .with_for_update()
                )
                model = session.execute(stmt).scalar_one_or_none()
                if model is None:
                    raise HostNotFoundError(
                        f"Host '{host_id}' not found for tenant '{tenant_id}'."
                    )

                old_enabled = model.enabled
                model.enabled = enabled
                model.inventory_version += 1
                model.updated_at = now

                transition = HostStateTransitionModel(
                    tenant_id=tenant_id,
                    host_id=host_id,
                    transition_type="ENABLE" if enabled else "DISABLE",
                    from_state=str(old_enabled),
                    to_state=str(enabled),
                    actor_id=actor_id,
                    details={"action": "set_enabled", "enabled": enabled},
                    created_at=now,
                )
                session.add(transition)

                session.commit()
                session.refresh(model)
                return self._to_domain(model)

        except HostNotFoundError:
            raise
        except OperationalError as exc:
            raise HostUnavailableError(
                f"Host inventory storage backend is unavailable: {exc}"
            ) from exc

    def set_lifecycle_status(
        self,
        host_id: str,
        lifecycle_status: HostLifecycleStatus | str,
        *,
        tenant_id: str,
        actor_id: str | None = None,
    ) -> Host:
        """Change lifecycle state of a host (ACTIVE, DRAINING, DECOMMISSIONED, etc.)."""
        self._ensure_backend_available()
        now = datetime.now(timezone.utc)
        target_status = str(lifecycle_status.value if hasattr(lifecycle_status, "value") else lifecycle_status)

        try:
            with self._session_factory() as session:
                stmt = (
                    select(HostModel)
                    .where(
                        HostModel.tenant_id == tenant_id,
                        HostModel.host_id == host_id,
                    )
                    .with_for_update()
                )
                model = session.execute(stmt).scalar_one_or_none()
                if model is None:
                    raise HostNotFoundError(
                        f"Host '{host_id}' not found for tenant '{tenant_id}'."
                    )

                old_status = model.lifecycle_status
                model.lifecycle_status = target_status
                model.inventory_version += 1
                model.updated_at = now

                transition = HostStateTransitionModel(
                    tenant_id=tenant_id,
                    host_id=host_id,
                    transition_type="LIFECYCLE_CHANGE",
                    from_state=old_status,
                    to_state=target_status,
                    actor_id=actor_id,
                    details={"lifecycle_status": target_status},
                    created_at=now,
                )
                session.add(transition)

                session.commit()
                session.refresh(model)
                return self._to_domain(model)

        except HostNotFoundError:
            raise
        except OperationalError as exc:
            raise HostUnavailableError(
                f"Host inventory storage backend is unavailable: {exc}"
            ) from exc

    def set_availability_status(
        self,
        host_id: str,
        availability_status: HostAvailabilityStatus | str,
        *,
        tenant_id: str,
        actor_id: str | None = None,
    ) -> Host:
        """Change availability status of a host (ONLINE, OFFLINE, UNREACHABLE, DEGRADED)."""
        self._ensure_backend_available()
        now = datetime.now(timezone.utc)
        target_status = str(availability_status.value if hasattr(availability_status, "value") else availability_status)

        try:
            with self._session_factory() as session:
                stmt = (
                    select(HostModel)
                    .where(
                        HostModel.tenant_id == tenant_id,
                        HostModel.host_id == host_id,
                    )
                    .with_for_update()
                )
                model = session.execute(stmt).scalar_one_or_none()
                if model is None:
                    raise HostNotFoundError(
                        f"Host '{host_id}' not found for tenant '{tenant_id}'."
                    )

                old_status = model.availability_status
                model.availability_status = target_status
                model.inventory_version += 1
                model.updated_at = now

                transition = HostStateTransitionModel(
                    tenant_id=tenant_id,
                    host_id=host_id,
                    transition_type="AVAILABILITY_CHANGE",
                    from_state=old_status,
                    to_state=target_status,
                    actor_id=actor_id,
                    details={"availability_status": target_status},
                    created_at=now,
                )
                session.add(transition)

                session.commit()
                session.refresh(model)
                return self._to_domain(model)

        except HostNotFoundError:
            raise
        except OperationalError as exc:
            raise HostUnavailableError(
                f"Host inventory storage backend is unavailable: {exc}"
            ) from exc

    def decommission(
        self,
        host_id: str,
        *,
        tenant_id: str,
        actor_id: str | None = None,
    ) -> Host:
        """
        Decommission a host: sets lifecycle_status=DECOMMISSIONED and enabled=False.
        Preserves the host record and transition history in durable storage.
        """
        self._ensure_backend_available()
        now = datetime.now(timezone.utc)

        try:
            with self._session_factory() as session:
                stmt = (
                    select(HostModel)
                    .where(
                        HostModel.tenant_id == tenant_id,
                        HostModel.host_id == host_id,
                    )
                    .with_for_update()
                )
                model = session.execute(stmt).scalar_one_or_none()
                if model is None:
                    raise HostNotFoundError(
                        f"Host '{host_id}' not found for tenant '{tenant_id}'."
                    )

                old_status = model.lifecycle_status
                model.lifecycle_status = HostLifecycleStatus.DECOMMISSIONED.value
                model.enabled = False
                model.inventory_version += 1
                model.updated_at = now

                transition = HostStateTransitionModel(
                    tenant_id=tenant_id,
                    host_id=host_id,
                    transition_type="DECOMMISSION",
                    from_state=old_status,
                    to_state=HostLifecycleStatus.DECOMMISSIONED.value,
                    actor_id=actor_id,
                    details={"enabled": False, "lifecycle_status": HostLifecycleStatus.DECOMMISSIONED.value},
                    created_at=now,
                )
                session.add(transition)

                session.commit()
                session.refresh(model)
                return self._to_domain(model)

        except HostNotFoundError:
            raise
        except OperationalError as exc:
            raise HostUnavailableError(
                f"Host inventory storage backend is unavailable: {exc}"
            ) from exc

    def delete(
        self,
        host_id: str,
        *,
        tenant_id: str,
    ) -> bool:
        """
        Delete a host registration strictly scoped to the tenant.
        Returns True if row was deleted, False if not found.
        """
        self._ensure_backend_available()
        try:
            with self._session_factory() as session:
                stmt = delete(HostModel).where(
                    HostModel.tenant_id == tenant_id,
                    HostModel.host_id == host_id,
                )
                result = session.execute(stmt)
                session.commit()
                return result.rowcount > 0
        except OperationalError as exc:
            raise HostUnavailableError(
                f"Host inventory storage backend is unavailable: {exc}"
            ) from exc

    def get_state_transitions(
        self,
        host_id: str,
        *,
        tenant_id: str,
    ) -> list[dict[str, Any]]:
        """Retrieve audit log of state transitions for a host in tenant."""
        self._ensure_backend_available()
        try:
            with self._session_factory() as session:
                stmt = (
                    select(HostStateTransitionModel)
                    .where(
                        HostStateTransitionModel.tenant_id == tenant_id,
                        HostStateTransitionModel.host_id == host_id,
                    )
                    .order_by(HostStateTransitionModel.created_at.asc())
                )
                rows = session.execute(stmt).scalars().all()
                return [
                    {
                        "transition_id": r.transition_id,
                        "tenant_id": r.tenant_id,
                        "host_id": r.host_id,
                        "transition_type": r.transition_type,
                        "from_state": r.from_state,
                        "to_state": r.to_state,
                        "actor_id": r.actor_id,
                        "details": r.details or {},
                        "created_at": r.created_at.isoformat() if hasattr(r.created_at, "isoformat") else str(r.created_at),
                    }
                    for r in rows
                ]
        except OperationalError as exc:
            raise HostUnavailableError(
                f"Host inventory storage backend is unavailable: {exc}"
            ) from exc
