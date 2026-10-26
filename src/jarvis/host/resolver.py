"""
Deterministic Host Resolver for DevOps Jarvis M10.1C.

Resolves authorized host targets from an authoritative inventory repository.
Enforces strict tenant boundaries, rejects cross-tenant access, detects
stale inventory, validates host lifecycle/availability, and verifies that
caller-expected environments match authoritative inventory records.
"""

from __future__ import annotations

from pydantic import BaseModel, Field

from jarvis.domain.host import (
    Host,
    HostAvailabilityStatus,
    HostDisabledError,
    HostEnvironmentProvenance,
    HostLifecycleStatus,
    HostNotFoundError,
    HostUnauthorizedError,
    HostUnavailableError,
    StaleInventoryError,
)
from jarvis.host.repository import HostRepository


class HostResolutionRequest(BaseModel):
    """Input parameters for authoritative tenant-scoped host resolution."""

    tenant_id: str = Field(..., min_length=1, description="Authenticated tenant identifier.")
    host_id: str = Field(..., min_length=1, description="Host identifier to resolve.")
    expected_environment: str | None = Field(
        default=None,
        description="Optional environment asserted by the caller, verified against authoritative inventory.",
    )
    max_inventory_age_seconds: int | None = Field(
        default=None,
        description="Optional maximum acceptable age for the inventory record in seconds.",
    )
    require_online: bool = Field(
        default=True,
        description="Whether the host must have availability_status == ONLINE.",
    )
    require_active: bool = Field(
        default=True,
        description="Whether the host must have lifecycle_status == ACTIVE.",
    )


class HostResolutionResult(BaseModel):
    """Authoritative result of host resolution."""

    host: Host
    authoritative_environment: str
    provenance: HostEnvironmentProvenance
    decision_reason: str
    matched_rule: str


class HostResolver:
    """
    Authoritative, tenant-scoped host target resolver.

    Guarantees:
    - Never trusts caller-supplied environment or tenant claims as proof of authorization.
    - Rejects cross-tenant host lookups (strict tenant scoping).
    - Distinguishes repository unavailability from unknown hosts.
    - Rejects disabled, non-active, offline, or stale hosts.
    - Detects and rejects environment mismatches.
    """

    def __init__(self, repository: HostRepository) -> None:
        self._repository = repository

    def resolve(self, request: HostResolutionRequest) -> HostResolutionResult:
        """
        Resolve a host target deterministically within the tenant boundary.

        Raises:
            HostUnavailableError: If the inventory repository backend is down or unreachable.
            HostNotFoundError: If the host does not exist for the given tenant.
            HostDisabledError: If the host is marked disabled in inventory.
            HostUnavailableError: If the host is not active or not online.
            StaleInventoryError: If the host record is stale.
            HostUnauthorizedError: If the caller-supplied environment contradicts authoritative inventory.
        """
        # 1. Authoritative lookup strictly scoped to tenant
        host = self._repository.get(
            request.host_id,
            tenant_id=request.tenant_id,
        )

        if host is None:
            raise HostNotFoundError(
                f"Host '{request.host_id}' not found for tenant '{request.tenant_id}'."
            )

        # 2. Check administrative enable state
        if not host.enabled:
            raise HostDisabledError(
                f"Host '{host.host_id}' ({host.hostname}) is disabled for tenant '{request.tenant_id}'."
            )

        # 3. Check lifecycle status
        if request.require_active and host.lifecycle_status != HostLifecycleStatus.ACTIVE:
            raise HostUnavailableError(
                f"Host '{host.host_id}' lifecycle status is '{host.lifecycle_status}' "
                f"(expected '{HostLifecycleStatus.ACTIVE}')."
            )

        # 4. Check operational availability
        if request.require_online and host.availability_status != HostAvailabilityStatus.ONLINE:
            raise HostUnavailableError(
                f"Host '{host.host_id}' availability status is '{host.availability_status}' "
                f"(expected '{HostAvailabilityStatus.ONLINE}')."
            )

        # 5. Check freshness / staleness
        if host.is_stale(request.max_inventory_age_seconds):
            raise StaleInventoryError(
                f"Host '{host.host_id}' inventory record is stale "
                f"(updated at {host.updated_at.isoformat()})."
            )

        # 6. Verify environment assertion against authoritative provenance
        if request.expected_environment is not None:
            caller_env = request.expected_environment.strip().lower()
            auth_env = host.environment.strip().lower()
            if caller_env != auth_env:
                raise HostUnauthorizedError(
                    f"Caller asserted environment '{request.expected_environment}', "
                    f"which does not match authoritative host environment '{host.environment}'."
                )

        return HostResolutionResult(
            host=host,
            authoritative_environment=host.environment,
            provenance=host.environment_provenance,
            decision_reason=(
                f"Resolved host '{host.host_id}' ({host.hostname}) in environment "
                f"'{host.environment}' with provenance source '{host.environment_provenance.source}'."
            ),
            matched_rule="tenant_scoped_authoritative_inventory",
        )
