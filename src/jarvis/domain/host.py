"""
Host domain models for DevOps Jarvis M10.1C.

Establishes provider-neutral, typed host identity, platform metadata,
environment provenance, lifecycle status, and capability contracts
across Linux and Windows hosts in on-premises, cloud, and hybrid environments.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
import re
from typing import Any
from pydantic import BaseModel, Field, field_validator

from jarvis.domain.actions import ActionType


_HOST_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9\-]{0,127}$")
_HOSTNAME_RE = re.compile(r"^[a-zA-Z0-9]([a-zA-Z0-9\-\.]{0,253}[a-zA-Z0-9])?$")


class HostEnvironment(StrEnum):
    """Allowed operational environments for a managed host."""

    PRODUCTION = "production"
    STAGING = "staging"
    DEVELOPMENT = "development"
    TEST = "test"


class HostEnvironmentProvenanceSource(StrEnum):
    """Authoritative sources for host environment classification."""

    CMDB = "cmdb"
    CLOUD_PROVIDER = "cloud_provider"
    INVENTORY_AGENT = "inventory_agent"
    MANUAL_REGISTRATION = "manual_registration"
    AUTHORITATIVE_REGISTRY = "authoritative_registry"


class HostEnvironmentProvenance(BaseModel):
    """Provenance and verification metadata for host environment classification."""

    source: HostEnvironmentProvenanceSource | str = Field(
        default=HostEnvironmentProvenanceSource.AUTHORITATIVE_REGISTRY,
        description="Authoritative source providing the environment classification.",
    )
    confidence: str = Field(
        default="HIGH",
        description="Confidence tier of the classification (HIGH, MEDIUM, LOW).",
    )
    verified_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when environment classification was verified.",
    )
    verified_by: str | None = Field(
        default=None,
        description="Identity of the principal or automated system that verified provenance.",
    )


class HostLifecycleStatus(StrEnum):
    """Lifecycle state of a registered host."""

    PROVISIONING = "PROVISIONING"
    ACTIVE = "ACTIVE"
    DRAINING = "DRAINING"
    DECOMMISSIONED = "DECOMMISSIONED"
    MAINTENANCE = "MAINTENANCE"


class HostAvailabilityStatus(StrEnum):
    """Reachability and health availability of a host."""

    ONLINE = "ONLINE"
    OFFLINE = "OFFLINE"
    UNREACHABLE = "UNREACHABLE"
    DEGRADED = "DEGRADED"
    UNKNOWN = "UNKNOWN"


class OSFamily(StrEnum):
    """Operating system family."""

    LINUX = "linux"
    WINDOWS = "windows"
    OTHER = "other"


class SupervisorType(StrEnum):
    """System service supervisor technology."""

    SYSTEMD = "systemd"
    WINDOWS_SERVICE = "windows_service"
    INIT = "init"
    CUSTOM = "custom"


class HostPlatform(BaseModel):
    """Operating system and compute platform metadata."""

    os_family: OSFamily | str = Field(
        default=OSFamily.LINUX,
        description="Operating system family (linux, windows, other).",
    )
    os_distribution: str = Field(
        default="ubuntu",
        description="Distribution or OS edition (e.g., ubuntu, rhel, debian, windows_server).",
    )
    os_version: str = Field(
        default="22.04",
        description="OS version or build string.",
    )
    architecture: str = Field(
        default="x86_64",
        description="Hardware architecture (e.g., x86_64, aarch64).",
    )
    provider: str = Field(
        default="on-premises",
        description="Hosting provider or infrastructure environment (on-premises, aws, azure, gcp, hybrid).",
    )


class HostCapabilities(BaseModel):
    """Host service operational capabilities."""

    supervisor_type: SupervisorType | str = Field(
        default=SupervisorType.SYSTEMD,
        description="Service supervisor implementation on the host.",
    )
    supported_actions: list[ActionType | str] = Field(
        default_factory=lambda: [
            ActionType.HOST_SERVICE_START,
            ActionType.HOST_SERVICE_STOP,
            ActionType.HOST_SERVICE_RESTART,
            ActionType.HOST_SERVICE_STATUS,
            ActionType.HOST_SERVICE_ROLLBACK,
        ],
        description="List of action types supported by this host supervisor.",
    )
    supports_rollback: bool = Field(
        default=True,
        description="Whether this host supervisor supports automated rollback compensation.",
    )
    supports_status: bool = Field(
        default=True,
        description="Whether this host supervisor supports non-mutating status queries.",
    )


# ---------------------------------------------------------------------------
# Domain Exceptions
# ---------------------------------------------------------------------------

class HostError(Exception):
    """Base error for host domain operations."""


class HostNotFoundError(HostError, KeyError):
    """Raised when a host is not found within the authenticated tenant scope."""


class HostUnauthorizedError(HostError, PermissionError):
    """Raised when tenant or caller authorization invariants are violated."""


class HostDisabledError(HostError, ValueError):
    """Raised when an operation targets a disabled host."""


class HostUnavailableError(HostError, RuntimeError):
    """Raised when an inventory source or target host is offline/unreachable."""


class AmbiguousHostError(HostError, ValueError):
    """Raised when host resolution matches multiple conflicting inventory records."""


class StaleInventoryError(HostError, ValueError):
    """Raised when host inventory data has exceeded freshness thresholds."""


class InvalidHostConfigurationError(HostError, ValueError):
    """Raised when host configuration violates security or operational invariants."""


class DuplicateHostError(InvalidHostConfigurationError):
    """Raised when attempting to register a host with an existing ID or hostname within the tenant."""


class HostConcurrencyConflictError(HostError, ValueError):
    """Raised when an inventory update fails due to a concurrent modification or version conflict."""


# ---------------------------------------------------------------------------
# Core Host Aggregate
# ---------------------------------------------------------------------------

class Host(BaseModel):
    """
    Provider-neutral domain model for a governed host/server.

    Enforces:
    - Stable host identity.
    - Tenant isolation (host belongs strictly to exactly one tenant).
    - Platform metadata (Linux / Windows).
    - Authoritative environment classification and provenance.
    - Lifecycle and operational availability.
    - Inventory freshness and version tracking.
    - Host service supervisor capabilities.
    """

    host_id: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="Stable unique host identifier (alphanumeric + hyphens).",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="Tenant that owns and authorizes operations on this host.",
    )
    hostname: str = Field(
        ...,
        min_length=1,
        max_length=255,
        description="Human-readable hostname within the tenant infrastructure.",
    )
    fqdn: str | None = Field(
        default=None,
        max_length=255,
        description="Fully qualified domain name, if applicable.",
    )
    ip_addresses: list[str] = Field(
        default_factory=list,
        description="Registered management or service IP addresses.",
    )
    platform: HostPlatform = Field(
        default_factory=HostPlatform,
        description="Operating system and compute platform details.",
    )
    environment: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="Authoritative operational environment (e.g., production, staging, development).",
    )
    environment_provenance: HostEnvironmentProvenance = Field(
        default_factory=HostEnvironmentProvenance,
        description="Provenance of the authoritative environment classification.",
    )
    lifecycle_status: HostLifecycleStatus = Field(
        default=HostLifecycleStatus.ACTIVE,
        description="Lifecycle phase of the host (ACTIVE, DRAINING, DECOMMISSIONED, etc.).",
    )
    availability_status: HostAvailabilityStatus = Field(
        default=HostAvailabilityStatus.ONLINE,
        description="Current operational reachability status (ONLINE, OFFLINE, UNREACHABLE).",
    )
    capabilities: HostCapabilities = Field(
        default_factory=HostCapabilities,
        description="Service operations and supervisor capabilities supported by the host.",
    )
    enabled: bool = Field(
        default=True,
        description="Whether the host is enabled to receive governed operational actions.",
    )
    inventory_version: int = Field(
        default=1,
        ge=1,
        description="Monotonically increasing inventory record version.",
    )
    stale_threshold_seconds: int = Field(
        default=86400,
        ge=60,
        description="Maximum seconds before inventory record is considered stale (default 24h).",
    )
    registered_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp when host was initially registered in inventory.",
    )
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp of the latest inventory refresh or state update.",
    )

    @field_validator("host_id")
    @classmethod
    def _validate_host_id(cls, v: str) -> str:
        if not v or not _HOST_ID_RE.fullmatch(v):
            raise ValueError(
                "host_id must start with an alphanumeric character and contain "
                "only alphanumeric characters and hyphens (max 128 chars)."
            )
        return v

    @field_validator("hostname")
    @classmethod
    def _validate_hostname(cls, v: str) -> str:
        if not v or not _HOSTNAME_RE.fullmatch(v):
            raise ValueError(
                "hostname must be a valid RFC 1123 hostname or label (max 255 chars)."
            )
        return v

    def is_stale(self, max_age_seconds: int | None = None) -> bool:
        """Return True if the inventory record exceeds the freshness threshold."""
        effective_max = max_age_seconds if max_age_seconds is not None else self.stale_threshold_seconds
        age = (datetime.now(timezone.utc) - self.updated_at).total_seconds()
        return age > effective_max

    def is_action_supported(self, action_type: ActionType | str) -> bool:
        """Return True if this host's supervisor supports the requested action type."""
        norm_action = str(action_type)
        return any(str(a) == norm_action for a in self.capabilities.supported_actions)

    def is_available_for_governed_operations(self) -> bool:
        """Return True if host is enabled, actively provisioned, and online."""
        return (
            self.enabled
            and self.lifecycle_status == HostLifecycleStatus.ACTIVE
            and self.availability_status == HostAvailabilityStatus.ONLINE
        )


# M10.2 Host Observation Domain Re-exports
from jarvis.domain.host_observation import (
    HostHealthIndicators,
    HostObservation,
    HostObservationProvenance,
    HostReachability,
    ObservationErrorCategory,
    ObservationStatus,
    ServiceObservation,
)
