"""
Host discovery and inventory reconciliation domain contracts for DevOps Jarvis M10.4.

Defines typed, provider-neutral models for:
- Discovery source and provider types.
- Discovery runs, outcomes, diagnostics, and options.
- Discovered host metadata and source provenance.
- Inventory reconciliation classifications (NO_CHANGE, REGISTER_CANDIDATE,
  METADATA_UPDATE_CANDIDATE, IDENTITY_CONFLICT, UNOBSERVED_IN_SOURCE).
- Advisory reconciliation plans with field-level diffs and optimistic concurrency.
- Safe, bounded application of approved reconciliation changes.

CRITICAL INVARIANTS:
1. READ-ONLY DISCOVERY: Discovery is strictly non-mutating and observation-only.
2. MISSING != DECOMMISSIONED: Absence in a discovery response is NEVER proof of deletion.
3. FAIL-CLOSED RECONCILIATION: Ambiguous or conflicting records are never auto-merged.
4. PROTECTED FIELDS INVIOLABLE: Tenant ID, environment, lifecycle status, and actuation gates
   cannot be silently overwritten by discovery metadata.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
import re
from typing import Any
from uuid import uuid4
from pydantic import BaseModel, ConfigDict, Field, field_validator

from jarvis.domain.host import (
    HostAvailabilityStatus,
    HostCapabilities,
    HostEnvironmentProvenance,
    HostLifecycleStatus,
    HostPlatform,
)

_HOST_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9\-]{0,127}$")
_HOSTNAME_RE = re.compile(r"^[a-zA-Z0-9]([a-zA-Z0-9\-\.]{0,253}[a-zA-Z0-9])?$")


class DiscoverySourceType(StrEnum):
    """Supported host discovery provider and source categories."""

    SIMULATED = "simulated"
    MOCK = "mock"
    STATIC_CMDB = "static_cmdb"
    AWS_EC2 = "aws_ec2"
    GCP_COMPUTE = "gcp_compute"
    AZURE_VM = "azure_vm"
    ON_PREMISES = "on_premises"


class DiscoveryRunStatus(StrEnum):
    """Lifecycle status of a host discovery run."""

    PENDING = "PENDING"
    IN_PROGRESS = "IN_PROGRESS"
    COMPLETED = "COMPLETED"
    PARTIAL_FAILURE = "PARTIAL_FAILURE"
    FAILED = "FAILED"
    TIMED_OUT = "TIMED_OUT"


class ReconciliationActionType(StrEnum):
    """Deterministic classification of proposed reconciliation actions."""

    #: Discovered host metadata perfectly matches authoritative inventory record.
    NO_CHANGE = "NO_CHANGE"

    #: Host is not present in authoritative inventory; candidate for governed registration.
    REGISTER_CANDIDATE = "REGISTER_CANDIDATE"

    #: Host exists in authoritative inventory; permitted non-authoritative metadata differences detected.
    METADATA_UPDATE_CANDIDATE = "METADATA_UPDATE_CANDIDATE"

    #: Identity collision or ambiguity detected (e.g., duplicate hostname or mismatched host IDs).
    IDENTITY_CONFLICT = "IDENTITY_CONFLICT"

    #: Host exists in authoritative inventory but was unobserved in this discovery run. Strictly advisory.
    UNOBSERVED_IN_SOURCE = "UNOBSERVED_IN_SOURCE"


class ReconciliationPlanStatus(StrEnum):
    """Governance status of an advisory reconciliation plan."""

    PROPOSED = "PROPOSED"
    APPLIED = "APPLIED"
    PARTIALLY_APPLIED = "PARTIALLY_APPLIED"
    REJECTED = "REJECTED"
    FAILED = "FAILED"


class DiscoveryDiagnostic(BaseModel):
    """Structured diagnostic message capturing provider warnings, partial failures, or errors."""

    severity: str = Field(
        default="ERROR",
        description="Severity level (ERROR, WARNING, INFO).",
    )
    code: str = Field(
        ...,
        description="Standardized error or diagnostic code.",
    )
    message: str = Field(
        ...,
        description="Human-readable explanation of the diagnostic condition.",
    )
    target: str | None = Field(
        default=None,
        description="Target host ID, address, or resource identifier if applicable.",
    )
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp when the diagnostic was emitted.",
    )
    details: dict[str, Any] = Field(
        default_factory=dict,
        description="Additional structured context (strictly non-sensitive).",
    )


class DiscoveredHost(BaseModel):
    """
    Provider-neutral representation of a host observed by a discovery provider.

    Contains normalized platform metadata, network addresses, labels, and source provenance.
    """

    model_config = ConfigDict(extra="ignore")

    host_id: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="Normalized host identifier as reported or synthesized by provider.",
    )
    hostname: str = Field(
        ...,
        min_length=1,
        max_length=255,
        description="Normalized DNS or system hostname.",
    )
    fqdn: str | None = Field(
        default=None,
        max_length=255,
        description="Fully qualified domain name, if discovered.",
    )
    ip_addresses: list[str] = Field(
        default_factory=list,
        description="Network IP addresses discovered on the host.",
    )
    platform: HostPlatform = Field(
        default_factory=HostPlatform,
        description="Discovered operating system and compute platform details.",
    )
    environment: str = Field(
        default="production",
        description="Operational environment observed or mapped from provider tags.",
    )
    environment_provenance: HostEnvironmentProvenance = Field(
        default_factory=HostEnvironmentProvenance,
        description="Provenance of the discovered environment classification.",
    )
    lifecycle_status: HostLifecycleStatus = Field(
        default=HostLifecycleStatus.ACTIVE,
        description="Observed lifecycle phase in the source.",
    )
    availability_status: HostAvailabilityStatus = Field(
        default=HostAvailabilityStatus.ONLINE,
        description="Reachability / instance state in the source (ONLINE, OFFLINE, etc.).",
    )
    capabilities: HostCapabilities = Field(
        default_factory=HostCapabilities,
        description="Service supervisor operational capabilities inferred or discovered.",
    )
    discovered_labels: dict[str, str] = Field(
        default_factory=dict,
        description="Raw or normalized tags/labels discovered on the host.",
    )
    source_provenance: dict[str, Any] = Field(
        default_factory=dict,
        description="Source metadata (provider type, region, account/project, source_id).",
    )
    observed_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp when this host was observed in the provider source.",
    )
    raw_attributes: dict[str, Any] = Field(
        default_factory=dict,
        description="Redacted source-specific metadata for audit and traceability.",
    )

    @field_validator("host_id")
    @classmethod
    def _validate_host_id(cls, v: str) -> str:
        if not v or not _HOST_ID_RE.fullmatch(v):
            raise ValueError(
                "host_id must start with alphanumeric character and contain only "
                "alphanumerics and hyphens (max 128 chars)."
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


class DiscoveryOptions(BaseModel):
    """Parameters and bounding constraints for a host discovery run."""

    provider_type: str | None = Field(
        default=None,
        description="Optional provider type override.",
    )
    environment: str | None = Field(
        default=None,
        description="Optional operational environment filter.",
    )
    limit: int = Field(
        default=100,
        ge=1,
        le=1000,
        description="Maximum number of discovered hosts to retrieve in this run.",
    )
    pagination_token: str | None = Field(
        default=None,
        description="Opaque cursor token for paginated discovery scans.",
    )
    tags_filter: dict[str, str] = Field(
        default_factory=dict,
        description="Optional tag key-value pairs to restrict discovered instances.",
    )
    timeout_seconds: float = Field(
        default=10.0,
        ge=1.0,
        le=300.0,
        description="Network/provider timeout ceiling in seconds.",
    )


HostDiscoveryOptions = DiscoveryOptions


class DiscoveryRun(BaseModel):
    """Complete record of a discrete host discovery execution cycle."""

    model_config = ConfigDict(extra="ignore")

    run_id: str = Field(
        default_factory=lambda: f"disc-{uuid4().hex[:12]}",
        description="Unique identifier for this discovery run.",
    )
    tenant_id: str = Field(
        ...,
        description="Authenticated tenant context governing this discovery run.",
    )
    provider_type: DiscoverySourceType | str = Field(
        ...,
        description="Discovery provider adapter type (simulated, static_cmdb, aws_ec2, etc.).",
    )
    status: DiscoveryRunStatus = Field(
        default=DiscoveryRunStatus.COMPLETED,
        description="Overall execution status of the run.",
    )
    started_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp when discovery execution commenced.",
    )
    completed_at: datetime | None = Field(
        default=None,
        description="UTC timestamp when discovery completed.",
    )
    total_discovered: int = Field(
        default=0,
        description="Total number of hosts successfully observed and normalized.",
    )
    discovered_hosts: list[DiscoveredHost] = Field(
        default_factory=list,
        description="Normalized host entities returned by the discovery source.",
    )
    diagnostics: list[DiscoveryDiagnostic] = Field(
        default_factory=list,
        description="Structured warnings, anomalies, or errors encountered during the scan.",
    )
    is_truncated: bool = Field(
        default=False,
        description="Whether result count was capped by pagination or limit constraints.",
    )
    pagination_token: str | None = Field(
        default=None,
        description="Next cursor token if discovery was truncated.",
    )
    options: dict[str, Any] = Field(
        default_factory=dict,
        description="Discovery options supplied for this scan.",
    )
    error_message: str | None = Field(
        default=None,
        description="Fatal provider error message if run status is FAILED.",
    )


class ReconciliationActionItem(BaseModel):
    """An individual proposed reconciliation item comparing discovery to authoritative inventory."""

    model_config = ConfigDict(extra="ignore")

    item_id: str = Field(
        default_factory=lambda: f"recitem-{uuid4().hex[:10]}",
        description="Unique identifier for this reconciliation action item.",
    )
    action_type: ReconciliationActionType = Field(
        ...,
        description="Classification of proposed reconciliation action.",
    )
    host_id: str = Field(
        ...,
        description="Host ID being reconciled.",
    )
    hostname: str = Field(
        ...,
        description="DNS/system hostname being reconciled.",
    )
    existing_host_id: str | None = Field(
        default=None,
        description="Authoritative host ID if matching an existing record.",
    )
    existing_version: int | None = Field(
        default=None,
        description="Authoritative inventory version for optimistic concurrency verification.",
    )
    reason: str = Field(
        ...,
        description="Human-readable justification explaining why this action is proposed.",
    )
    field_diffs: dict[str, dict[str, Any]] = Field(
        default_factory=dict,
        description="Field-by-field delta between authoritative and discovered metadata.",
    )
    discovered_host: DiscoveredHost | None = Field(
        default=None,
        description="Normalized discovered host entity, if applicable.",
    )
    conflict_details: dict[str, Any] = Field(
        default_factory=dict,
        description="Detailed diagnostics for IDENTITY_CONFLICT items.",
    )
    existing_host: dict[str, Any] | None = Field(
        default=None,
        description="Authoritative host details if matched.",
    )

    @property
    def description(self) -> str:
        return self.reason


class HostReconciliationPlan(BaseModel):
    """
    Advisory reconciliation plan comparing discovery against authoritative inventory.

    Advisory only: does not independently mutate infrastructure or bypass inventory authorization.
    """

    model_config = ConfigDict(extra="ignore")

    plan_id: str = Field(
        default_factory=lambda: f"recplan-{uuid4().hex[:12]}",
        description="Unique identifier for this reconciliation plan.",
    )
    tenant_id: str = Field(
        ...,
        description="Authenticated tenant owning the plan and its authoritative records.",
    )
    run_id: str = Field(
        ...,
        description="Discovery run ID that provided input for this reconciliation.",
    )
    status: ReconciliationPlanStatus = Field(
        default=ReconciliationPlanStatus.PROPOSED,
        description="Current plan status (PROPOSED, APPLIED, PARTIALLY_APPLIED, REJECTED).",
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp when reconciliation plan was generated.",
    )
    applied_at: datetime | None = Field(
        default=None,
        description="UTC timestamp when plan changes were applied to inventory.",
    )
    applied_by: str | None = Field(
        default=None,
        description="Identity of the operator/admin principal who authorized application.",
    )
    proposed_actions: list[ReconciliationActionItem] = Field(
        default_factory=list,
        description="List of proposed reconciliation action items.",
    )
    summary: dict[str, int] = Field(
        default_factory=dict,
        description="Action count breakdown (register_candidate, metadata_update_candidate, etc.).",
    )
    execution_results: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Audit results recorded during plan application.",
    )
