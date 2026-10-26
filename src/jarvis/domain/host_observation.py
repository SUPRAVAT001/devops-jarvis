"""
Host observation and read-only telemetry domain models for DevOps Jarvis M10.2.

Establishes provider-neutral, typed contracts for observing host availability,
system health indicators, and service steady-states across managed hosts.
Strictly read-only: does not authorize, trigger, or perform any host mutations.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator


class ObservedServiceState(StrEnum):
    """Observed operational state of a host system service."""

    ACTIVE = "active"
    INACTIVE = "inactive"
    FAILED = "failed"
    DEGRADED = "degraded"
    UNKNOWN = "unknown"


class ObservationStatus(StrEnum):
    """Overall health and observation status of a probed host."""

    HEALTHY = "HEALTHY"
    UNHEALTHY = "UNHEALTHY"
    DEGRADED = "DEGRADED"
    UNREACHABLE = "UNREACHABLE"
    STALE = "STALE"
    UNKNOWN = "UNKNOWN"
    FAILED = "FAILED"
    PARTIAL = "PARTIAL"


class HostReachability(StrEnum):
    """Network/transport reachability of a managed host."""

    REACHABLE = "REACHABLE"
    UNREACHABLE = "UNREACHABLE"
    DEGRADED = "DEGRADED"
    UNKNOWN = "UNKNOWN"


class ObservationErrorCategory(StrEnum):
    """Categorized root causes for telemetry collection failures or anomalies."""

    HOST_UNREACHABLE = "HOST_UNREACHABLE"
    PROVIDER_UNAVAILABLE = "PROVIDER_UNAVAILABLE"
    TIMEOUT = "TIMEOUT"
    STALE_OBSERVATION = "STALE_OBSERVATION"
    PARTIAL_OBSERVATION = "PARTIAL_OBSERVATION"
    UNKNOWN_SERVICE_STATE = "UNKNOWN_SERVICE_STATE"
    MALFORMED_RESPONSE = "MALFORMED_RESPONSE"
    PERMISSION_DENIED = "PERMISSION_DENIED"
    HOST_NOT_FOUND = "HOST_NOT_FOUND"
    TENANT_MISMATCH = "TENANT_MISMATCH"
    COLLECTION_FAILED = "COLLECTION_FAILED"


class HostHealthIndicators(BaseModel):
    """System health metrics observed during host probing."""

    cpu_utilization_percent: float | None = Field(
        default=None,
        ge=0.0,
        le=100.0,
        description="Observed CPU utilization percentage across all cores.",
    )
    memory_utilization_percent: float | None = Field(
        default=None,
        ge=0.0,
        le=100.0,
        description="Observed RAM utilization percentage.",
    )
    disk_utilization_percent: float | None = Field(
        default=None,
        ge=0.0,
        le=100.0,
        description="Observed root filesystem disk utilization percentage.",
    )
    load_average: list[float] | None = Field(
        default=None,
        description="System load averages (1-minute, 5-minute, 15-minute).",
    )
    supervisor_responsive: bool = Field(
        default=True,
        description="Whether the host system supervisor (e.g., systemd) responds to read queries.",
    )
    extra_metrics: dict[str, Any] = Field(
        default_factory=dict,
        description="Arbitrary supplementary metrics (e.g., network stats, swap, process count).",
    )


class ServiceObservation(BaseModel):
    """Observed operational state of an individual system service on a host."""

    service_name: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="Name of the probed system service (e.g. 'nginx', 'ssh').",
    )
    state: ObservedServiceState | str = Field(
        default=ObservedServiceState.UNKNOWN,
        description="Observed state of the service (active, inactive, failed, degraded, unknown).",
    )
    sub_state: str | None = Field(
        default=None,
        description="Detailed supervisor sub-state (e.g., 'running', 'exited', 'dead').",
    )
    pid: int | None = Field(
        default=None,
        description="Main process PID if active.",
    )
    message: str = Field(
        default="",
        description="Informational summary or supervisor status string.",
    )
    last_changed_at: datetime | None = Field(
        default=None,
        description="UTC timestamp of the last known state change, if reported by supervisor.",
    )
    error_details: str | None = Field(
        default=None,
        description="Supervisor error log excerpt or error description if failed.",
    )


class HostObservationProvenance(BaseModel):
    """Causal and collector provenance for an observation snapshot."""

    source: str = Field(
        default="host_telemetry_probe",
        description="Collection origin or agent category.",
    )
    provider: str = Field(
        default="simulated_probe",
        description="Observation provider implementation (e.g., 'simulated_probe', 'node_exporter').",
    )
    collector_version: str = Field(
        default="1.0.0",
        description="Version of the telemetry collection engine.",
    )
    collected_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp when data was collected from target.",
    )
    recorded_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp when observation was stored in Jarvis.",
    )
    correlation_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Trace correlation ID for telemetry audit lineage.",
    )
    verified: bool = Field(
        default=False,
        description="Observational telemetry flag. Always False as observation does not carry mutation authority.",
    )


class HostObservation(BaseModel):
    """
    Authoritative snapshot of host reachability, health, and service observations.

    Guarantees:
    - Provider-neutral, read-only representation.
    - Explicit freshness tracking (is_fresh method).
    - Distinguishes healthy, degraded, unreachable, stale, and partial states.
    - Always marked is_simulated=True in simulated environments.
    - Zero mutation authorization.
    """

    observation_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this observation snapshot.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="Tenant boundary that owns the observed host.",
    )
    host_id: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="Identifier of the observed host.",
    )
    hostname: str = Field(
        ...,
        min_length=1,
        max_length=255,
        description="Observed hostname.",
    )
    environment: str = Field(
        default="PRODUCTION",
        min_length=1,
        max_length=64,
        description="Authoritative operational environment of the host.",
    )
    reachability: HostReachability = Field(
        default=HostReachability.UNKNOWN,
        description="Network/management reachability status.",
    )
    overall_status: ObservationStatus = Field(
        default=ObservationStatus.UNKNOWN,
        alias="status",
        description="Synthesized overall host health status.",
    )
    health_indicators: HostHealthIndicators = Field(
        default_factory=HostHealthIndicators,
        description="System resources and supervisor responsiveness.",
    )
    services: dict[str, ServiceObservation] = Field(
        default_factory=dict,
        description="Map of service_name to ServiceObservation.",
    )
    provenance: HostObservationProvenance = Field(
        default_factory=HostObservationProvenance,
        description="Telemetry collection provenance and audit lineage.",
    )
    collected_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        alias="observed_at",
        description="UTC timestamp when observation was collected.",
    )
    collection_duration_ms: float = Field(
        default=0.0,
        ge=0.0,
        description="Probe execution duration in milliseconds.",
    )
    stale_threshold_seconds: int = Field(
        default=300,
        alias="freshness_threshold_seconds",
        ge=0,
        description="Maximum seconds before this observation snapshot is considered stale (default 5m).",
    )
    error_category: ObservationErrorCategory | None = Field(
        default=None,
        description="Categorized error reason if probe failed or was partial.",
    )
    error_message: str | None = Field(
        default=None,
        description="Human-readable error details if probe encountered failure.",
    )
    diagnostic_details: str | dict[str, Any] | None = Field(
        default="",
        description="Supplementary diagnostic context (e.g., probe attempts, socket errors).",
    )
    is_simulated: bool = Field(
        default=True,
        description="Explicit flag indicating simulated observation data.",
    )

    model_config = ConfigDict(populate_by_name=True)

    @property
    def status(self) -> ObservationStatus:
        """Alias property for overall_status."""
        return self.overall_status

    @property
    def observed_at(self) -> datetime:
        """Alias property for collected_at."""
        return self.collected_at

    @property
    def is_fresh(self) -> bool:
        """Return True if observation is within the freshness threshold."""
        return self.check_freshness()

    def check_freshness(self, max_age_seconds: int | None = None) -> bool:
        """Return True if observation is within specified max age or default freshness threshold."""
        effective_max = max_age_seconds if max_age_seconds is not None else self.stale_threshold_seconds
        age = (datetime.now(timezone.utc) - self.collected_at).total_seconds()
        return age <= effective_max

    def computed_status(self) -> ObservationStatus:
        """Return computed status considering staleness."""
        if not self.is_fresh:
            return ObservationStatus.STALE
        return self.overall_status

    @field_validator("services", mode="before")
    @classmethod
    def _normalize_services(cls, v: Any) -> dict[str, Any]:
        """Allow passing a list of ServiceObservation, converting to dict keyed by service_name."""
        if isinstance(v, list):
            res = {}
            for item in v:
                if isinstance(item, ServiceObservation):
                    res[item.service_name] = item
                elif isinstance(item, dict) and "service_name" in item:
                    res[item["service_name"]] = item
            return res
        return v
