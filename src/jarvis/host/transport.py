"""
Secure Host Transport Contracts and Simulated Adapter for DevOps Jarvis M10.1D.

Defines typed, provider-neutral transport requests and execution results for
future host-service operations (Linux systemd, Windows services).
Implements a deterministic simulated adapter with zero remote or host I/O.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
from typing import Any, Protocol
from uuid import uuid4
from pydantic import BaseModel, Field

from jarvis.domain.actions import ActionType, ServiceTargetState
from jarvis.domain.host_observation import ObservedServiceState


class HostTransportStatus(StrEnum):
    """Lifecycle status of a host transport operation."""

    ACCEPTED = "ACCEPTED"
    ATTEMPTED = "ATTEMPTED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    TIMEOUT = "TIMEOUT"
    UNKNOWN = "UNKNOWN"


class HostTransportRequest(BaseModel):
    """Typed request payload dispatched to a host transport adapter."""

    request_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique correlation ID for this transport invocation.",
    )
    task_id: str = Field(..., min_length=1, description="Task initiating execution.")
    action_id: str = Field(..., min_length=1, description="Action identity.")
    action_type: ActionType = Field(..., description="Service action type.")
    tenant_id: str = Field(..., min_length=1, max_length=64, description="Tenant scope.")
    host_id: str = Field(..., min_length=1, max_length=128, description="Target host ID.")
    hostname: str = Field(..., min_length=1, max_length=255, description="Target host name.")
    service_name: str = Field(..., min_length=1, max_length=128, description="System service name.")
    expected_target_state: ServiceTargetState | None = Field(
        default=None,
        description="Desired steady-state service condition (None for read-only STATUS).",
    )
    timeout_seconds: int = Field(
        default=30,
        ge=1,
        le=300,
        description="Maximum execution timeout in wall-clock seconds.",
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp of transport request generation.",
    )
    provenance: dict[str, Any] = Field(
        default_factory=dict,
        description="Causal provenance references (environment, pre-dispatch verification ref).",
    )


class HostTransportResult(BaseModel):
    """Typed execution outcome and observed state reported by transport."""

    request_id: str = Field(..., description="Correlation ID matching the request.")
    status: HostTransportStatus = Field(..., description="Transport execution outcome.")
    observed_state: ObservedServiceState = Field(
        ...,
        description="Verified service steady-state observed on the host.",
    )
    state_verified: bool = Field(
        ...,
        description="True if observed_state strictly satisfies expected_target_state.",
    )
    exit_code: int | None = Field(
        default=None,
        description="Process or supervisor exit code, if applicable.",
    )
    message: str = Field(default="", description="Summary message describing execution outcome.")
    error_details: str | None = Field(
        default=None,
        description="Error details if transport or supervisor operation failed.",
    )
    started_at: datetime = Field(..., description="UTC timestamp when transport operation began.")
    completed_at: datetime = Field(..., description="UTC timestamp when transport operation finished.")
    duration_ms: float = Field(..., ge=0.0, description="Elapsed execution duration in milliseconds.")
    is_simulated: bool = Field(
        default=True,
        description="Flags that this result originated from a simulation or test double.",
    )

    @property
    def is_success(self) -> bool:
        """Return True if the operation completed and the observed state matches the target."""
        return self.status == HostTransportStatus.COMPLETED and self.state_verified

    @property
    def is_inconsistent(self) -> bool:
        """Return True if completed but observed state diverges from requested target state."""
        return self.status == HostTransportStatus.COMPLETED and not self.state_verified


class HostTransportAdapter(Protocol):
    """Protocol for provider-neutral host service transport adapters."""

    def execute(self, request: HostTransportRequest) -> HostTransportResult:
        """Execute or inspect a host service action."""
        ...


class SimulatedHostTransportAdapter:
    """
    Deterministic simulated transport adapter for testing and governed pipelines.

    Guarantees:
    - 100% in-process: Zero network, SSH, socket, D-Bus, or subprocess calls.
    - Explicitly flags all results with is_simulated=True.
    - Configurable for failure, timeout, unknown outcome, and state divergence simulation.
    """

    is_simulated: bool = True

    def __init__(self) -> None:
        self._injected_failures: set[str] = set()       # action_id or service_name
        self._injected_timeouts: set[str] = set()       # action_id or service_name
        self._injected_unknowns: set[str] = set()       # action_id or service_name
        self._injected_divergences: dict[str, ObservedServiceState] = {}  # target -> observed
        self._service_states: dict[tuple[str, str], ObservedServiceState] = {}  # (host_id, service_name) -> state
        self.invocation_log: list[HostTransportRequest] = []

    def inject_failure(self, identifier: str) -> None:
        """Force the adapter to report FAILED status for matching action_id or service_name."""
        self._injected_failures.add(identifier)

    def inject_timeout(self, identifier: str) -> None:
        """Force the adapter to report TIMEOUT status for matching action_id or service_name."""
        self._injected_timeouts.add(identifier)

    def inject_unknown(self, identifier: str) -> None:
        """Force the adapter to report UNKNOWN status (ambiguous connection loss)."""
        self._injected_unknowns.add(identifier)

    def inject_state_divergence(self, identifier: str, observed: ObservedServiceState) -> None:
        """Force the adapter to report COMPLETED but with divergent observed state."""
        self._injected_divergences[identifier] = observed

    def execute(self, request: HostTransportRequest) -> HostTransportResult:
        self.invocation_log.append(request)
        started_at = datetime.now(timezone.utc)

        # Check timeout injection
        if (
            request.action_id in self._injected_timeouts
            or request.service_name in self._injected_timeouts
        ):
            completed_at = datetime.now(timezone.utc)
            return HostTransportResult(
                request_id=request.request_id,
                status=HostTransportStatus.TIMEOUT,
                observed_state=ObservedServiceState.UNKNOWN,
                state_verified=False,
                exit_code=-1,
                message=f"Operation timed out after {request.timeout_seconds}s (simulated).",
                error_details="Transport deadline exceeded before supervisor confirmed state.",
                started_at=started_at,
                completed_at=completed_at,
                duration_ms=(completed_at - started_at).total_seconds() * 1000.0,
                is_simulated=True,
            )

        # Check unknown outcome injection
        if (
            request.action_id in self._injected_unknowns
            or request.service_name in self._injected_unknowns
        ):
            completed_at = datetime.now(timezone.utc)
            return HostTransportResult(
                request_id=request.request_id,
                status=HostTransportStatus.UNKNOWN,
                observed_state=ObservedServiceState.UNKNOWN,
                state_verified=False,
                exit_code=None,
                message="Operation outcome unknown (simulated connection loss).",
                error_details="Transport disconnected before acknowledgment was received.",
                started_at=started_at,
                completed_at=completed_at,
                duration_ms=(completed_at - started_at).total_seconds() * 1000.0,
                is_simulated=True,
            )

        # Check failure injection
        if (
            request.action_id in self._injected_failures
            or request.service_name in self._injected_failures
        ):
            completed_at = datetime.now(timezone.utc)
            return HostTransportResult(
                request_id=request.request_id,
                status=HostTransportStatus.FAILED,
                observed_state=ObservedServiceState.FAILED,
                state_verified=False,
                exit_code=1,
                message=f"Supervisor operation failed for service '{request.service_name}'.",
                error_details="Unit entered failed state (simulated error injection).",
                started_at=started_at,
                completed_at=completed_at,
                duration_ms=(completed_at - started_at).total_seconds() * 1000.0,
                is_simulated=True,
            )

        # Check state divergence injection
        divergent_state = (
            self._injected_divergences.get(request.action_id)
            or self._injected_divergences.get(request.service_name)
        )
        if divergent_state is not None:
            completed_at = datetime.now(timezone.utc)
            return HostTransportResult(
                request_id=request.request_id,
                status=HostTransportStatus.COMPLETED,
                observed_state=divergent_state,
                state_verified=False,
                exit_code=0,
                message=f"Operation completed but observed state '{divergent_state}' does not match target.",
                error_details=f"Expected '{request.expected_target_state}', observed '{divergent_state}'.",
                started_at=started_at,
                completed_at=completed_at,
                duration_ms=(completed_at - started_at).total_seconds() * 1000.0,
                is_simulated=True,
            )

        # Normal successful simulation
        key = (request.host_id, request.service_name)
        if request.action_type == ActionType.HOST_SERVICE_STATUS:
            observed = self._service_states.get(key, ObservedServiceState.ACTIVE)
            state_verified = True
            msg = f"Service '{request.service_name}' status inspected: {observed.value}."
        elif request.action_type == ActionType.HOST_SERVICE_ROLLBACK:
            if request.expected_target_state == ServiceTargetState.INACTIVE:
                observed = ObservedServiceState.INACTIVE
            else:
                observed = ObservedServiceState.ACTIVE
            self._service_states[key] = observed
            state_verified = True
            msg = f"Service '{request.service_name}' rollback compensation restored to {observed.value} state."
        elif request.expected_target_state == ServiceTargetState.ACTIVE:
            observed = ObservedServiceState.ACTIVE
            self._service_states[key] = observed
            state_verified = True
            msg = f"Service '{request.service_name}' successfully transitioned to active state."
        elif request.expected_target_state == ServiceTargetState.INACTIVE:
            observed = ObservedServiceState.INACTIVE
            self._service_states[key] = observed
            state_verified = True
            msg = f"Service '{request.service_name}' successfully stopped (inactive state)."
        else:
            observed = ObservedServiceState.ACTIVE
            self._service_states[key] = observed
            state_verified = True
            msg = f"Service '{request.service_name}' operation completed."

        completed_at = datetime.now(timezone.utc)
        return HostTransportResult(
            request_id=request.request_id,
            status=HostTransportStatus.COMPLETED,
            observed_state=observed,
            state_verified=state_verified,
            exit_code=0,
            message=msg,
            started_at=started_at,
            completed_at=completed_at,
            duration_ms=(completed_at - started_at).total_seconds() * 1000.0,
            is_simulated=True,
        )
