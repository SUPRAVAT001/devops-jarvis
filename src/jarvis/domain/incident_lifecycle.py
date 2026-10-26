"""
DevOps Jarvis — M10.8: End-to-End Incident Lifecycle and Governed SRE Decisioning
Domain Models, States, Decisions, and Transition Contracts.

Defines:
- IncidentLifecycleState enum spanning detection to closure.
- NextActionType enum for deterministic SRE decisioning.
- IncidentDecision capturing selected action, object versions, evidence, blocking conditions, and rationale.
- IncidentLifecycleTransition representing auditable state changes.
- IncidentClosureSummary capturing closure eligibility criteria and postconditions.
- IncidentLifecycleRecord: the authoritative tenant-scoped stateful lifecycle entity.
- Validated lifecycle state machine rules and transition exceptions.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator


class IncidentLifecycleState(StrEnum):
    """Deterministic, typed lifecycle states of an incident workflow."""

    DETECTED = "detected"
    EVIDENCE_COLLECTION_REQUIRED = "evidence_collection_required"
    EVIDENCE_AVAILABLE = "evidence_available"
    DIAGNOSIS_IN_PROGRESS = "diagnosis_in_progress"
    HYPOTHESES_FORMULATED = "hypotheses_formulated"
    INVESTIGATION_REQUIRED = "investigation_required"
    REMEDIATION_PLANNING = "remediation_planning"
    RISK_ASSESSMENT = "risk_assessment"
    SIMULATION = "simulation"
    APPROVAL_REQUIRED = "approval_required"
    APPROVED = "approved"
    REJECTED = "rejected"
    EXECUTING = "executing"
    OUTCOME_VERIFICATION = "outcome_verification"
    VERIFIED_SUCCESS = "verified_success"
    VERIFIED_FAILURE = "verified_failure"
    UNKNOWN_OUTCOME = "unknown_outcome"
    RECOVERY_REQUIRED = "recovery_required"
    CLOSURE_ELIGIBLE = "closure_eligible"
    CLOSED = "closed"


class NextActionType(StrEnum):
    """Deterministic next action selected by the SRE decision component."""

    COLLECT_FRESH_OBSERVATIONS = "collect_fresh_observations"
    INVESTIGATE_SIGNAL = "investigate_signal"
    REFRESH_CORRELATION = "refresh_correlation"
    RE_EVALUATE_HYPOTHESIS = "re_evaluate_hypothesis"
    GENERATE_INVESTIGATION_PLAN = "generate_investigation_plan"
    GENERATE_REMEDIATION_PLAN = "generate_remediation_plan"
    ASSESS_PLAN_RISK = "assess_plan_risk"
    RUN_SIMULATION = "run_simulation"
    AWAIT_APPROVAL = "await_approval"
    EXECUTE_GOVERNED_PLAN = "execute_governed_plan"
    VERIFY_OUTCOME = "verify_outcome"
    HANDLE_RECOVERY = "handle_recovery"
    PREPARE_CLOSURE = "prepare_closure"
    CLOSE_INCIDENT = "close_incident"
    WAIT_EXTERNAL = "wait_external"


class InvalidIncidentLifecycleTransitionError(ValueError):
    """Raised when an invalid or unsafe incident lifecycle transition is attempted."""

    def __init__(
        self,
        from_state: IncidentLifecycleState | str,
        to_state: IncidentLifecycleState | str,
        reason: str = "",
    ) -> None:
        msg = f"Invalid incident lifecycle transition from '{from_state}' to '{to_state}'."
        if reason:
            msg += f" Reason: {reason}"
        super().__init__(msg)
        self.from_state = from_state
        self.to_state = to_state
        self.reason = reason


class IncidentClosureIneligibleError(ValueError):
    """Raised when incident closure is attempted without satisfying closure eligibility."""


# Explicit, validated state transition matrix
VALID_LIFECYCLE_TRANSITIONS: dict[IncidentLifecycleState, set[IncidentLifecycleState]] = {
    IncidentLifecycleState.DETECTED: {
        IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED,
        IncidentLifecycleState.EVIDENCE_AVAILABLE,
        IncidentLifecycleState.DIAGNOSIS_IN_PROGRESS,
    },
    IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED: {
        IncidentLifecycleState.EVIDENCE_AVAILABLE,
        IncidentLifecycleState.INVESTIGATION_REQUIRED,
        IncidentLifecycleState.UNKNOWN_OUTCOME,
    },
    IncidentLifecycleState.EVIDENCE_AVAILABLE: {
        IncidentLifecycleState.DIAGNOSIS_IN_PROGRESS,
        IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED,
    },
    IncidentLifecycleState.DIAGNOSIS_IN_PROGRESS: {
        IncidentLifecycleState.HYPOTHESES_FORMULATED,
        IncidentLifecycleState.INVESTIGATION_REQUIRED,
    },
    IncidentLifecycleState.HYPOTHESES_FORMULATED: {
        IncidentLifecycleState.REMEDIATION_PLANNING,
        IncidentLifecycleState.INVESTIGATION_REQUIRED,
        IncidentLifecycleState.DIAGNOSIS_IN_PROGRESS,
    },
    IncidentLifecycleState.INVESTIGATION_REQUIRED: {
        IncidentLifecycleState.REMEDIATION_PLANNING,
        IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED,
        IncidentLifecycleState.DIAGNOSIS_IN_PROGRESS,
        IncidentLifecycleState.CLOSURE_ELIGIBLE,
    },
    IncidentLifecycleState.REMEDIATION_PLANNING: {
        IncidentLifecycleState.RISK_ASSESSMENT,
        IncidentLifecycleState.INVESTIGATION_REQUIRED,
        IncidentLifecycleState.APPROVAL_REQUIRED,
    },
    IncidentLifecycleState.RISK_ASSESSMENT: {
        IncidentLifecycleState.SIMULATION,
        IncidentLifecycleState.APPROVAL_REQUIRED,
        IncidentLifecycleState.INVESTIGATION_REQUIRED,
    },
    IncidentLifecycleState.SIMULATION: {
        IncidentLifecycleState.APPROVAL_REQUIRED,
        IncidentLifecycleState.APPROVED,
        IncidentLifecycleState.EXECUTING,
        IncidentLifecycleState.INVESTIGATION_REQUIRED,
    },
    IncidentLifecycleState.APPROVAL_REQUIRED: {
        IncidentLifecycleState.APPROVED,
        IncidentLifecycleState.REJECTED,
    },
    IncidentLifecycleState.APPROVED: {
        IncidentLifecycleState.EXECUTING,
        IncidentLifecycleState.APPROVAL_REQUIRED,  # Invalidation upon material tampering
        IncidentLifecycleState.REJECTED,  # Explicit revocation of approval
    },
    IncidentLifecycleState.REJECTED: {
        IncidentLifecycleState.INVESTIGATION_REQUIRED,
        IncidentLifecycleState.CLOSURE_ELIGIBLE,
    },
    IncidentLifecycleState.EXECUTING: {
        IncidentLifecycleState.OUTCOME_VERIFICATION,
        IncidentLifecycleState.VERIFIED_FAILURE,
        IncidentLifecycleState.RECOVERY_REQUIRED,
        IncidentLifecycleState.UNKNOWN_OUTCOME,
    },
    IncidentLifecycleState.OUTCOME_VERIFICATION: {
        IncidentLifecycleState.VERIFIED_SUCCESS,
        IncidentLifecycleState.VERIFIED_FAILURE,
        IncidentLifecycleState.UNKNOWN_OUTCOME,
        IncidentLifecycleState.RECOVERY_REQUIRED,
    },
    IncidentLifecycleState.VERIFIED_SUCCESS: {
        IncidentLifecycleState.CLOSURE_ELIGIBLE,
    },
    IncidentLifecycleState.VERIFIED_FAILURE: {
        IncidentLifecycleState.RECOVERY_REQUIRED,
        IncidentLifecycleState.INVESTIGATION_REQUIRED,
        IncidentLifecycleState.REMEDIATION_PLANNING,
    },
    IncidentLifecycleState.UNKNOWN_OUTCOME: {
        IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED,
        IncidentLifecycleState.EVIDENCE_AVAILABLE,
        IncidentLifecycleState.OUTCOME_VERIFICATION,
        IncidentLifecycleState.INVESTIGATION_REQUIRED,
    },
    IncidentLifecycleState.RECOVERY_REQUIRED: {
        IncidentLifecycleState.INVESTIGATION_REQUIRED,
        IncidentLifecycleState.REMEDIATION_PLANNING,
    },
    IncidentLifecycleState.CLOSURE_ELIGIBLE: {
        IncidentLifecycleState.CLOSED,
        IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED,
        IncidentLifecycleState.DIAGNOSIS_IN_PROGRESS,
    },
    IncidentLifecycleState.CLOSED: {
        IncidentLifecycleState.DETECTED,  # Allow reopening if new fault detected
    },
}


class IncidentDecision(BaseModel):
    """
    Deterministic decision evaluated by the SRE decision component.
    Explains what action is permitted or required, along with all supporting evidence
    and blocking conditions.
    """

    model_config = ConfigDict(extra="ignore")

    decision_id: str = Field(default_factory=lambda: str(uuid4()))
    incident_id: str
    tenant_id: str
    selected_action: NextActionType
    current_state: IncidentLifecycleState
    target_state: IncidentLifecycleState | None = None
    object_versions: dict[str, Any] = Field(default_factory=dict)
    evidence: list[dict[str, Any]] = Field(default_factory=list)
    blocking_conditions: list[str] = Field(default_factory=list)
    required_role: str | None = None
    reason: str
    operational_phase: str | None = None
    decided_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("decided_at")
    @classmethod
    def ensure_utc_decided_at(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


class IncidentLifecycleTransition(BaseModel):
    """
    Structured record of a single state transition in the incident workflow.
    """

    model_config = ConfigDict(extra="ignore")

    transition_id: str = Field(default_factory=lambda: str(uuid4()))
    from_state: IncidentLifecycleState
    to_state: IncidentLifecycleState
    actor: str
    reason: str
    trigger: str = "coordinator_step"
    details: dict[str, Any] = Field(default_factory=dict)
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("timestamp")
    @classmethod
    def ensure_utc_timestamp(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


class IncidentClosureSummary(BaseModel):
    """
    Verifiable summary of incident closure conditions, preserving postcondition proof
    and organizational memory context.
    """

    model_config = ConfigDict(extra="ignore")

    closed_by: str
    closed_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    reason: str
    verified_postconditions: list[str] = Field(default_factory=list)
    remediation_plan_id: str | None = None
    analysis_id: str | None = None
    lessons_learned: list[str] = Field(default_factory=list)
    evidence_summary: dict[str, Any] = Field(default_factory=dict)

    @field_validator("closed_at")
    @classmethod
    def ensure_utc_closed_at(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


class IncidentLifecycleRecord(BaseModel):
    """
    Authoritative stateful domain record for an incident's end-to-end lifecycle.
    Maintains optimistic concurrency version, transition history, and governance references.
    """

    model_config = ConfigDict(extra="ignore")

    incident_id: str = Field(..., min_length=1)
    tenant_id: str = Field(..., min_length=1)
    host_id: str | None = None
    environment: str = "production"
    state: IncidentLifecycleState = IncidentLifecycleState.DETECTED
    version: int = 1
    analysis_id: str | None = None
    plan_id: str | None = None
    approval_id: str | None = None
    task_id: str | None = None
    latest_decision: IncidentDecision | None = None
    transition_history: list[IncidentLifecycleTransition] = Field(default_factory=list)
    blocking_conditions: list[str] = Field(default_factory=list)
    closure_summary: IncidentClosureSummary | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("created_at", "updated_at")
    @classmethod
    def ensure_utc_timestamps(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)

    def can_transition_to(self, target_state: IncidentLifecycleState) -> bool:
        """Check whether the requested transition is permitted from the current state."""
        allowed = VALID_LIFECYCLE_TRANSITIONS.get(self.state, set())
        return target_state in allowed

    def transition_to(
        self,
        target_state: IncidentLifecycleState,
        *,
        actor: str,
        reason: str,
        trigger: str = "coordinator_step",
        details: dict[str, Any] | None = None,
    ) -> IncidentLifecycleTransition:
        """
        Validate and execute a lifecycle state transition.
        Fails safely on invalid transitions.
        """
        if not self.can_transition_to(target_state):
            raise InvalidIncidentLifecycleTransitionError(
                from_state=self.state,
                to_state=target_state,
                reason=f"Transition not allowed under governance rules. Current state: {self.state}.",
            )

        now = datetime.now(timezone.utc)
        transition = IncidentLifecycleTransition(
            from_state=self.state,
            to_state=target_state,
            actor=actor,
            reason=reason,
            trigger=trigger,
            details=details or {},
            timestamp=now,
        )
        self.state = target_state
        self.transition_history.append(transition)
        self.version += 1
        self.updated_at = now
        return transition

    @property
    def states_visited(self) -> set[IncidentLifecycleState]:
        """Set of all states visited throughout the lifecycle."""
        visited = {self.state}
        for t in self.transition_history:
            visited.add(t.from_state)
            visited.add(t.to_state)
        return visited
