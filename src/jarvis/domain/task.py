from enum import StrEnum
from typing import Annotated, Literal
from pydantic import BaseModel, Field,model_validator
from jarvis.domain.actions import (
    AbortCanaryAction,
    ActionSchema,
    ConfigureTrafficRoutingAction,
    DeployCanaryAction,
    DeploymentAction,
    HostRollbackAction,
    HostServiceAction,
    PromoteCanaryAction,
    RollbackAction,
    action_from_dict,
)
from jarvis.domain.policy import PolicyDecision
class TaskState(StrEnum):
    """Lifecycle states for a Jarvis task."""

    RECEIVED = "received"
    PARSING_INTENT = "parsing_intent"
    INTENT_PARSED = "intent_parsed"
    ASSESSING_REQUEST_RISK = "assessing_request_risk"
    REQUEST_RISK_ASSESSED = "request_risk_assessed"
    PLANNING = "planning"
    PLAN_READY = "plan_ready"
    ASSESSING_PLAN_RISK = "assessing_plan_risk"
    PLAN_RISK_ASSESSED = "plan_risk_assessed"
    CHECKING_POLICY = "checking_policy"
    POLICY_PASSED = "policy_passed"
    AWAITING_APPROVAL = "awaiting_approval"
    APPROVED = "approved"
    REJECTED = "rejected"
    APPROVAL_EXPIRED = "approval_expired"
    SIMULATING = "simulating"
    SIMULATION_PASSED = "simulation_passed"
    EXECUTING = "executing"
    VERIFYING = "verifying"
    SUCCESS = "success"

    INTENT_FAILED = "intent_failed"
    PLANNING_FAILED = "planning_failed"
    SIMULATION_FAILED = "simulation_failed"
    EXECUTION_TIMED_OUT = "execution_timed_out"
    ROLLING_BACK = "rolling_back"
    ROLLED_BACK = "rolled_back"
    ROLLBACK_TIMED_OUT = "rollback_timed_out"
    ROLLBACK_FAILED = "rollback_failed"
    PARTIALLY_EXECUTED = "partially_executed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    BLOCKED = "blocked"
    RECOVERY_REQUIRED = "recovery_required"


class InvalidTaskTransition(ValueError):
    """Raised when a task attempts an invalid state transition."""

GovernedAction = (
    DeploymentAction
    | RollbackAction
    | DeployCanaryAction
    | ConfigureTrafficRoutingAction
    | PromoteCanaryAction
    | AbortCanaryAction
    | HostServiceAction
    | HostRollbackAction
)

class ExecutionContext(BaseModel):
    """Durable context required to resume execution."""

    actions: list[GovernedAction]
    rollback_plan: list[GovernedAction] | None = None
    policy_decision: PolicyDecision
    incident_id: str | None = None
    rca_analysis_id: str | None = None
    proposal_id: str | None = None
    intent: dict | None = None
    risk_assessment: dict | None = None
    cluster_id: str | None = None
    cluster_name: str | None = None
    requires_observation: bool = False

    @model_validator(mode="before")
    @classmethod
    def reconstruct_actions(cls, value):
        if not isinstance(value, dict):
            return value

        actions = value.get("actions")
        if actions is not None:
            value["actions"] = [
                action_from_dict(action) if isinstance(action, dict) else action
                for action in actions
            ]

        rollback_plan = value.get("rollback_plan")
        if rollback_plan is not None:
            value["rollback_plan"] = [
                action_from_dict(action)
                if isinstance(action, dict)
                else action
                for action in rollback_plan
            ]

        return value



class Task(BaseModel):
    """Domain representation of a Jarvis workflow task."""

    task_id: str = Field(..., min_length=1)
    tenant_id: str = Field(..., min_length=1)
    user_id: str = Field(..., min_length=1)
    state: TaskState = TaskState.RECEIVED
    current_step: str | None = None
    attempt: int = Field(default=0, ge=0)
    error: str | None = None
    execution_context: ExecutionContext | None = None

    def transition_to(self, new_state: TaskState) -> None:
        """Transition the task to a valid next state."""

        allowed_states = TASK_TRANSITIONS.get(self.state, set())

        if new_state not in allowed_states:
            raise InvalidTaskTransition(
                f"Invalid task transition: "
                f"{self.state.value} -> {new_state.value}"
            )

        self.state = new_state
    def mark_failed_during_recovery(self, reason: str) -> None:
        """Mark an interrupted task as failed during crash recovery."""
        if self.state in TERMINAL_TASK_STATES:
            raise InvalidTaskTransition(
                f"Cannot recover terminal task: {self.state.value}"
            )

        if self.state in WAITING_TASK_STATES:
            raise InvalidTaskTransition(
                f"Cannot recover waiting task: {self.state.value}"
            )

        self.state = TaskState.FAILED
        self.error = reason

        self.state = TaskState.FAILED

TASK_TRANSITIONS: dict[TaskState, set[TaskState]] = {
    TaskState.RECEIVED: {
        TaskState.PARSING_INTENT,
        TaskState.CANCELLED,
    },
    TaskState.PARSING_INTENT: {
        TaskState.INTENT_PARSED,
        TaskState.INTENT_FAILED,
        TaskState.CANCELLED,
    },
    TaskState.INTENT_PARSED: {
        TaskState.ASSESSING_REQUEST_RISK,
        TaskState.CANCELLED,
    },
    TaskState.ASSESSING_REQUEST_RISK: {
        TaskState.REQUEST_RISK_ASSESSED,
        TaskState.REJECTED,
        TaskState.CANCELLED,
    },
    TaskState.REQUEST_RISK_ASSESSED: {
        TaskState.PLANNING,
        TaskState.REJECTED,
        TaskState.CANCELLED,
    },
    TaskState.PLANNING: {
        TaskState.PLAN_READY,
        TaskState.PLANNING_FAILED,
        TaskState.CANCELLED,
    },
    TaskState.PLAN_READY: {
        TaskState.ASSESSING_PLAN_RISK,
        TaskState.CANCELLED,
    },
    TaskState.ASSESSING_PLAN_RISK: {
        TaskState.PLAN_RISK_ASSESSED,
        TaskState.REJECTED,
        TaskState.CANCELLED,
    },
    TaskState.PLAN_RISK_ASSESSED: {
        TaskState.CHECKING_POLICY,
        TaskState.REJECTED,
        TaskState.CANCELLED,
    },
    TaskState.CHECKING_POLICY: {
        TaskState.POLICY_PASSED,
        TaskState.AWAITING_APPROVAL,
        TaskState.REJECTED,
        TaskState.CANCELLED,
    },
    TaskState.POLICY_PASSED: {
        TaskState.AWAITING_APPROVAL,
        TaskState.SIMULATING,
        TaskState.EXECUTING,
        TaskState.CANCELLED,
   },
    TaskState.AWAITING_APPROVAL: {
        TaskState.APPROVED,
        TaskState.REJECTED,
        TaskState.APPROVAL_EXPIRED,
        TaskState.CANCELLED,
    },
    TaskState.APPROVED: {
        TaskState.SIMULATING,
        TaskState.CANCELLED,
    },
    TaskState.SIMULATING: {
        TaskState.SIMULATION_PASSED,
        TaskState.SIMULATION_FAILED,
        TaskState.CANCELLED,
    },
    TaskState.SIMULATION_PASSED: {
        TaskState.EXECUTING,
        TaskState.CANCELLED,
    },
    TaskState.EXECUTING: {
        TaskState.VERIFYING,
        TaskState.ROLLING_BACK,
        TaskState.EXECUTION_TIMED_OUT,
        TaskState.FAILED,
        TaskState.BLOCKED,
        TaskState.RECOVERY_REQUIRED,
    },
    TaskState.EXECUTION_TIMED_OUT: {
        TaskState.ROLLING_BACK,
    },
    TaskState.VERIFYING: {
        TaskState.SUCCESS,
        TaskState.ROLLING_BACK,
        TaskState.FAILED,
    },
    TaskState.ROLLING_BACK: {
        TaskState.ROLLED_BACK,
        TaskState.ROLLBACK_TIMED_OUT,
        TaskState.ROLLBACK_FAILED,
        TaskState.PARTIALLY_EXECUTED,
        TaskState.RECOVERY_REQUIRED,
    },
}

TERMINAL_TASK_STATES: frozenset[TaskState] = frozenset(
    {
        TaskState.SUCCESS,
        TaskState.REJECTED,
        TaskState.APPROVAL_EXPIRED,
        TaskState.INTENT_FAILED,
        TaskState.PLANNING_FAILED,
        TaskState.SIMULATION_FAILED,
        TaskState.ROLLED_BACK,
        TaskState.ROLLBACK_TIMED_OUT,
        TaskState.ROLLBACK_FAILED,
        TaskState.PARTIALLY_EXECUTED,
        TaskState.FAILED,
        TaskState.CANCELLED,
        TaskState.BLOCKED,
        TaskState.RECOVERY_REQUIRED,
    }
)

WAITING_TASK_STATES: frozenset[TaskState] = frozenset(
    {
        TaskState.AWAITING_APPROVAL,
    }
)
