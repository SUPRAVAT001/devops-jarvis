"""
Multi-Action Remediation Plan Domain Models (M10.1F).

Defines authoritative domain contracts for multi-action remediation plans
combining Kubernetes operations with governed simulated host service operations.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import StrEnum
from pydantic import BaseModel, ConfigDict, Field, model_validator
from typing import Any, Self
from uuid import uuid4

import hashlib

from jarvis.domain.execution import ExecutionResult


class OutcomeVerificationStatus(StrEnum):
    """Authoritative outcome verification status."""

    VERIFIED_SUCCESS = "verified_success"
    VERIFIED_FAILURE = "verified_failure"
    UNKNOWN_OUTCOME = "unknown_outcome"
    STALE_EVIDENCE = "stale_evidence"
    UNVERIFIED = "unverified"


class OutcomeVerificationResult(BaseModel):
    """Deterministic result of postcondition outcome verification for an action."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    action_id: str
    status: OutcomeVerificationStatus = OutcomeVerificationStatus.UNVERIFIED
    target_host_id: str = ""
    target_resource: str = ""
    expected_postconditions: list[str] = Field(default_factory=list)
    observed_state: dict[str, Any] = Field(default_factory=dict)
    evidence_references: list[dict[str, Any]] = Field(default_factory=list)
    verified_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    is_simulated: bool = False
    message: str = ""


class RemediationPlanStatus(StrEnum):
    """Authoritative lifecycle states for multi-action remediation plans."""

    PLANNED = "planned"
    PROPOSED = "proposed"
    VALIDATED = "validated"
    AWAITING_APPROVAL = "awaiting_approval"
    APPROVED = "approved"
    REJECTED = "rejected"
    EXECUTING = "executing"
    PARTIALLY_COMPLETED = "partially_completed"
    COMPLETED = "completed"
    AWAITING_VERIFICATION = "awaiting_verification"
    VERIFIED = "verified"
    VERIFICATION_FAILED = "verification_failed"
    FAILED = "failed"
    BLOCKED = "blocked"
    RECOVERY_REQUIRED = "recovery_required"


class PlanActionStatus(StrEnum):
    """Lifecycle status for individual actions within a remediation plan."""

    PLANNED = "planned"
    PROPOSED = "proposed"
    VALIDATED = "validated"
    AWAITING_APPROVAL = "awaiting_approval"
    APPROVED = "approved"
    REJECTED = "rejected"
    EXECUTING = "executing"
    COMPLETED = "completed"
    FAILED = "failed"
    BLOCKED = "blocked"
    SKIPPED = "skipped"
    UNCERTAIN = "uncertain"
    COMPENSATED = "compensated"
    COMPENSATION_FAILED = "compensation_failed"


class RemediationPlanAction(BaseModel):
    """An individual governed action within a multi-action remediation plan."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    action_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this action within the plan.",
    )
    action: Any = Field(
        ...,
        description="Typed governed action (DeploymentAction, HostServiceAction, etc.).",
    )
    dependencies: list[str] = Field(
        default_factory=list,
        description="List of action_ids that must complete successfully before this action executes.",
    )
    compensating_action: Any | None = Field(
        default=None,
        description="Optional compensating/rollback action to execute if subsequent plan steps fail.",
    )
    is_reversible: bool = Field(
        default=False,
        description="Whether this action supports deterministic automated compensation/rollback.",
    )
    requires_approval: bool = Field(
        default=False,
        description="Whether this individual action requires explicit approval.",
    )
    approval_id: str | None = Field(
        default=None,
        description="Linked approval request ID if approval is required.",
    )
    principal: Any | None = Field(
        default=None,
        description="Operator principal executing this action.",
    )
    status: PlanActionStatus = Field(
        default=PlanActionStatus.PLANNED,
        description="Lifecycle status of this action.",
    )
    execution_result: ExecutionResult | None = Field(
        default=None,
        description="Result of forward execution if attempted.",
    )
    compensation_result: ExecutionResult | None = Field(
        default=None,
        description="Result of compensation execution if attempted.",
    )
    error: str | None = Field(
        default=None,
        description="Failure or blocking error message.",
    )
    approval_status: str | None = Field(
        default=None,
        description="Authoritative status of linked approval (PENDING, APPROVED, REJECTED, EXPIRED, INVALIDATED).",
    )
    approved_by: str | None = Field(
        default=None,
        description="Identity of authenticated principal that approved this action.",
    )
    rejected_by: str | None = Field(
        default=None,
        description="Identity of authenticated principal that rejected this action.",
    )
    risk_level: str | None = Field(
        default=None,
        description="Assessed risk level (LOW, MEDIUM, HIGH, CRITICAL).",
    )
    risk_rationale: str | None = Field(
        default=None,
        description="Risk evaluation rationale.",
    )
    policy_decision: str | None = Field(
        default=None,
        description="Policy evaluation decision (PERMITTED, DENIED, REQUIRES_APPROVAL).",
    )
    simulation_findings: str | None = Field(
        default=None,
        description="Simulation or dry-run validation findings.",
    )
    expected_postconditions: list[str] = Field(
        default_factory=list,
        description="Declared expected postconditions to verify following execution.",
    )
    verification_requirements: list[str] = Field(
        default_factory=list,
        description="Specific observation and telemetry requirements for verifying this action.",
    )
    outcome_verification: OutcomeVerificationResult | None = Field(
        default=None,
        description="Verified outcome status and telemetry evidence following execution.",
    )
    approval_signature: str | None = Field(
        default=None,
        description="Deterministic signature of material action parameters when approval was requested/granted.",
    )
    is_simulated: bool = Field(
        default=False,
        description="Whether this action has completed dry-run simulation.",
    )
    is_simulated_only: bool = Field(
        default=False,
        description="Whether this action is dry-run / simulated only.",
    )
    is_investigation_only: bool = Field(
        default=False,
        description="Whether this action is an observation/inspection step rather than a mutation.",
    )

    def calculate_signature(self) -> str:
        """Compute deterministic signature of material action attributes."""
        act_type = getattr(self.action, "action_type", "")
        if hasattr(act_type, "value"):
            act_type = act_type.value
        host_id = getattr(self.action, "host_id", "")
        service_name = getattr(self.action, "service_name", "")
        workload_name = getattr(self.action, "workload_name", "")
        namespace = getattr(self.action, "namespace", "")
        target_state = getattr(self.action, "target_state", "")
        if hasattr(target_state, "value"):
            target_state = target_state.value
        replicas = str(getattr(self.action, "replicas", ""))
        comp_type = ""
        if self.compensating_action:
            c_type = getattr(self.compensating_action, "action_type", "")
            comp_type = c_type.value if hasattr(c_type, "value") else str(c_type)
        payload = (
            f"{self.action_id}|{act_type}|{host_id}|{service_name}|{workload_name}|"
            f"{namespace}|{target_state}|{replicas}|{','.join(sorted(self.dependencies))}|{comp_type}"
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    @model_validator(mode="after")
    def _validate_reversibility(self) -> Self:
        from jarvis.domain.actions import ActionType

        # If no compensating action is defined, action cannot be reversible
        if self.compensating_action is None:
            self.is_reversible = False
            return self

        # Check action type - non-reversible actions cannot receive fabricated compensation
        act_type = getattr(self.action, "action_type", None)
        if act_type in (ActionType.HOST_SERVICE_RESTART, ActionType.HOST_SERVICE_STATUS):
            self.is_reversible = False
            self.compensating_action = None
            return self

        # For valid rollback actions (e.g. HostRollbackAction), verify the compensation contract
        comp_act_type = getattr(self.compensating_action, "action_type", None)
        if comp_act_type == ActionType.HOST_SERVICE_ROLLBACK:
            orig_type = getattr(self.compensating_action, "original_action_type", None)
            if orig_type == ActionType.HOST_SERVICE_RESTART:
                self.is_reversible = False
                self.compensating_action = None
                return self

        # A valid compensating action makes the action reversible
        self.is_reversible = True
        return self



class RemediationPlan(BaseModel):
    """A coordinated multi-action remediation plan."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    plan_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this remediation plan.",
    )
    tenant_id: str = Field(
        ...,
        description="Authoritative tenant isolation boundary.",
    )
    title: str = Field(
        default="",
        description="Descriptive title of the remediation plan.",
    )
    description: str = Field(
        default="",
        description="Detailed description or rationale for the plan.",
    )
    status: RemediationPlanStatus = Field(
        default=RemediationPlanStatus.PLANNED,
        description="Current lifecycle status of the plan.",
    )
    actions: list[RemediationPlanAction] = Field(
        default_factory=list,
        description="Ordered list of actions comprising this plan.",
    )
    task_id: str | None = Field(
        default=None,
        description="Linked orchestration task ID if associated with a task.",
    )
    incident_id: str | None = Field(
        default=None,
        description="Linked incident ID if associated with an incident.",
    )
    proposal_id: str | None = Field(
        default=None,
        description="Linked RCA proposal ID if associated with an RCA proposal.",
    )
    analysis_id: str | None = Field(
        default=None,
        description="Linked host incident analysis ID if derived from host incident correlation.",
    )
    hypothesis_id: str | None = Field(
        default=None,
        description="Linked root-cause hypothesis ID motivating this plan.",
    )
    hypothesis_status: str | None = Field(
        default=None,
        description="Verification status of the motivating hypothesis (unverified, supported, confirmed, etc.).",
    )
    hypothesis_title: str | None = Field(
        default=None,
        description="Summary title of the motivating hypothesis.",
    )
    is_investigation_plan: bool = Field(
        default=False,
        description="Whether this plan is an observation/investigation plan generated for unverified or insufficient evidence.",
    )
    verification_status: str | None = Field(
        default=None,
        description="Aggregate postcondition verification status (VERIFIED_SUCCESS, VERIFIED_FAILURE, UNKNOWN_OUTCOME, STALE_EVIDENCE).",
    )
    verification_summary: str | None = Field(
        default=None,
        description="Human-readable outcome verification summary.",
    )
    verification_results: list[OutcomeVerificationResult] = Field(
        default_factory=list,
        description="Per-action outcome verification results.",
    )
    material_content_signature: str | None = Field(
        default=None,
        description="Deterministic signature of all actions and dependencies in the plan when approved.",
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when plan was generated.",
    )
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp of most recent update.",
    )
    metadata: dict[str, Any] = Field(
        default_factory=dict,
        description="Arbitrary plan-level metadata or audit references.",
    )
    reasons: list[str] = Field(
        default_factory=list,
        description="Plan failure or state progression reasons.",
    )

    def calculate_content_signature(self) -> str:
        """Compute SHA256 signature across all actions and their dependencies."""
        action_signatures = [f"{a.action_id}:{a.calculate_signature()}" for a in self.actions]
        payload = f"{self.tenant_id}|{self.incident_id}|{self.analysis_id}|{';'.join(sorted(action_signatures))}"
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    def invalidate_approvals_if_material_contents_changed(self) -> bool:
        """
        Invalidate existing approvals if any material action content has changed since approval.
        Returns True if any approval was invalidated.
        """
        current_sig = self.calculate_content_signature()
        changed = False

        for action in self.actions:
            current_act_sig = action.calculate_signature()
            if action.approval_signature and action.approval_signature != current_act_sig:
                if action.approval_status in ("APPROVED", "PENDING"):
                    action.approval_status = "INVALIDATED"
                    action.requires_approval = True
                    action.approved_by = None
                    action.error = "Material action contents changed after approval was requested/granted; re-approval required."
                    changed = True

        if self.material_content_signature and self.material_content_signature != current_sig:
            if self.status in (RemediationPlanStatus.APPROVED, RemediationPlanStatus.VALIDATED):
                self.status = RemediationPlanStatus.AWAITING_APPROVAL
                self.reasons.append("Plan structure or material action contents modified after approval; approvals invalidated.")
                changed = True

        return changed


    def validate_tenant_isolation(self) -> None:
        """Ensure all child actions adhere strictly to the plan tenant boundary."""
        for item in self.actions:
            action_tenant = getattr(item.action, "tenant_id", None)
            if action_tenant and action_tenant != self.tenant_id:
                raise ValueError(
                    f"Tenant isolation violation: action '{item.action_id}' specifies tenant "
                    f"'{action_tenant}', which does not match plan tenant '{self.tenant_id}'."
                )

    def validate_dependencies(self) -> None:
        """Validate dependency existence and detect circular dependency cycles."""
        action_map = {item.action_id: item for item in self.actions}

        for item in self.actions:
            for dep in item.dependencies:
                if dep not in action_map:
                    raise ValueError(
                        f"Action '{item.action_id}' depends on non-existent action '{dep}'."
                    )
                if dep == item.action_id:
                    raise ValueError(
                        f"Action '{item.action_id}' cannot depend on itself."
                    )

        # Cycle detection using DFS
        visited: dict[str, int] = {item.action_id: 0 for item in self.actions}  # 0=unvisited, 1=visiting, 2=visited

        def dfs(node_id: str) -> None:
            visited[node_id] = 1
            for dep_id in action_map[node_id].dependencies:
                if visited[dep_id] == 1:
                    raise ValueError(
                        f"Circular dependency detected involving actions '{node_id}' and '{dep_id}'."
                    )
                if visited[dep_id] == 0:
                    dfs(dep_id)
            visited[node_id] = 2

        for item in self.actions:
            if visited[item.action_id] == 0:
                dfs(item.action_id)

    def resolve_execution_order(self) -> list[list[RemediationPlanAction]]:
        """
        Partition actions into dependency levels (waves) for execution.
        Actions within the same wave are independent of each other.
        """
        self.validate_dependencies()
        action_map = {item.action_id: item for item in self.actions}
        remaining_deps: dict[str, set[str]] = {
            item.action_id: set(item.dependencies) for item in self.actions
        }
        completed: set[str] = set()
        waves: list[list[RemediationPlanAction]] = []

        while remaining_deps:
            current_wave_ids = [
                act_id for act_id, deps in remaining_deps.items() if deps.issubset(completed)
            ]
            if not current_wave_ids:
                raise ValueError("Dependency resolution deadlock / unresolved cycle detected.")

            current_wave = [action_map[act_id] for act_id in current_wave_ids]
            waves.append(current_wave)
            for act_id in current_wave_ids:
                completed.add(act_id)
                del remaining_deps[act_id]

        return waves


@dataclass
class RemediationPlanResult:
    """Outcome summary of a multi-action remediation plan execution."""

    plan: RemediationPlan
    status: RemediationPlanStatus
    completed_actions: list[str] = field(default_factory=list)
    failed_actions: list[str] = field(default_factory=list)
    blocked_actions: list[str] = field(default_factory=list)
    compensated_actions: list[str] = field(default_factory=list)
    execution_results: dict[str, ExecutionResult] = field(default_factory=dict)
    signed_audit_envelopes: dict[str, Any] = field(default_factory=dict)
    message: str = ""
