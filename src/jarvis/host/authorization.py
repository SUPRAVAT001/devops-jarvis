"""
Host Authorization Contracts for DevOps Jarvis M10.1C.

Evaluates operational authorization for host service actions against:
- Authenticated principal and tenant ownership.
- Host identity and supervisor capabilities.
- Target service protection rules.
- Deterministic risk assessment and policy decisions.
- Approval requirement verification (approval never substitutes for authorization).
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from pydantic import BaseModel, Field

from jarvis.domain.actions import (
    ActionType,
    CANONICAL_PROTECTED_SERVICES,
    HostRollbackAction,
    HostServiceAction,
)
from jarvis.domain.approval import ApprovalRequest, ApprovalStatus
from jarvis.domain.auth import AuthenticatedPrincipal
from jarvis.domain.host import Host
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.risk import RiskAssessment


class HostAuthorizationRequest(BaseModel):
    """Inputs required to evaluate operational authorization for a host action."""

    principal: AuthenticatedPrincipal = Field(
        ...,
        description="Authenticated principal initiating or dispatching the action.",
    )
    host: Host = Field(
        ...,
        description="Authoritative resolved target host.",
    )
    action: HostServiceAction | HostRollbackAction = Field(
        ...,
        description="Requested host service action or rollback.",
    )
    risk_assessment: RiskAssessment = Field(
        ...,
        description="Deterministic risk assessment for the requested action.",
    )
    policy_decision: PolicyDecision | None = Field(
        default=None,
        description="Deterministic policy decision, if evaluated.",
    )
    approval: ApprovalRequest | None = Field(
        default=None,
        description="Approval record, required if risk or policy mandates human sign-off.",
    )


class HostAuthorizationDecision(BaseModel):
    """Deterministic authorization decision for a host action."""

    authorized: bool = Field(
        ...,
        description="Whether the requested host action is authorized.",
    )
    reasons: list[str] = Field(
        default_factory=list,
        description="Detailed list of governance reasons supporting the decision.",
    )
    evaluation_timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp of authorization evaluation.",
    )
    evaluated_checks: dict[str, bool] = Field(
        default_factory=dict,
        description="Map of individual security and policy checks to their pass/fail status.",
    )


class HostAuthorizationEvaluator:
    """
    Deterministic authorization evaluator for governed host operations.

    Core Invariants:
    1. Tenant isolation: Principal, host, and action tenant IDs must match strictly.
    2. Host identity: Action host_id must match the resolved host_id.
    3. Principal permissions: Principal must hold required operator or admin role.
    4. Host capability: Host supervisor must support the requested action type.
    5. Host state: Host must be enabled, active, and online for mutating operations.
    6. Protected services: Protected system services can never be mutated.
    7. Approval governance: When required, approval must be valid, approved, unexpired,
       and strictly bound to the action, task, and tenant.
    8. Approval does NOT substitute for authorization: Even an approved request is denied
       if tenant, host, capability, or role checks fail.
    """

    def evaluate(self, request: HostAuthorizationRequest) -> HostAuthorizationDecision:
        principal = request.principal
        host = request.host
        action = request.action
        risk = request.risk_assessment
        policy = request.policy_decision
        approval = request.approval

        reasons: list[str] = []
        checks: dict[str, bool] = {}

        # 1. Tenant ownership verification
        tenant_match = (
            principal.tenant_id == host.tenant_id == action.tenant_id
        )
        checks["tenant_isolation"] = tenant_match
        if not tenant_match:
            reasons.append(
                f"Tenant ownership mismatch: principal tenant '{principal.tenant_id}', "
                f"host tenant '{host.tenant_id}', action tenant '{action.tenant_id}'."
            )

        # 2. Host identity verification
        host_match = action.host_id == host.host_id
        checks["host_identity"] = host_match
        if not host_match:
            reasons.append(
                f"Action host_id '{action.host_id}' does not match resolved host '{host.host_id}'."
            )

        # 3. Principal role authorization
        has_operator_role = principal.has_role("operator") or principal.has_role("admin")
        checks["principal_role"] = has_operator_role
        if not has_operator_role:
            reasons.append(
                f"Principal '{principal.user_id}' lacks required 'operator' or 'admin' role (roles: {principal.roles})."
            )

        # 4. Host capability verification
        action_supported = host.is_action_supported(action.action_type)
        checks["host_capability"] = action_supported
        if not action_supported:
            reasons.append(
                f"Host '{host.host_id}' supervisor ({host.capabilities.supervisor_type}) "
                f"does not support action type '{action.action_type}'."
            )

        # 5. Host availability verification for mutations
        is_mutating = action.action_type != ActionType.HOST_SERVICE_STATUS
        if is_mutating:
            host_available = host.is_available_for_governed_operations()
            checks["host_availability"] = host_available
            if not host_available:
                reasons.append(
                    f"Host '{host.host_id}' is not in active/online state for operations "
                    f"(enabled={host.enabled}, lifecycle={host.lifecycle_status}, availability={host.availability_status})."
                )
        else:
            checks["host_availability"] = True

        # 6. Protected service mutation block
        if action.service_name in CANONICAL_PROTECTED_SERVICES and is_mutating:
            checks["protected_service"] = False
            reasons.append(
                f"Target service '{action.service_name}' is a canonical protected system service; "
                "mutation is strictly prohibited."
            )
        else:
            checks["protected_service"] = True

        # 7. Risk block evaluation
        if risk.block:
            checks["risk_unblocked"] = False
            reasons.append("Action is explicitly blocked by risk assessment.")
        else:
            checks["risk_unblocked"] = True

        # 8. Policy decision evaluation
        if policy is not None and policy.decision == PolicyDecisionType.DENY:
            checks["policy_allowed"] = False
            reasons.append(f"Policy decision explicitly denies execution ({policy.policy}).")
        else:
            checks["policy_allowed"] = True

        # 9. Approval governance
        needs_approval = (
            risk.requires_approval
            or (policy is not None and policy.decision == PolicyDecisionType.REQUIRE_APPROVAL)
        )
        if needs_approval:
            approval_valid = False
            if approval is None:
                reasons.append("Human approval is required for this action, but no approval record was provided.")
            elif approval.status != ApprovalStatus.APPROVED:
                reasons.append(
                    f"Required approval is not in APPROVED status (current: '{approval.status}')."
                )
            elif approval.task_id != action.task_id:
                reasons.append(
                    f"Approval task_id '{approval.task_id}' does not match action task_id '{action.task_id}'."
                )
            elif approval.action_id != action.action_id:
                reasons.append(
                    f"Approval action_id '{approval.action_id}' does not match action_id '{action.action_id}'."
                )
            elif approval.tenant_id != action.tenant_id:
                reasons.append(
                    f"Approval tenant_id '{approval.tenant_id}' does not match action tenant_id '{action.tenant_id}'."
                )
            elif datetime.now(timezone.utc) >= approval.expires_at:
                reasons.append(
                    f"Approval '{approval.approval_id}' has expired at {approval.expires_at.isoformat()}."
                )
            else:
                approval_valid = True
            checks["approval_satisfied"] = approval_valid
        else:
            checks["approval_satisfied"] = True

        authorized = all(checks.values())
        if authorized:
            reasons.append("All host operational authorization and governance invariants satisfied.")

        return HostAuthorizationDecision(
            authorized=authorized,
            reasons=reasons,
            evaluation_timestamp=datetime.now(timezone.utc),
            evaluated_checks=checks,
        )
