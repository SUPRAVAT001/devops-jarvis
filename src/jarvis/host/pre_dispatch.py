"""
Pre-Dispatch Governance and Authorization Contract for DevOps Jarvis M10.1C.

Enforces that any future live execution path must satisfy:
1. Authoritative host resolution.
2. Strict tenant ownership verification.
3. Current operational authorization.
4. Applicable policy evaluation.
5. Risk assessment and approval compliance.
6. Default-deny actuation gate verification (allow_live_host_actuation).
7. Complete audit lineage reconstruction.

NO actual live execution or dispatch is implemented here (deferred beyond M10.1C).
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from pydantic import BaseModel, Field

from jarvis.approval.service import ApprovalService
from jarvis.domain.actions import HostRollbackAction, HostServiceAction
from jarvis.domain.approval import ApprovalRequest
from jarvis.domain.auth import AuthenticatedPrincipal
from jarvis.domain.host import (
    Host,
    HostError,
    HostUnauthorizedError,
)
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.risk import RiskAssessment
from jarvis.host.authorization import (
    HostAuthorizationDecision,
    HostAuthorizationEvaluator,
    HostAuthorizationRequest,
)
from jarvis.host.resolver import (
    HostResolutionRequest,
    HostResolutionResult,
    HostResolver,
)
from jarvis.policy.engine import PolicyEngine
from jarvis.risk.engine import RiskEngine


class PreDispatchContractRequest(BaseModel):
    """Execution context and parameters to verify immediately prior to dispatch."""

    task_id: str = Field(..., min_length=1, description="Task initiating execution.")
    action: HostServiceAction | HostRollbackAction = Field(..., description="Action to be executed.")
    principal: AuthenticatedPrincipal = Field(..., description="Authenticated invoking principal.")
    expected_environment: str | None = Field(
        default=None,
        description="Optional environment asserted by the caller.",
    )
    approval_id: str | None = Field(
        default=None,
        description="Approval identifier, required if risk or policy mandates approval.",
    )
    allow_live_host_actuation: bool = Field(
        default=False,
        description="Explicit actuation safety gate. Default must remain False.",
    )
    allow_simulation: bool = Field(
        default=False,
        description="Explicitly allow in-memory simulation when live actuation is disabled.",
    )


class PreDispatchVerificationResult(BaseModel):
    """Outcome of pre-dispatch governance and authorization verification."""

    verified: bool = Field(
        ...,
        description="Whether all governance, identity, authorization, and policy checks passed.",
    )
    dispatch_permitted: bool = Field(
        ...,
        description="Whether live dispatch would be permitted (verified AND allow_live_host_actuation=True).",
    )
    resolved_host: Host | None = Field(
        default=None,
        description="Authoritatively resolved target host.",
    )
    risk_assessment: RiskAssessment | None = Field(
        default=None,
        description="Evaluated risk assessment.",
    )
    policy_decision: PolicyDecision | None = Field(
        default=None,
        description="Evaluated policy decision.",
    )
    authorization_decision: HostAuthorizationDecision | None = Field(
        default=None,
        description="Comprehensive host authorization decision.",
    )
    approval: ApprovalRequest | None = Field(
        default=None,
        description="Validated approval record, if applicable.",
    )
    actuation_gate_open: bool = Field(
        default=False,
        description="Whether the live actuation gate is explicitly enabled.",
    )
    simulation_result: Any | None = Field(
        default=None,
        description="Dry-run simulation outcome if evaluated.",
    )
    audit_lineage_payload: dict[str, Any] = Field(
        default_factory=dict,
        description="Causal audit lineage record capturing all decision evidence.",
    )
    reasons: list[str] = Field(
        default_factory=list,
        description="Detailed list of governance reasons.",
    )


class PreDispatchValidator:
    """
    Evaluates the mandatory pre-dispatch governance contract.

    Guarantees:
    - Never permits dispatch if host resolution fails.
    - Never permits dispatch if tenant ownership is inconsistent.
    - Never permits dispatch with stale or mismatched approvals.
    - Never permits dispatch when allow_live_host_actuation is False.
    - Produces structured causal audit lineage payload.
    """

    def __init__(
        self,
        host_resolver: HostResolver,
        risk_engine: RiskEngine,
        policy_engine: PolicyEngine,
        approval_service: ApprovalService,
        authorization_evaluator: HostAuthorizationEvaluator | None = None,
        simulation_service: Any | None = None,
    ) -> None:
        self._host_resolver = host_resolver
        self._risk_engine = risk_engine
        self._policy_engine = policy_engine
        self._approval_service = approval_service
        self._auth_evaluator = authorization_evaluator or HostAuthorizationEvaluator()
        self._simulation_service = simulation_service

    def verify(self, request: PreDispatchContractRequest) -> PreDispatchVerificationResult:
        reasons: list[str] = []
        resolved_host: Host | None = None
        risk: RiskAssessment | None = None
        sim_res: Any | None = None
        policy: PolicyDecision | None = None
        approval: ApprovalRequest | None = None
        authz: HostAuthorizationDecision | None = None

        # 1. Authoritative Host Resolution
        try:
            resolution = self._host_resolver.resolve(
                HostResolutionRequest(
                    tenant_id=request.principal.tenant_id,
                    host_id=request.action.host_id,
                    expected_environment=request.expected_environment,
                )
            )
            resolved_host = resolution.host
            reasons.append(resolution.decision_reason)
        except Exception as exc:
            reasons.append(f"Pre-dispatch host resolution failed: {type(exc).__name__}: {str(exc)}")
            return self._build_result(
                verified=False,
                dispatch_permitted=False,
                resolved_host=None,
                risk=None,
                policy=None,
                authz=None,
                approval=None,
                gate_open=request.allow_live_host_actuation,
                request=request,
                reasons=reasons,
                simulation_result=None,
            )

        # 2. Strict Tenant Ownership
        if not (request.principal.tenant_id == request.action.tenant_id == resolved_host.tenant_id):
            reasons.append(
                f"Tenant ownership mismatch: principal '{request.principal.tenant_id}', "
                f"action '{request.action.tenant_id}', host '{resolved_host.tenant_id}'."
            )
            return self._build_result(
                verified=False,
                dispatch_permitted=False,
                resolved_host=resolved_host,
                risk=None,
                policy=None,
                authz=None,
                approval=None,
                gate_open=request.allow_live_host_actuation,
                request=request,
                reasons=reasons,
                simulation_result=None,
            )

        # 3. Deterministic Risk Assessment
        risk = self._risk_engine.assess_host_action(
            request.action,
            resolved_host=resolved_host,
        )
        reasons.extend(risk.reasons)

        # 3.5. Structural Dry-Run Simulation (where configured)
        if self._simulation_service is not None:
            sim_res = self._simulation_service.simulate(request.action)
            if not sim_res.passed:
                fail_msg = f"Structural simulation failed: {sim_res.message}"
                reasons.append(fail_msg)
                return self._build_result(
                    verified=False,
                    dispatch_permitted=False,
                    resolved_host=resolved_host,
                    risk=risk,
                    policy=None,
                    authz=None,
                    approval=None,
                    gate_open=request.allow_live_host_actuation,
                    request=request,
                    reasons=reasons,
                    simulation_result=sim_res,
                )

        # 4. Deterministic Policy Evaluation
        policy = self._policy_engine.evaluate(risk)
        reasons.extend(policy.reasons)

        # 5. Approval Compliance Verification
        needs_approval = (
            risk.requires_approval
            or policy.decision == PolicyDecisionType.REQUIRE_APPROVAL
        )
        if needs_approval:
            if not request.approval_id:
                reasons.append("Approval is required by policy/risk, but no approval_id was provided.")
            else:
                try:
                    approval = self._approval_service.get(
                        request.approval_id,
                        tenant_id=request.principal.tenant_id,
                    )
                except KeyError:
                    reasons.append(f"Approval request '{request.approval_id}' not found for tenant '{request.principal.tenant_id}'.")

        # 6. Comprehensive Authorization Evaluation
        authz = self._auth_evaluator.evaluate(
            HostAuthorizationRequest(
                principal=request.principal,
                host=resolved_host,
                action=request.action,
                risk_assessment=risk,
                policy_decision=policy,
                approval=approval,
            )
        )
        reasons.extend(authz.reasons)

        # 7. Actuation Gate Check
        verified = authz.authorized
        gate_open = request.allow_live_host_actuation
        if not gate_open:
            reasons.append("Actuation safety gate 'allow_live_host_actuation' is False (default-deny); dispatch disabled.")

        dispatch_permitted = verified and gate_open

        return self._build_result(
            verified=verified,
            dispatch_permitted=dispatch_permitted,
            resolved_host=resolved_host,
            risk=risk,
            policy=policy,
            authz=authz,
            approval=approval,
            gate_open=gate_open,
            request=request,
            reasons=reasons,
            simulation_result=sim_res,
        )

    def _build_result(
        self,
        *,
        verified: bool,
        dispatch_permitted: bool,
        resolved_host: Host | None,
        risk: RiskAssessment | None,
        policy: PolicyDecision | None,
        authz: HostAuthorizationDecision | None,
        approval: ApprovalRequest | None,
        gate_open: bool,
        request: PreDispatchContractRequest,
        reasons: list[str],
        simulation_result: Any | None = None,
    ) -> PreDispatchVerificationResult:
        audit_payload = {
            "schema_version": "jarvis-host-audit-v1",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "task_id": request.task_id,
            "action_id": request.action.action_id,
            "action_type": str(request.action.action_type),
            "service_name": request.action.service_name,
            "tenant_id": request.principal.tenant_id,
            "principal": {
                "user_id": request.principal.user_id,
                "roles": request.principal.roles,
            },
            "resolved_host": {
                "host_id": resolved_host.host_id,
                "hostname": resolved_host.hostname,
                "environment": resolved_host.environment,
                "provenance": resolved_host.environment_provenance.model_dump(mode="json"),
                "inventory_version": resolved_host.inventory_version,
            } if resolved_host else None,
            "risk_assessment": {
                "level": str(risk.level),
                "requires_approval": risk.requires_approval,
                "block": risk.block,
                "rollback_feasible": risk.rollback_feasible,
            } if risk else None,
            "simulation": {
                "passed": simulation_result.passed,
                "message": simulation_result.message,
            } if simulation_result else None,
            "policy_decision": {
                "decision": str(policy.decision),
                "policy": policy.policy,
            } if policy else None,
            "approval": {
                "approval_id": approval.approval_id,
                "status": str(approval.status),
                "approver_id": getattr(approval, "approver_id", None),
            } if approval else None,
            "authorization_decision": {
                "authorized": authz.authorized,
                "evaluated_checks": authz.evaluated_checks,
            } if authz else None,
            "actuation_gate": {
                "allow_live_host_actuation": request.allow_live_host_actuation,
                "gate_open": gate_open,
            },
            "pre_dispatch_status": "VERIFIED" if verified else "REJECTED",
            "dispatch_permitted": dispatch_permitted,
        }

        return PreDispatchVerificationResult(
            verified=verified,
            dispatch_permitted=dispatch_permitted,
            resolved_host=resolved_host,
            risk_assessment=risk,
            policy_decision=policy,
            authorization_decision=authz,
            approval=approval,
            actuation_gate_open=gate_open,
            simulation_result=simulation_result,
            audit_lineage_payload=audit_payload,
            reasons=reasons,
        )
