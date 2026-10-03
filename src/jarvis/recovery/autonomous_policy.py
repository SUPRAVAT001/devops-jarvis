"""
Bounded Autonomous Execution Policy for DevOps Jarvis (M2 Phase 5).

Determines whether a qualified low-risk remediation proposal is eligible for
autonomous closed-loop execution, or whether human approval is mandatory.
"""

from typing import Any

from jarvis.domain.incident import Incident
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.rca import RemediationProposal
from jarvis.domain.recovery import RecoveryObservation
from jarvis.domain.risk import RiskAssessment, RiskLevel
from jarvis.recovery.config import RecoveryConfig, get_recovery_config
from jarvis.recovery.loop_protection import RemediationLoopProtection


class AutonomousExecutionPolicy:
    """
    Evaluates proposals against strict deterministic bounded autonomy criteria.

    INVARIANTS:
    1. RCA confidence is diagnostic reasoning, NEVER authorization.
    2. High and critical risk remediations ALWAYS require human approval.
    3. Production environment changes ALWAYS require human approval.
    4. Irreversible actions ALWAYS require human approval.
    """

    ALLOWED_AUTONOMOUS_ACTIONS = {"restart", "rollback", "scale", "deploy"}
    ALLOWED_AUTONOMOUS_ENVIRONMENTS = {"development", "staging", "test", "jarvis-test"}

    def __init__(
        self,
        config: RecoveryConfig | None = None,
        loop_protection: RemediationLoopProtection | None = None,
    ) -> None:
        self._config = config or get_recovery_config()
        self._loop_protection = loop_protection or RemediationLoopProtection()

    def evaluate_eligibility(
        self,
        proposal: RemediationProposal,
        incident: Incident,
        risk: RiskAssessment,
        policy: PolicyDecision,
        observation: RecoveryObservation | None = None,
    ) -> tuple[bool, str]:
        """
        Determine if a remediation proposal qualifies for autonomous execution.

        Returns (is_eligible, reason).
        """
        # INVARIANT: RCA confidence is diagnostic reasoning, NEVER authorization.
        # We deliberately do not check proposal.confidence here.

        # 1. Global toggle
        if not self._config.autonomous_execution_enabled:
            return False, "Autonomous self-healing is globally disabled by configuration."

        # 2. Action verb allowlist
        if proposal.action_type not in self.ALLOWED_AUTONOMOUS_ACTIONS:
            return False, f"Action '{proposal.action_type}' is not in allowed autonomous actions list."

        # 3. Reversibility requirement
        if proposal.reversibility != "reversible":
            return False, f"Action is {proposal.reversibility}; only reversible actions may execute autonomously."

        # 4. Environment boundary (Production requires human approval)
        target_env = (proposal.target_environment or incident.environment).lower()
        if target_env not in self.ALLOWED_AUTONOMOUS_ENVIRONMENTS:
            return False, f"Environment '{target_env}' requires human operator approval."

        # 5. Risk Engine Gate
        if risk.level != RiskLevel.LOW:
            return False, f"Risk level is {risk.level.value}; only LOW risk may execute autonomously."

        # 6. Policy Engine Gate
        if policy.decision != PolicyDecisionType.ALLOW:
            return False, f"Policy decision is {policy.decision.value}; human approval or policy compliance required."

        # 7. Scope Integrity
        if not proposal.target_service or not proposal.target_workload:
            return False, "Target service or workload is unspecified."

        # 8. Loop and Flapping Protection
        if observation is not None:
            can_attempt, reason = self._loop_protection.can_attempt_remediation(observation)
            if not can_attempt:
                return False, reason

        return True, "Proposal satisfies all bounded autonomy safety criteria for autonomous execution."
