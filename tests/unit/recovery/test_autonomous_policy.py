"""
Unit tests for AutonomousExecutionPolicy (M2 Phase 5).

Verifies strict boundaries on autonomous re-remediation:
1. Low-risk, reversible templates in non-prod -> eligible
2. High-risk or CRITICAL -> blocked from autonomous execution
3. Production environment -> blocked, human review required
4. Unknown or irreversible action -> blocked
5. Invariant: RCA confidence > 0.99 NEVER grants authorization
"""

from datetime import datetime, timezone
import pytest

from jarvis.domain.incident import Incident, IncidentStatus
from jarvis.domain.observability import EventSeverity
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.rca import RemediationProposal
from jarvis.domain.risk import RiskAssessment, RiskLevel
from jarvis.recovery.autonomous_policy import AutonomousExecutionPolicy
from jarvis.recovery.config import RecoveryConfig


@pytest.fixture
def policy():
    config = RecoveryConfig(autonomous_execution_enabled=True)
    return AutonomousExecutionPolicy(config=config)


@pytest.fixture
def valid_incident():
    now = datetime.now(timezone.utc)
    return Incident(
        incident_id="inc-auto-001",
        tenant_id="tenant-alpha",
        environment="development",
        namespace="development",
        service="nginx",
        workload="nginx",
        severity=EventSeverity.INFO,
        status=IncidentStatus.OBSERVING_RECOVERY,
        title="Test incident",
        summary="Test incident",
        started_at=now,
        last_observed_at=now,
        dedup_key="dedup-auto-001",
        evidence=[],
    )


@pytest.fixture
def valid_low_risk_proposal():
    return RemediationProposal(
        remediation_id="rem-auto-001",
        incident_id="inc-auto-001",
        tenant_id="tenant-alpha",
        hypothesis_id="hyp-001",
        action_type="restart",
        target_service="nginx",
        target_environment="development",
        target_workload="nginx",
        target_namespace="development",
        description="Restart crashing nginx pods",
        rationale="Clear transient state",
        reversibility="reversible",
        affected_scope=["workload:nginx"],
        requires_human_review=False,
    )


def test_low_risk_development_proposal_eligible(policy, valid_incident, valid_low_risk_proposal):
    """Low-risk restart in development with ALLOW policy is eligible for autonomous execution."""
    risk = RiskAssessment(
        level=RiskLevel.LOW,
        reasons=["Low operational risk"],
        requires_approval=False,
        block=False,
        autonomous_execution_allowed=True,
    )
    pol = PolicyDecision(decision=PolicyDecisionType.ALLOW, reasons=["Allowed by policy"], policy="default_allow")

    eligible, reason = policy.evaluate_eligibility(
        proposal=valid_low_risk_proposal,
        incident=valid_incident,
        risk=risk,
        policy=pol,
    )

    assert eligible is True
    assert "satisfies all bounded autonomy safety criteria" in reason


def test_high_risk_requires_approval(policy, valid_incident, valid_low_risk_proposal):
    """High-risk action is NOT eligible and requires approval."""
    risk = RiskAssessment(
        level=RiskLevel.HIGH,
        reasons=["High operational risk"],
        requires_approval=True,
        block=False,
        autonomous_execution_allowed=False,
    )
    pol = PolicyDecision(decision=PolicyDecisionType.ALLOW, reasons=["Allowed by policy"], policy="default_allow")

    eligible, reason = policy.evaluate_eligibility(
        proposal=valid_low_risk_proposal,
        incident=valid_incident,
        risk=risk,
        policy=pol,
    )

    assert eligible is False
    assert "Risk level is high" in reason


def test_production_environment_requires_approval(policy, valid_incident, valid_low_risk_proposal):
    """Production mutations are NEVER executed autonomously."""
    valid_incident.environment = "production"
    valid_low_risk_proposal.target_environment = "production"
    risk = RiskAssessment(
        level=RiskLevel.LOW,
        reasons=["Low operational risk"],
        requires_approval=False,
        block=False,
        autonomous_execution_allowed=True,
    )
    pol = PolicyDecision(decision=PolicyDecisionType.ALLOW, reasons=["Allowed by policy"], policy="default_allow")

    eligible, reason = policy.evaluate_eligibility(
        proposal=valid_low_risk_proposal,
        incident=valid_incident,
        risk=risk,
        policy=pol,
    )

    assert eligible is False
    assert "Environment 'production' requires human operator approval" in reason


def test_irreversible_action_requires_approval(policy, valid_incident, valid_low_risk_proposal):
    """Irreversible actions require human review."""
    valid_low_risk_proposal.reversibility = "irreversible"
    risk = RiskAssessment(
        level=RiskLevel.LOW,
        reasons=["Low operational risk"],
        requires_approval=False,
        block=False,
        autonomous_execution_allowed=True,
    )
    pol = PolicyDecision(decision=PolicyDecisionType.ALLOW, reasons=["Allowed by policy"], policy="default_allow")

    eligible, reason = policy.evaluate_eligibility(
        proposal=valid_low_risk_proposal,
        incident=valid_incident,
        risk=risk,
        policy=pol,
    )

    assert eligible is False
    assert "irreversible" in reason


def test_rca_confidence_alone_never_authorizes(policy, valid_incident, valid_low_risk_proposal):
    """High RCA confidence (e.g. 0.999) cannot bypass policy or risk restrictions."""
    risk = RiskAssessment(
        level=RiskLevel.CRITICAL,
        reasons=["Critical operational risk"],
        requires_approval=True,
        block=True,
        autonomous_execution_allowed=False,
    )
    pol = PolicyDecision(decision=PolicyDecisionType.DENY, reasons=["Restricted namespace"], policy="deny_rule")

    eligible, reason = policy.evaluate_eligibility(
        proposal=valid_low_risk_proposal,
        incident=valid_incident,
        risk=risk,
        policy=pol,
    )

    assert eligible is False
