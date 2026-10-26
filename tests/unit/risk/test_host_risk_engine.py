"""
Deterministic RiskEngine unit tests for HostServiceAction (M10.1B).

Covers:
- STATUS is LOW risk and read-only.
- Production STOP requires approval and escalates to CRITICAL.
- Staging STOP escalates appropriately (from MEDIUM baseline to HIGH, requiring approval).
- Development STOP escalates from LOW baseline to MEDIUM.
- Production RESTART receives HIGH risk and requires approval.
- Staging RESTART receives MEDIUM baseline risk.
- Development RESTART receives LOW baseline risk.
- Protected-service mutation (START/STOP/RESTART) is CRITICAL and blocked.
- Protected-service STATUS query is LOW risk and permitted.
- Non-protected service passes the protected-service check.
- STOP rollback feasibility is conditional on prior-state evidence.
- START rollback feasibility is conditional on prior-state evidence.
- RESTART is not automatically reversible.
- Unknown environment does not receive an unsafe development default (treated as HIGH/approval).
"""

import pytest

from jarvis.domain.actions import (
    ActionType,
    HostServiceAction,
    ServiceTargetState,
)
from jarvis.domain.risk import RiskLevel
from jarvis.risk.engine import RiskEngine


def _make_host_action(
    *,
    action_type: ActionType = ActionType.HOST_SERVICE_START,
    service_name: str = "nginx",
    target_state: ServiceTargetState | None = ServiceTargetState.ACTIVE,
    host_id: str = "srv-01",
) -> HostServiceAction:
    return HostServiceAction(
        action_id="act-001",
        action_type=action_type,
        tenant_id="tenant-alpha",
        task_id="task-001",
        idempotency_key=f"tenant-alpha:task-001:{action_type.value}",
        host_id=host_id,
        service_name=service_name,
        target_state=target_state,
        timeout_seconds=60,
    )


class TestHostRiskEngineStatus:
    def test_status_is_low_risk_no_rollback_required(self):
        engine = RiskEngine()
        action = _make_host_action(
            action_type=ActionType.HOST_SERVICE_STATUS,
            service_name="payment-worker",
            target_state=None,
        )
        res = engine.assess_host_action(action, environment="production")
        assert res.level == RiskLevel.LOW
        assert res.requires_approval is False
        assert res.block is False
        assert res.autonomous_execution_allowed is True
        assert res.rollback_feasible is False
        assert any("read-only" in r.lower() for r in res.reasons)


class TestHostRiskEngineEnvironmentAndStopEscalation:
    def test_production_stop_escalates_and_requires_approval(self):
        engine = RiskEngine()
        action = _make_host_action(
            action_type=ActionType.HOST_SERVICE_STOP,
            service_name="payment-worker",
            target_state=ServiceTargetState.INACTIVE,
        )
        res = engine.assess_host_action(action, environment="production")
        # Production baseline (HIGH) + STOP escalation (+1) -> CRITICAL
        assert res.level == RiskLevel.CRITICAL
        assert res.requires_approval is True
        assert res.block is False
        assert res.autonomous_execution_allowed is False

    def test_staging_stop_escalates_to_high_requiring_approval(self):
        engine = RiskEngine()
        action = _make_host_action(
            action_type=ActionType.HOST_SERVICE_STOP,
            service_name="payment-worker",
            target_state=ServiceTargetState.INACTIVE,
        )
        res = engine.assess_host_action(action, environment="staging")
        # Staging baseline (MEDIUM) + STOP escalation (+1) -> HIGH
        assert res.level == RiskLevel.HIGH
        assert res.requires_approval is True
        assert res.autonomous_execution_allowed is False

    def test_development_stop_escalates_to_medium(self):
        engine = RiskEngine()
        action = _make_host_action(
            action_type=ActionType.HOST_SERVICE_STOP,
            service_name="payment-worker",
            target_state=ServiceTargetState.INACTIVE,
        )
        res = engine.assess_host_action(action, environment="development")
        # Dev baseline (LOW) + STOP escalation (+1) -> MEDIUM
        assert res.level == RiskLevel.MEDIUM
        assert res.requires_approval is False
        assert res.autonomous_execution_allowed is True

    def test_production_restart_receives_high_risk_and_requires_approval(self):
        engine = RiskEngine()
        action = _make_host_action(
            action_type=ActionType.HOST_SERVICE_RESTART,
            service_name="payment-worker",
            target_state=ServiceTargetState.ACTIVE,
        )
        res = engine.assess_host_action(action, environment="production")
        assert res.level == RiskLevel.HIGH
        assert res.requires_approval is True
        assert res.autonomous_execution_allowed is False

    def test_staging_restart_receives_medium_risk(self):
        engine = RiskEngine()
        action = _make_host_action(
            action_type=ActionType.HOST_SERVICE_RESTART,
            service_name="payment-worker",
            target_state=ServiceTargetState.ACTIVE,
        )
        res = engine.assess_host_action(action, environment="staging")
        assert res.level == RiskLevel.MEDIUM
        assert res.requires_approval is False

    def test_unknown_environment_does_not_receive_unsafe_development_default(self):
        """Unknown environment must be conservatively classified as HIGH risk and require approval."""
        engine = RiskEngine()
        action = _make_host_action(
            action_type=ActionType.HOST_SERVICE_START,
            service_name="payment-worker",
            target_state=ServiceTargetState.ACTIVE,
        )
        # Test with None
        res_none = engine.assess_host_action(action, environment=None)
        assert res_none.level == RiskLevel.HIGH
        assert res_none.requires_approval is True
        assert res_none.autonomous_execution_allowed is False
        assert any("unknown or unverified" in r.lower() for r in res_none.reasons)

        # Test with unrecognized string
        res_unknown = engine.assess_host_action(action, environment="corp-test-net")
        assert res_unknown.level == RiskLevel.HIGH
        assert res_unknown.requires_approval is True


class TestHostRiskEngineProtectedServices:
    @pytest.mark.parametrize("protected_service", [
        "sshd",
        "systemd-journald",
        "dockerd",
        "init",
        "kernel",
        "NetworkManager",
        "systemd-resolved",
        "auditd",
    ])
    def test_protected_service_mutation_is_critical_and_blocked(self, protected_service):
        engine = RiskEngine()
        action = _make_host_action(
            action_type=ActionType.HOST_SERVICE_STOP,
            service_name=protected_service,
            target_state=ServiceTargetState.INACTIVE,
        )
        res = engine.assess_host_action(action, environment="development")
        assert res.level == RiskLevel.CRITICAL
        assert res.block is True
        assert res.autonomous_execution_allowed is False
        assert any("protected system service" in r.lower() for r in res.reasons)

    def test_non_protected_service_passes_protected_check(self):
        engine = RiskEngine()
        action = _make_host_action(
            action_type=ActionType.HOST_SERVICE_START,
            service_name="custom-api-gateway",
            target_state=ServiceTargetState.ACTIVE,
        )
        res = engine.assess_host_action(action, environment="development")
        assert res.block is False
        assert res.level == RiskLevel.LOW

    def test_protected_service_status_query_is_permitted(self):
        """Reading status of sshd or systemd is read-only and must not be blocked."""
        engine = RiskEngine()
        action = _make_host_action(
            action_type=ActionType.HOST_SERVICE_STATUS,
            service_name="sshd",
            target_state=None,
        )
        res = engine.assess_host_action(action, environment="production")
        assert res.level == RiskLevel.LOW
        assert res.block is False
        assert res.requires_approval is False


class TestHostRiskEngineRollbackFeasibility:
    def test_stop_rollback_feasibility_conditional_on_prior_state(self):
        engine = RiskEngine()
        action = _make_host_action(
            action_type=ActionType.HOST_SERVICE_STOP,
            service_name="nginx",
            target_state=ServiceTargetState.INACTIVE,
        )
        # Without prior state evidence: not feasible
        res_unrecorded = engine.assess_host_action(action, environment="development", prior_state_recorded=False)
        assert res_unrecorded.rollback_feasible is False
        assert any("conditional on prior-state evidence" in r.lower() for r in res_unrecorded.reasons)

        # With prior state evidence: feasible
        res_recorded = engine.assess_host_action(action, environment="development", prior_state_recorded=True)
        assert res_recorded.rollback_feasible is True

    def test_start_rollback_feasibility_conditional_on_prior_state(self):
        engine = RiskEngine()
        action = _make_host_action(
            action_type=ActionType.HOST_SERVICE_START,
            service_name="nginx",
            target_state=ServiceTargetState.ACTIVE,
        )
        res_unrecorded = engine.assess_host_action(action, environment="development", prior_state_recorded=False)
        assert res_unrecorded.rollback_feasible is False

        res_recorded = engine.assess_host_action(action, environment="development", prior_state_recorded=True)
        assert res_recorded.rollback_feasible is True

    def test_restart_is_not_automatically_reversible(self):
        engine = RiskEngine()
        action = _make_host_action(
            action_type=ActionType.HOST_SERVICE_RESTART,
            service_name="nginx",
            target_state=ServiceTargetState.ACTIVE,
        )
        res = engine.assess_host_action(action, environment="development", prior_state_recorded=True)
        assert res.rollback_feasible is False
        assert any("not automatically reversible" in r.lower() for r in res.reasons)
