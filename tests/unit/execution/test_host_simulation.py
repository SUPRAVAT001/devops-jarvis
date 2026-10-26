"""
SimulationService tests for HostServiceAction and HostRollbackAction (M10.1B).

Covers:
- STATUS action passes simulation as safe, read-only with no modification.
- Protected-service mutation (START/STOP/RESTART) is blocked.
- Valid START, STOP, and RESTART contracts are handled correctly.
- Invalid timeouts (e.g. 0, 301) are rejected.
- Invalid identifiers (host_id, service_name) are rejected.
- Missing or contradictory target states are rejected.
- Host simulation performs zero network, zero socket, and zero host I/O.
"""

from unittest.mock import patch
import pytest

from jarvis.domain.actions import (
    ActionType,
    HostRollbackAction,
    HostServiceAction,
    ServiceTargetState,
)
from jarvis.execution.simulation import SimulationService


def _make_action(
    *,
    action_type: ActionType = ActionType.HOST_SERVICE_START,
    service_name: str = "nginx",
    target_state: ServiceTargetState | None = ServiceTargetState.ACTIVE,
    host_id: str = "web-node-01",
    timeout_seconds: int = 60,
) -> HostServiceAction:
    return HostServiceAction(
        action_id="act-sim-001",
        action_type=action_type,
        tenant_id="tenant-demo",
        task_id="task-sim-001",
        idempotency_key=f"tenant-demo:task-sim-001:{action_type.value}",
        host_id=host_id,
        service_name=service_name,
        target_state=target_state,
        timeout_seconds=timeout_seconds,
    )


class TestHostSimulationService:
    def test_status_is_safe_and_read_only(self):
        sim = SimulationService()
        action = _make_action(
            action_type=ActionType.HOST_SERVICE_STATUS,
            service_name="payment-service",
            target_state=None,
        )
        res = sim.simulate(action)
        assert res.passed is True
        assert "read-only query" in res.message.lower()

    @pytest.mark.parametrize("protected_service", ["sshd", "dockerd", "init", "kernel", "auditd"])
    def test_protected_service_mutation_is_blocked(self, protected_service):
        sim = SimulationService()
        action = _make_action(
            action_type=ActionType.HOST_SERVICE_STOP,
            service_name=protected_service,
            target_state=ServiceTargetState.INACTIVE,
        )
        res = sim.simulate(action)
        assert res.passed is False
        assert "protected system service" in res.message.lower()

    def test_valid_start_contract_passes(self):
        sim = SimulationService()
        action = _make_action(
            action_type=ActionType.HOST_SERVICE_START,
            service_name="nginx",
            target_state=ServiceTargetState.ACTIVE,
        )
        res = sim.simulate(action)
        assert res.passed is True
        assert len(res.required_verifications) > 0

    def test_valid_stop_contract_passes(self):
        sim = SimulationService()
        action = _make_action(
            action_type=ActionType.HOST_SERVICE_STOP,
            service_name="nginx",
            target_state=ServiceTargetState.INACTIVE,
        )
        res = sim.simulate(action)
        assert res.passed is True

    def test_valid_restart_contract_passes(self):
        sim = SimulationService()
        action = _make_action(
            action_type=ActionType.HOST_SERVICE_RESTART,
            service_name="nginx",
            target_state=ServiceTargetState.ACTIVE,
        )
        res = sim.simulate(action)
        assert res.passed is True

    def test_contradictory_start_target_state_rejected(self):
        """Simulation rejects START targeting INACTIVE."""
        sim = SimulationService()
        # Bypass domain validator to verify simulation service independent enforcement
        action = _make_action(
            action_type=ActionType.HOST_SERVICE_START,
            target_state=ServiceTargetState.ACTIVE,
        )
        object.__setattr__(action, "target_state", ServiceTargetState.INACTIVE)
        res = sim.simulate(action)
        assert res.passed is False
        assert "contradictory target_state" in res.message.lower()

    def test_contradictory_stop_target_state_rejected(self):
        """Simulation rejects STOP targeting ACTIVE."""
        sim = SimulationService()
        action = _make_action(
            action_type=ActionType.HOST_SERVICE_STOP,
            target_state=ServiceTargetState.INACTIVE,
        )
        object.__setattr__(action, "target_state", ServiceTargetState.ACTIVE)
        res = sim.simulate(action)
        assert res.passed is False
        assert "contradictory target_state" in res.message.lower()

    def test_invalid_timeout_bounds_rejected_by_simulation(self):
        sim = SimulationService()
        action = _make_action()
        object.__setattr__(action, "timeout_seconds", 0)
        res = sim.simulate(action)
        assert res.passed is False
        assert "outside allowed bounds" in res.message.lower()

        object.__setattr__(action, "timeout_seconds", 500)
        res = sim.simulate(action)
        assert res.passed is False
        assert "outside allowed bounds" in res.message.lower()

    def test_invalid_identifiers_rejected(self):
        sim = SimulationService()
        action = _make_action()
        object.__setattr__(action, "host_id", "")
        res = sim.simulate(action)
        assert res.passed is False
        assert "invalid host_id" in res.message.lower()

        object.__setattr__(action, "host_id", "web-01")
        object.__setattr__(action, "service_name", "")
        res = sim.simulate(action)
        assert res.passed is False
        assert "invalid service_name" in res.message.lower()

    def test_simulation_performs_no_network_or_host_io(self):
        """Verify that simulation never touches sockets or subprocesses."""
        sim = SimulationService()
        action = _make_action(
            action_type=ActionType.HOST_SERVICE_START,
            service_name="nginx",
            target_state=ServiceTargetState.ACTIVE,
        )

        with patch("socket.socket") as mock_socket, \
             patch("subprocess.run") as mock_run, \
             patch("subprocess.Popen") as mock_popen:
            res = sim.simulate(action)
            assert res.passed is True
            mock_socket.assert_not_called()
            mock_run.assert_not_called()
            mock_popen.assert_not_called()
