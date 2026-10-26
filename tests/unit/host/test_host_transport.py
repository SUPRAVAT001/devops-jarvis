"""
Unit tests for Host Transport Contracts and Simulated Adapter (M10.1D).
"""

from datetime import datetime, timezone
import subprocess
import socket
import urllib.request
from unittest.mock import patch
import pytest

from jarvis.domain.actions import ActionType, ServiceTargetState
from jarvis.host.transport import (
    HostTransportAdapter,
    HostTransportRequest,
    HostTransportResult,
    HostTransportStatus,
    ObservedServiceState,
    SimulatedHostTransportAdapter,
)


@pytest.fixture
def base_request() -> HostTransportRequest:
    return HostTransportRequest(
        task_id="task-tr-01",
        action_id="act-tr-01",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id="tenant-omega",
        host_id="prod-srv-01",
        hostname="srv-prod-01.internal",
        service_name="nginx",
        expected_target_state=ServiceTargetState.ACTIVE,
        timeout_seconds=30,
    )


class TestHostTransportContracts:
    def test_transport_request_validation(self, base_request: HostTransportRequest):
        assert base_request.timeout_seconds == 30
        assert base_request.service_name == "nginx"
        assert base_request.expected_target_state == ServiceTargetState.ACTIVE

    def test_invalid_timeout_bounds_rejected(self):
        with pytest.raises(ValueError):
            HostTransportRequest(
                task_id="task-01",
                action_id="act-01",
                action_type=ActionType.HOST_SERVICE_START,
                tenant_id="tenant-omega",
                host_id="prod-srv-01",
                hostname="srv-01",
                service_name="nginx",
                timeout_seconds=0,  # Below minimum (1)
            )

        with pytest.raises(ValueError):
            HostTransportRequest(
                task_id="task-01",
                action_id="act-01",
                action_type=ActionType.HOST_SERVICE_START,
                tenant_id="tenant-omega",
                host_id="prod-srv-01",
                hostname="srv-01",
                service_name="nginx",
                timeout_seconds=301,  # Above maximum (300)
            )

    def test_transport_result_properties(self):
        now = datetime.now(timezone.utc)
        success_result = HostTransportResult(
            request_id="req-01",
            status=HostTransportStatus.COMPLETED,
            observed_state=ObservedServiceState.ACTIVE,
            state_verified=True,
            exit_code=0,
            started_at=now,
            completed_at=now,
            duration_ms=12.5,
            is_simulated=True,
        )
        assert success_result.is_success is True
        assert success_result.is_inconsistent is False

        inconsistent_result = HostTransportResult(
            request_id="req-02",
            status=HostTransportStatus.COMPLETED,
            observed_state=ObservedServiceState.INACTIVE,
            state_verified=False,
            exit_code=0,
            started_at=now,
            completed_at=now,
            duration_ms=15.0,
            is_simulated=True,
        )
        assert inconsistent_result.is_success is False
        assert inconsistent_result.is_inconsistent is True

        failed_result = HostTransportResult(
            request_id="req-03",
            status=HostTransportStatus.FAILED,
            observed_state=ObservedServiceState.FAILED,
            state_verified=False,
            exit_code=1,
            started_at=now,
            completed_at=now,
            duration_ms=5.0,
            is_simulated=True,
        )
        assert failed_result.is_success is False
        assert failed_result.is_inconsistent is False


class TestSimulatedHostTransportAdapter:
    def test_start_operation_transitions_to_active(self, base_request: HostTransportRequest):
        adapter = SimulatedHostTransportAdapter()
        result = adapter.execute(base_request)

        assert result.status == HostTransportStatus.COMPLETED
        assert result.observed_state == ObservedServiceState.ACTIVE
        assert result.state_verified is True
        assert result.exit_code == 0
        assert result.is_simulated is True
        assert result.is_success is True

    def test_stop_operation_transitions_to_inactive(self):
        adapter = SimulatedHostTransportAdapter()
        request = HostTransportRequest(
            task_id="task-tr-02",
            action_id="act-tr-02",
            action_type=ActionType.HOST_SERVICE_STOP,
            tenant_id="tenant-omega",
            host_id="prod-srv-01",
            hostname="srv-prod-01.internal",
            service_name="nginx",
            expected_target_state=ServiceTargetState.INACTIVE,
            timeout_seconds=30,
        )
        result = adapter.execute(request)

        assert result.status == HostTransportStatus.COMPLETED
        assert result.observed_state == ObservedServiceState.INACTIVE
        assert result.state_verified is True
        assert result.is_success is True

    def test_status_inspection_query(self):
        adapter = SimulatedHostTransportAdapter()
        request = HostTransportRequest(
            task_id="task-tr-03",
            action_id="act-tr-03",
            action_type=ActionType.HOST_SERVICE_STATUS,
            tenant_id="tenant-omega",
            host_id="prod-srv-01",
            hostname="srv-prod-01.internal",
            service_name="nginx",
            expected_target_state=None,
        )
        result = adapter.execute(request)

        assert result.status == HostTransportStatus.COMPLETED
        assert result.observed_state == ObservedServiceState.ACTIVE
        assert result.state_verified is True

    def test_injected_failure_reports_failed(self, base_request: HostTransportRequest):
        adapter = SimulatedHostTransportAdapter()
        adapter.inject_failure("nginx")

        result = adapter.execute(base_request)
        assert result.status == HostTransportStatus.FAILED
        assert result.observed_state == ObservedServiceState.FAILED
        assert result.state_verified is False
        assert result.exit_code == 1

    def test_injected_timeout_reports_timeout(self, base_request: HostTransportRequest):
        adapter = SimulatedHostTransportAdapter()
        adapter.inject_timeout("act-tr-01")

        result = adapter.execute(base_request)
        assert result.status == HostTransportStatus.TIMEOUT
        assert result.state_verified is False
        assert result.exit_code == -1

    def test_injected_unknown_outcome(self, base_request: HostTransportRequest):
        adapter = SimulatedHostTransportAdapter()
        adapter.inject_unknown("act-tr-01")

        result = adapter.execute(base_request)
        assert result.status == HostTransportStatus.UNKNOWN
        assert result.state_verified is False

    def test_injected_state_divergence(self, base_request: HostTransportRequest):
        adapter = SimulatedHostTransportAdapter()
        adapter.inject_state_divergence("nginx", ObservedServiceState.DEGRADED)

        result = adapter.execute(base_request)
        assert result.status == HostTransportStatus.COMPLETED
        assert result.observed_state == ObservedServiceState.DEGRADED
        assert result.state_verified is False
        assert result.is_inconsistent is True

    def test_zero_remote_or_host_io_during_transport(self, base_request: HostTransportRequest):
        """Verify that SimulatedHostTransportAdapter performs no socket, subprocess, or HTTP operations."""
        adapter = SimulatedHostTransportAdapter()

        with patch.object(socket.socket, "connect") as mock_socket, \
             patch.object(subprocess, "Popen") as mock_popen, \
             patch.object(subprocess, "run") as mock_run, \
             patch.object(urllib.request, "urlopen") as mock_urlopen:

            result = adapter.execute(base_request)

            assert result.status == HostTransportStatus.COMPLETED
            mock_socket.assert_not_called()
            mock_popen.assert_not_called()
            mock_run.assert_not_called()
            mock_urlopen.assert_not_called()
