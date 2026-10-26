"""
M10.1A Domain model tests for HostServiceAction and ServiceTargetState.

Covers:
- Valid construction for all four HOST_SERVICE_* action types.
- Missing required fields.
- Invalid host_id (empty, too long, bad chars).
- Invalid service_name.
- Invalid timeout_seconds (zero, negative, over max).
- Rejects invalid action_type (non-host).
- STATUS action with optional target_state.
- Mutating actions require target_state.
- tenant_id required.
- Existing Kubernetes actions are unaffected.
"""

import pytest
from pydantic import ValidationError

from jarvis.domain.actions import (
    ActionType,
    DeploymentAction,
    HostServiceAction,
    ServiceTargetState,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _base_host_kwargs(**overrides) -> dict:
    """Return minimum valid HostServiceAction kwargs."""
    defaults = dict(
        action_id="act-001",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id="tenant-abc",
        task_id="task-001",
        idempotency_key="tenant-abc:task-001:act-001",
        host_id="web-host-01",
        service_name="nginx",
        target_state=ServiceTargetState.ACTIVE,
    )
    defaults.update(overrides)
    return defaults


# ---------------------------------------------------------------------------
# 1. Valid construction — all four action types
# ---------------------------------------------------------------------------

class TestHostServiceActionValidConstruction:
    def test_start_action(self):
        action = HostServiceAction(**_base_host_kwargs(
            action_type=ActionType.HOST_SERVICE_START,
            target_state=ServiceTargetState.ACTIVE,
        ))
        assert action.action_type == ActionType.HOST_SERVICE_START
        assert action.host_id == "web-host-01"
        assert action.service_name == "nginx"
        assert action.target_state == ServiceTargetState.ACTIVE
        assert action.timeout_seconds == 60  # default

    def test_stop_action(self):
        action = HostServiceAction(**_base_host_kwargs(
            action_type=ActionType.HOST_SERVICE_STOP,
            target_state=ServiceTargetState.INACTIVE,
        ))
        assert action.action_type == ActionType.HOST_SERVICE_STOP
        assert action.target_state == ServiceTargetState.INACTIVE

    def test_restart_action(self):
        action = HostServiceAction(**_base_host_kwargs(
            action_type=ActionType.HOST_SERVICE_RESTART,
            target_state=ServiceTargetState.ACTIVE,
        ))
        assert action.action_type == ActionType.HOST_SERVICE_RESTART
        assert action.target_state == ServiceTargetState.ACTIVE

    def test_service_target_state_enum_members(self):
        """ServiceTargetState exposes only observable steady states ACTIVE and INACTIVE."""
        assert {s.value for s in ServiceTargetState} == {"active", "inactive"}
        assert len(ServiceTargetState) == 2

    def test_reloaded_target_state_rejected(self):
        """'reloaded' is an operation/event, not a valid ServiceTargetState enum member."""
        with pytest.raises(ValidationError):
            HostServiceAction(**_base_host_kwargs(target_state="reloaded"))

    def test_status_action_without_target_state(self):
        action = HostServiceAction(**_base_host_kwargs(
            action_type=ActionType.HOST_SERVICE_STATUS,
            target_state=None,
        ))
        assert action.action_type == ActionType.HOST_SERVICE_STATUS
        assert action.target_state is None

    def test_status_action_with_optional_target_state(self):
        """HOST_SERVICE_STATUS with an explicit target_state is still valid."""
        action = HostServiceAction(**_base_host_kwargs(
            action_type=ActionType.HOST_SERVICE_STATUS,
            target_state=ServiceTargetState.ACTIVE,
        ))
        assert action.action_type == ActionType.HOST_SERVICE_STATUS
        assert action.target_state == ServiceTargetState.ACTIVE

    def test_custom_timeout(self):
        action = HostServiceAction(**_base_host_kwargs(timeout_seconds=120))
        assert action.timeout_seconds == 120

    def test_default_schema_version(self):
        action = HostServiceAction(**_base_host_kwargs())
        assert action.schema_version == "1.0"


# ---------------------------------------------------------------------------
# 2. Missing required fields
# ---------------------------------------------------------------------------

class TestHostServiceActionMissingRequiredFields:
    def test_missing_host_id(self):
        kwargs = _base_host_kwargs()
        del kwargs["host_id"]
        with pytest.raises(ValidationError, match="host_id"):
            HostServiceAction(**kwargs)

    def test_missing_service_name(self):
        kwargs = _base_host_kwargs()
        del kwargs["service_name"]
        with pytest.raises(ValidationError, match="service_name"):
            HostServiceAction(**kwargs)

    def test_missing_action_type(self):
        kwargs = _base_host_kwargs()
        del kwargs["action_type"]
        with pytest.raises(ValidationError):
            HostServiceAction(**kwargs)

    def test_missing_tenant_id(self):
        kwargs = _base_host_kwargs()
        del kwargs["tenant_id"]
        with pytest.raises(ValidationError, match="tenant_id"):
            HostServiceAction(**kwargs)

    def test_missing_idempotency_key(self):
        kwargs = _base_host_kwargs()
        del kwargs["idempotency_key"]
        with pytest.raises(ValidationError, match="idempotency_key"):
            HostServiceAction(**kwargs)


# ---------------------------------------------------------------------------
# 3. Invalid host_id
# ---------------------------------------------------------------------------

class TestHostServiceActionInvalidHostId:
    def test_empty_host_id(self):
        with pytest.raises(ValidationError, match="host_id"):
            HostServiceAction(**_base_host_kwargs(host_id=""))

    def test_host_id_too_long(self):
        with pytest.raises(ValidationError, match="host_id"):
            HostServiceAction(**_base_host_kwargs(host_id="a" * 129))

    def test_host_id_invalid_chars_underscore(self):
        """Underscores are NOT allowed in host_id (only alphanumeric + hyphens)."""
        with pytest.raises(ValidationError, match="host_id"):
            HostServiceAction(**_base_host_kwargs(host_id="web_host"))

    def test_host_id_invalid_chars_slash(self):
        with pytest.raises(ValidationError, match="host_id"):
            HostServiceAction(**_base_host_kwargs(host_id="web/host"))

    def test_host_id_starts_with_hyphen(self):
        """Hyphen at start position is not allowed."""
        with pytest.raises(ValidationError, match="host_id"):
            HostServiceAction(**_base_host_kwargs(host_id="-web-host"))

    def test_host_id_boundary_128_chars_valid(self):
        """Exactly 128 chars is valid."""
        action = HostServiceAction(**_base_host_kwargs(host_id="a" * 128))
        assert len(action.host_id) == 128


# ---------------------------------------------------------------------------
# 4. Invalid service_name
# ---------------------------------------------------------------------------

class TestHostServiceActionInvalidServiceName:
    def test_empty_service_name(self):
        with pytest.raises(ValidationError, match="service_name"):
            HostServiceAction(**_base_host_kwargs(service_name=""))

    def test_service_name_too_long(self):
        with pytest.raises(ValidationError, match="service_name"):
            HostServiceAction(**_base_host_kwargs(service_name="a" * 129))

    def test_service_name_invalid_chars_slash(self):
        with pytest.raises(ValidationError, match="service_name"):
            HostServiceAction(**_base_host_kwargs(service_name="my/service"))

    def test_service_name_starts_with_hyphen(self):
        with pytest.raises(ValidationError, match="service_name"):
            HostServiceAction(**_base_host_kwargs(service_name="-nginx"))

    def test_service_name_with_underscores_valid(self):
        """Underscores ARE allowed in service_name."""
        action = HostServiceAction(**_base_host_kwargs(service_name="my_service"))
        assert action.service_name == "my_service"

    def test_service_name_with_hyphens_valid(self):
        action = HostServiceAction(**_base_host_kwargs(service_name="payment-worker"))
        assert action.service_name == "payment-worker"


# ---------------------------------------------------------------------------
# 5. Invalid timeout_seconds
# ---------------------------------------------------------------------------

class TestHostServiceActionInvalidTimeout:
    def test_timeout_zero_rejected(self):
        with pytest.raises(ValidationError, match="timeout_seconds"):
            HostServiceAction(**_base_host_kwargs(timeout_seconds=0))

    def test_timeout_negative_rejected(self):
        with pytest.raises(ValidationError, match="timeout_seconds"):
            HostServiceAction(**_base_host_kwargs(timeout_seconds=-1))

    def test_timeout_over_max_rejected(self):
        with pytest.raises(ValidationError, match="timeout_seconds"):
            HostServiceAction(**_base_host_kwargs(timeout_seconds=301))

    def test_timeout_boundary_min_valid(self):
        action = HostServiceAction(**_base_host_kwargs(timeout_seconds=1))
        assert action.timeout_seconds == 1

    def test_timeout_boundary_max_valid(self):
        action = HostServiceAction(**_base_host_kwargs(timeout_seconds=300))
        assert action.timeout_seconds == 300


# ---------------------------------------------------------------------------
# 6. Rejects non-host action_type values
# ---------------------------------------------------------------------------

class TestHostServiceActionRejectsInvalidActionType:
    @pytest.mark.parametrize("invalid_type", [
        ActionType.DEPLOY_WORKLOAD,
        ActionType.ROLLBACK_WORKLOAD,
        ActionType.DEPLOY_CANARY_WORKLOAD,
        ActionType.CONFIGURE_TRAFFIC_ROUTING,
        ActionType.PROMOTE_CANARY_WORKLOAD,
        ActionType.ABORT_CANARY_WORKLOAD,
    ])
    def test_kubernetes_action_type_rejected(self, invalid_type):
        with pytest.raises(ValidationError):
            HostServiceAction(**_base_host_kwargs(action_type=invalid_type))


# ---------------------------------------------------------------------------
# 7. Mutating actions require target_state
# ---------------------------------------------------------------------------

class TestMutatingActionsRequireTargetState:
    @pytest.mark.parametrize("mutating_type", [
        ActionType.HOST_SERVICE_START,
        ActionType.HOST_SERVICE_STOP,
        ActionType.HOST_SERVICE_RESTART,
    ])
    def test_mutating_action_missing_target_state(self, mutating_type):
        with pytest.raises(ValidationError, match="target_state"):
            HostServiceAction(**_base_host_kwargs(
                action_type=mutating_type,
                target_state=None,
            ))


# ---------------------------------------------------------------------------
# 8. Existing Kubernetes actions are unaffected
# ---------------------------------------------------------------------------

class TestKubernetesActionsUnaffected:
    """Prove that existing K8s ActionType values and ActionSchema are unchanged."""

    def test_kubernetes_action_type_values_unchanged(self):
        assert ActionType.DEPLOY_WORKLOAD == "kubernetes.deploy_workload"
        assert ActionType.ROLLBACK_WORKLOAD == "kubernetes.rollback_workload"
        assert ActionType.SCALE_WORKLOAD == "kubernetes.scale_workload"
        assert ActionType.GET_WORKLOAD_STATUS == "kubernetes.get_workload_status"
        assert ActionType.GET_POD_LOGS == "kubernetes.get_pod_logs"
        assert ActionType.DEPLOY_CANARY_WORKLOAD == "kubernetes.deploy_canary_workload"
        assert ActionType.CONFIGURE_TRAFFIC_ROUTING == "kubernetes.configure_traffic_routing"
        assert ActionType.PROMOTE_CANARY_WORKLOAD == "kubernetes.promote_canary_workload"
        assert ActionType.ABORT_CANARY_WORKLOAD == "kubernetes.abort_canary_workload"

    def test_total_kubernetes_action_count(self):
        """Nine Kubernetes action types — no removals."""
        k8s_types = [t for t in ActionType if t.startswith("kubernetes.")]
        assert len(k8s_types) == 9

    def test_total_host_action_count(self):
        """Five host action types (four M10.1A primitives + M10.1B rollback)."""
        host_types = [t for t in ActionType if t.startswith("host.")]
        assert len(host_types) == 5

    def test_deployment_action_still_constructs(self):
        """Existing DeploymentAction construct is unchanged."""
        from uuid import uuid4
        action = DeploymentAction(
            action_id="a",
            action_type=ActionType.DEPLOY_WORKLOAD,
            tenant_id="t",
            task_id="t1",
            idempotency_key="k",
            cluster="minikube",
            namespace="development",
            workload_name="nginx",
            image_repository="nginx",
            image_tag="1.0",
            requested_by=uuid4(),
        )
        assert action.action_type == ActionType.DEPLOY_WORKLOAD
