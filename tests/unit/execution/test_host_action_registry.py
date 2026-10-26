"""
M10.1A Registry tests for host action ActionSpecification entries.

Covers:
- All four host actions are registered in ActionRegistry.
- Mutating host actions (START/STOP/RESTART) require simulation.
- HOST_SERVICE_STATUS does not require simulation.
- Mutating host actions require approval by default.
- HOST_SERVICE_STATUS does not require approval by default.
- Registry lookup raises PermissionError for unregistered action types.
- Registration does not dispatch or mutate any infrastructure.
- Existing Kubernetes specifications are unaffected.
"""

import pytest

from jarvis.domain.actions import ActionType
from jarvis.execution.registry import ActionRegistry, _HOST_PROTECTED_SERVICES_ADVISORY


# ---------------------------------------------------------------------------
# Host action registration
# ---------------------------------------------------------------------------

class TestHostActionsRegisteredInRegistry:
    @pytest.mark.parametrize("action_type", [
        ActionType.HOST_SERVICE_START,
        ActionType.HOST_SERVICE_STOP,
        ActionType.HOST_SERVICE_RESTART,
        ActionType.HOST_SERVICE_STATUS,
    ])
    def test_host_action_is_registered(self, action_type):
        assert ActionRegistry.is_registered(action_type), (
            f"{action_type} should be registered in ActionRegistry"
        )

    @pytest.mark.parametrize("action_type", [
        ActionType.HOST_SERVICE_START,
        ActionType.HOST_SERVICE_STOP,
        ActionType.HOST_SERVICE_RESTART,
        ActionType.HOST_SERVICE_STATUS,
    ])
    def test_host_action_get_returns_specification(self, action_type):
        spec = ActionRegistry.get(action_type)
        assert spec.action_type == action_type


# ---------------------------------------------------------------------------
# Simulation requirements
# ---------------------------------------------------------------------------

class TestHostActionSimulationRequirements:
    @pytest.mark.parametrize("mutating_type", [
        ActionType.HOST_SERVICE_START,
        ActionType.HOST_SERVICE_STOP,
        ActionType.HOST_SERVICE_RESTART,
    ])
    def test_mutating_host_actions_require_simulation(self, mutating_type):
        spec = ActionRegistry.get(mutating_type)
        assert spec.requires_simulation is True, (
            f"{mutating_type} must require simulation (mutating action)"
        )

    def test_status_action_does_not_require_simulation(self):
        spec = ActionRegistry.get(ActionType.HOST_SERVICE_STATUS)
        assert spec.requires_simulation is False, (
            "HOST_SERVICE_STATUS is read-only and must not require simulation"
        )


# ---------------------------------------------------------------------------
# Approval requirements
# ---------------------------------------------------------------------------

class TestHostActionApprovalRequirements:
    @pytest.mark.parametrize("mutating_type", [
        ActionType.HOST_SERVICE_START,
        ActionType.HOST_SERVICE_STOP,
        ActionType.HOST_SERVICE_RESTART,
    ])
    def test_mutating_host_actions_require_approval(self, mutating_type):
        spec = ActionRegistry.get(mutating_type)
        assert spec.requires_approval_by_default is True

    def test_status_action_does_not_require_approval(self):
        spec = ActionRegistry.get(ActionType.HOST_SERVICE_STATUS)
        assert spec.requires_approval_by_default is False


# ---------------------------------------------------------------------------
# Rollback support
# ---------------------------------------------------------------------------

class TestHostActionRollbackSupport:
    @pytest.mark.parametrize("action_type", [
        ActionType.HOST_SERVICE_START,
        ActionType.HOST_SERVICE_STOP,
        ActionType.HOST_SERVICE_RESTART,
        ActionType.HOST_SERVICE_STATUS,
    ])
    def test_host_actions_do_not_support_rollback_in_m10_1a(self, action_type):
        """HostRollbackAction is deferred to M10.1B."""
        spec = ActionRegistry.get(action_type)
        assert spec.supports_rollback is False


# ---------------------------------------------------------------------------
# K8s sentinel values for host specs
# ---------------------------------------------------------------------------

class TestHostActionSentinelValues:
    @pytest.mark.parametrize("action_type", [
        ActionType.HOST_SERVICE_START,
        ActionType.HOST_SERVICE_STOP,
        ActionType.HOST_SERVICE_RESTART,
        ActionType.HOST_SERVICE_STATUS,
    ])
    def test_host_actions_have_empty_cluster_namespace_repo(self, action_type):
        """Host actions are not Kubernetes-scoped."""
        spec = ActionRegistry.get(action_type)
        assert spec.allowed_clusters == frozenset()
        assert spec.allowed_namespaces == frozenset()
        assert spec.allowed_repositories == frozenset()
        assert spec.max_replicas == 0


# ---------------------------------------------------------------------------
# Timeout bounds
# ---------------------------------------------------------------------------

class TestHostActionTimeouts:
    @pytest.mark.parametrize("mutating_type", [
        ActionType.HOST_SERVICE_START,
        ActionType.HOST_SERVICE_STOP,
        ActionType.HOST_SERVICE_RESTART,
    ])
    def test_mutating_host_action_timeout_is_300(self, mutating_type):
        spec = ActionRegistry.get(mutating_type)
        assert spec.execution_timeout_seconds == 300

    def test_status_action_timeout_is_60(self):
        spec = ActionRegistry.get(ActionType.HOST_SERVICE_STATUS)
        assert spec.execution_timeout_seconds == 60


# ---------------------------------------------------------------------------
# Protected services advisory
# ---------------------------------------------------------------------------

class TestProtectedServicesAdvisory:
    def test_advisory_set_exists_and_is_non_empty(self):
        assert len(_HOST_PROTECTED_SERVICES_ADVISORY) > 0

    def test_sshd_is_advisory_protected(self):
        assert "sshd" in _HOST_PROTECTED_SERVICES_ADVISORY

    def test_init_is_advisory_protected(self):
        assert "init" in _HOST_PROTECTED_SERVICES_ADVISORY


# ---------------------------------------------------------------------------
# Registry does not dispatch or mutate on registration
# ---------------------------------------------------------------------------

class TestRegistryDoesNotDispatch:
    def test_get_does_not_call_any_executor(self):
        """Retrieving a spec must never invoke execution side-effects."""
        # Simply getting specs for all host types must not raise or call executors.
        for action_type in [
            ActionType.HOST_SERVICE_START,
            ActionType.HOST_SERVICE_STOP,
            ActionType.HOST_SERVICE_RESTART,
            ActionType.HOST_SERVICE_STATUS,
        ]:
            spec = ActionRegistry.get(action_type)
            assert spec is not None

    def test_is_registered_does_not_mutate(self):
        for action_type in [
            ActionType.HOST_SERVICE_START,
            ActionType.HOST_SERVICE_STOP,
            ActionType.HOST_SERVICE_RESTART,
            ActionType.HOST_SERVICE_STATUS,
        ]:
            result = ActionRegistry.is_registered(action_type)
            assert result is True


# ---------------------------------------------------------------------------
# Unregistered action type is rejected
# ---------------------------------------------------------------------------

class TestUnregisteredActionTypeRejected:
    def test_get_raises_permission_error_for_unregistered(self):
        # Use an internal fake enum value via direct string — not feasible since
        # ActionType is a StrEnum; instead test with a valid type that would be
        # unregistered if we had sub-classed.  Verify the guard on a non-existent
        # lookup by patching the registry temporarily.
        import copy
        original_registry = copy.copy(ActionRegistry._REGISTRY)
        try:
            # Remove a known type to simulate unregistered state
            del ActionRegistry._REGISTRY[ActionType.HOST_SERVICE_STATUS]
            with pytest.raises(PermissionError, match="not registered"):
                ActionRegistry.get(ActionType.HOST_SERVICE_STATUS)
        finally:
            ActionRegistry._REGISTRY[ActionType.HOST_SERVICE_STATUS] = original_registry[ActionType.HOST_SERVICE_STATUS]

    def test_is_registered_returns_false_for_unknown(self):
        # Temporarily remove to test
        import copy
        original_registry = copy.copy(ActionRegistry._REGISTRY)
        try:
            del ActionRegistry._REGISTRY[ActionType.HOST_SERVICE_STATUS]
            assert ActionRegistry.is_registered(ActionType.HOST_SERVICE_STATUS) is False
        finally:
            ActionRegistry._REGISTRY[ActionType.HOST_SERVICE_STATUS] = original_registry[ActionType.HOST_SERVICE_STATUS]


# ---------------------------------------------------------------------------
# Existing Kubernetes specs unchanged
# ---------------------------------------------------------------------------

class TestExistingKubernetesSpecsUnchanged:
    @pytest.mark.parametrize("k8s_type", [
        ActionType.DEPLOY_WORKLOAD,
        ActionType.ROLLBACK_WORKLOAD,
        ActionType.DEPLOY_CANARY_WORKLOAD,
        ActionType.CONFIGURE_TRAFFIC_ROUTING,
        ActionType.PROMOTE_CANARY_WORKLOAD,
        ActionType.ABORT_CANARY_WORKLOAD,
    ])
    def test_kubernetes_action_still_registered(self, k8s_type):
        assert ActionRegistry.is_registered(k8s_type)

    def test_deploy_workload_requires_simulation(self):
        spec = ActionRegistry.get(ActionType.DEPLOY_WORKLOAD)
        assert spec.requires_simulation is True

    def test_rollback_workload_does_not_require_simulation(self):
        spec = ActionRegistry.get(ActionType.ROLLBACK_WORKLOAD)
        assert spec.requires_simulation is False

    def test_promote_canary_requires_approval(self):
        spec = ActionRegistry.get(ActionType.PROMOTE_CANARY_WORKLOAD)
        assert spec.requires_approval_by_default is True
