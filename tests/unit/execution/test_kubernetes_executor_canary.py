"""
Targeted Unit Tests for M8 Phase 1 — Governed Actuator Extension & Dispatch Handlers.

Tests all four progressive-delivery action handlers in KubernetesExecutor:
1. DeployCanaryAction
2. ConfigureTrafficRoutingAction
3. PromoteCanaryAction
4. AbortCanaryAction

Verifies:
- Valid and invalid action dispatch
- Successful mocked execution
- Precondition checking (primary existence, canary readiness)
- Idempotency and RollbackStateStore snapshot integrity
- Timeout and partial failure handling
- Postcondition verification (readiness, Ingress annotations, baseline health)
- Intervention-required outcome on degraded baseline abort
- Default-deny live actuation safety gate
- ExecutionController integration and regression safety
"""

from unittest.mock import MagicMock, patch
from uuid import uuid4
import pytest
from kubernetes.client.exceptions import ApiException

from jarvis.domain.actions import (
    AbortCanaryAction,
    ActionType,
    ConfigureTrafficRoutingAction,
    DeployCanaryAction,
    DeploymentAction,
    PromoteCanaryAction,
    RollbackAction,
)
from jarvis.domain.approval import ApprovalRequest, ApprovalStatus
from jarvis.domain.execution import ExecutionRequest, ExecutionStatus
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.rollback import RollbackState
from jarvis.domain.task import Task, TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.execution.rollback_state import InMemoryRollbackStateStore


# ---------------------------------------------------------------------------
# Fixtures & Helpers
# ---------------------------------------------------------------------------

@pytest.fixture
def user_id():
    return uuid4()


@pytest.fixture
def rollback_store():
    return InMemoryRollbackStateStore()


def make_ready_deployment(name: str = "payment-service", replicas: int = 1) -> MagicMock:
    """Mock a ready Kubernetes deployment."""
    dep = MagicMock()
    dep.metadata.name = name
    dep.spec.replicas = replicas
    dep.status.ready_replicas = replicas
    dep.status.available_replicas = replicas
    dep.to_dict.return_value = {
        "metadata": {"name": name},
        "spec": {"replicas": replicas},
    }
    return dep


def make_unready_deployment(name: str = "payment-service", replicas: int = 1) -> MagicMock:
    """Mock an unready Kubernetes deployment (0 ready replicas)."""
    dep = MagicMock()
    dep.metadata.name = name
    dep.spec.replicas = replicas
    dep.status.ready_replicas = 0
    dep.status.available_replicas = 0
    dep.to_dict.return_value = {
        "metadata": {"name": name},
        "spec": {"replicas": replicas},
    }
    return dep


def make_mock_ingress(name: str = "payment-service-canary", weight: str = "10") -> MagicMock:
    """Mock a Kubernetes Ingress with canary annotations."""
    ing = MagicMock()
    ing.metadata.name = name
    ing.metadata.annotations = {
        "nginx.ingress.kubernetes.io/canary": "true",
        "nginx.ingress.kubernetes.io/canary-weight": weight,
    }
    ing.to_dict.return_value = {
        "metadata": {
            "name": name,
            "annotations": ing.metadata.annotations,
        }
    }
    return ing


def make_executor(rollback_store: InMemoryRollbackStateStore, allow_live: bool = True) -> KubernetesExecutor:
    """Instantiate a test KubernetesExecutor with mocked client APIs."""
    with patch("jarvis.execution.kubernetes_executor.config.load_kube_config"):
        executor = KubernetesExecutor(
            rollback_state_store=rollback_store,
            allow_live_canary_actuation=allow_live,
        )
    executor._apps_api = MagicMock()
    executor._core_api = MagicMock()
    executor._networking_api = MagicMock()
    executor._api_client = MagicMock()
    executor._api_client.sanitize_for_serialization.side_effect = lambda x: x
    return executor


# ---------------------------------------------------------------------------
# 1. DeployCanaryAction Tests
# ---------------------------------------------------------------------------

def test_deploy_canary_happy_path_new_deployment(rollback_store, user_id):
    """Test deploying a new shadow canary deployment when primary workload exists."""
    executor = make_executor(rollback_store)

    primary_dep = make_ready_deployment("payment-service", 2)
    canary_ready = make_ready_deployment("payment-service-canary", 1)

    # Primary exists; canary 404 initially, then ready on readiness poll
    executor._apps_api.read_namespaced_deployment.side_effect = [
        primary_dep,
        ApiException(status=404, reason="Not Found"),
        canary_ready,
    ]

    action = DeployCanaryAction(
        action_id="act-c-01",
        tenant_id="tenant-1",
        task_id="tsk-01",
        idempotency_key="key-01",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        image_repository="payment-service",
        image_tag="v2.0.0",
        replicas=1,
        requested_by=user_id,
    )

    result = executor.execute(action)

    assert result.status == ExecutionStatus.SUCCEEDED
    assert "Canary deployment 'payment-service-canary' created successfully" in result.message
    assert "Deployment is ready" in result.message

    executor._apps_api.create_namespaced_deployment.assert_called_once()
    executor._apps_api.patch_namespaced_deployment.assert_not_called()

    # Verify RollbackState preserves primary snapshot and records canary_existed=False
    snapshot = rollback_store.get("tsk-01:act-c-01:tenant-1:rollback-state", tenant_id="tenant-1")
    assert snapshot is not None
    assert snapshot.workload_existed is True
    assert snapshot.canary_existed is False
    assert snapshot.canary_deployment is None
    assert snapshot.deployment["metadata"]["name"] == "payment-service"


def test_deploy_canary_happy_path_patch_existing(rollback_store, user_id):
    """Test updating an existing shadow canary deployment."""
    executor = make_executor(rollback_store)

    primary_dep = make_ready_deployment("payment-service", 2)
    existing_canary = make_ready_deployment("payment-service-canary", 1)
    canary_ready = make_ready_deployment("payment-service-canary", 1)

    executor._apps_api.read_namespaced_deployment.side_effect = [
        primary_dep,
        existing_canary,
        canary_ready,
    ]

    action = DeployCanaryAction(
        action_id="act-c-02",
        tenant_id="tenant-1",
        task_id="tsk-02",
        idempotency_key="key-02",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        image_repository="payment-service",
        image_tag="v2.1.0",
        replicas=1,
        requested_by=user_id,
    )

    result = executor.execute(action)

    assert result.status == ExecutionStatus.SUCCEEDED
    assert "Canary deployment 'payment-service-canary' updated successfully" in result.message

    executor._apps_api.patch_namespaced_deployment.assert_called_once()
    executor._apps_api.create_namespaced_deployment.assert_not_called()

    snapshot = rollback_store.get("tsk-02:act-c-02:tenant-1:rollback-state", tenant_id="tenant-1")
    assert snapshot.canary_existed is True
    assert snapshot.canary_deployment["metadata"]["name"] == "payment-service-canary"


def test_deploy_canary_fails_when_primary_missing(rollback_store, user_id):
    """Deploying a canary fails closed if the primary stable workload does not exist."""
    executor = make_executor(rollback_store)

    executor._apps_api.read_namespaced_deployment.side_effect = ApiException(status=404, reason="Not Found")

    action = DeployCanaryAction(
        action_id="act-c-03",
        tenant_id="tenant-1",
        task_id="tsk-03",
        idempotency_key="key-03",
        cluster="minikube",
        namespace="development",
        workload_name="missing-service",
        canary_workload_name="missing-service-canary",
        image_repository="payment-service",
        image_tag="v2.0.0",
        replicas=1,
        requested_by=user_id,
    )

    result = executor.execute(action)

    assert result.status == ExecutionStatus.FAILED
    assert "primary workload 'missing-service' does not exist" in result.message
    executor._apps_api.create_namespaced_deployment.assert_not_called()


def test_deploy_canary_readiness_timeout(rollback_store, user_id):
    """Deploying canary fails with timed_out=True if pods do not become ready."""
    executor = make_executor(rollback_store)
    executor.READINESS_TIMEOUT_SECONDS = 0.05
    executor.READINESS_POLL_SECONDS = 0.01

    primary_dep = make_ready_deployment("payment-service", 1)
    unready_canary = make_unready_deployment("payment-service-canary", 1)

    # Primary exists, canary is unready on all subsequent polls
    call_count = 0
    def mock_read(name, namespace):
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return primary_dep
        if call_count == 2:
            raise ApiException(status=404, reason="Not Found")
        return unready_canary

    executor._apps_api.read_namespaced_deployment.side_effect = mock_read


    action = DeployCanaryAction(
        action_id="act-c-04",
        tenant_id="tenant-1",
        task_id="tsk-04",
        idempotency_key="key-04",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        image_repository="payment-service",
        image_tag="v2.0.0",
        replicas=1,
        requested_by=user_id,
    )

    result = executor.execute(action)

    assert result.status == ExecutionStatus.FAILED
    assert result.timed_out is True
    assert "readiness timed out" in result.message


# ---------------------------------------------------------------------------
# 2. ConfigureTrafficRoutingAction Tests
# ---------------------------------------------------------------------------

def test_configure_traffic_routing_happy_path(rollback_store, user_id):
    """Test configuring weighted traffic routing via Ingress annotations."""
    executor = make_executor(rollback_store)

    primary_dep = make_ready_deployment("payment-service", 2)
    canary_dep = make_ready_deployment("payment-service-canary", 1)
    verified_ing = make_mock_ingress("payment-service-canary", "25")

    executor._apps_api.read_namespaced_deployment.side_effect = [
        primary_dep,
        canary_dep,
    ]
    executor._networking_api.read_namespaced_ingress.side_effect = [
        ApiException(status=404, reason="Not Found"),  # Ingress does not exist yet
        verified_ing,  # Verification read-back
    ]

    action = ConfigureTrafficRoutingAction(
        action_id="act-r-01",
        tenant_id="tenant-1",
        task_id="tsk-r1",
        idempotency_key="key-r1",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        target_weight=25.0,
        routing_provider="NginxIngressCanaryAdapter",
        requested_by=user_id,
    )

    result = executor.execute(action)

    assert result.status == ExecutionStatus.SUCCEEDED
    assert "weight 25.0%" in result.message
    assert "annotations verified on data plane" in result.message

    executor._networking_api.create_namespaced_ingress.assert_called_once()
    snapshot = rollback_store.get("tsk-r1:act-r-01:tenant-1:rollback-state", tenant_id="tenant-1")
    assert snapshot.routing_existed is False
    assert snapshot.target_weight == 25.0


def test_configure_traffic_routing_reset_to_zero(rollback_store, user_id):
    """Routing 0% weight deletes the companion canary Ingress."""
    executor = make_executor(rollback_store)

    primary_dep = make_ready_deployment("payment-service", 2)
    existing_ing = make_mock_ingress("payment-service-canary", "25")

    executor._apps_api.read_namespaced_deployment.return_value = primary_dep
    executor._networking_api.read_namespaced_ingress.return_value = existing_ing

    action = ConfigureTrafficRoutingAction(
        action_id="act-r-02",
        tenant_id="tenant-1",
        task_id="tsk-r2",
        idempotency_key="key-r2",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        target_weight=0.0,
        routing_provider="NginxIngressCanaryAdapter",
        requested_by=user_id,
    )

    result = executor.execute(action)

    assert result.status == ExecutionStatus.SUCCEEDED
    assert "Traffic routing reset to 0% canary" in result.message
    executor._networking_api.delete_namespaced_ingress.assert_called_once_with(
        name="payment-service-canary",
        namespace="development",
    )


def test_configure_traffic_routing_fails_when_canary_unready(rollback_store, user_id):
    """Routing traffic to an unready canary deployment fails closed."""
    executor = make_executor(rollback_store)

    primary_dep = make_ready_deployment("payment-service", 2)
    unready_canary = make_unready_deployment("payment-service-canary", 1)

    executor._apps_api.read_namespaced_deployment.side_effect = [
        primary_dep,
        unready_canary,
    ]

    action = ConfigureTrafficRoutingAction(
        action_id="act-r-03",
        tenant_id="tenant-1",
        task_id="tsk-r3",
        idempotency_key="key-r3",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        target_weight=50.0,
        routing_provider="NginxIngressCanaryAdapter",
        requested_by=user_id,
    )

    result = executor.execute(action)

    assert result.status == ExecutionStatus.FAILED
    assert "has 0 ready replicas" in result.message
    executor._networking_api.create_namespaced_ingress.assert_not_called()


def test_configure_traffic_routing_annotation_mismatch_fails(rollback_store, user_id):
    """Postcondition verification failure when applied Ingress annotation differs from requested weight."""
    executor = make_executor(rollback_store)

    primary_dep = make_ready_deployment("payment-service", 2)
    canary_dep = make_ready_deployment("payment-service-canary", 1)
    drifted_ing = make_mock_ingress("payment-service-canary", "10")  # Drifted annotation: expected 50, found 10

    executor._apps_api.read_namespaced_deployment.side_effect = [
        primary_dep,
        canary_dep,
    ]
    executor._networking_api.read_namespaced_ingress.side_effect = [
        ApiException(status=404, reason="Not Found"),
        drifted_ing,
    ]

    action = ConfigureTrafficRoutingAction(
        action_id="act-r-04",
        tenant_id="tenant-1",
        task_id="tsk-r4",
        idempotency_key="key-r4",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        target_weight=50.0,
        routing_provider="NginxIngressCanaryAdapter",
        requested_by=user_id,
    )

    result = executor.execute(action)

    assert result.status == ExecutionStatus.FAILED
    assert "Routing verification failed: expected canary-weight '50', found '10'" in result.message


# ---------------------------------------------------------------------------
# 3. PromoteCanaryAction Tests
# ---------------------------------------------------------------------------

def test_promote_canary_happy_path_with_prune(rollback_store, user_id):
    """Promoting canary patches primary, waits for readiness, resets Ingress, and prunes canary."""
    executor = make_executor(rollback_store)

    primary_dep = make_ready_deployment("payment-service", 2)
    promoted_ready = make_ready_deployment("payment-service", 2)

    executor._apps_api.read_namespaced_deployment.side_effect = [
        primary_dep,      # Pre-promotion check
        promoted_ready,   # Readiness check after patch
    ]

    action = PromoteCanaryAction(
        action_id="act-p-01",
        tenant_id="tenant-1",
        task_id="tsk-p1",
        idempotency_key="key-p1",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        target_image_repository="payment-service",
        target_image_tag="v2.0.0",
        prune_canary=True,
        requested_by=user_id,
    )

    result = executor.execute(action)

    assert result.status == ExecutionStatus.SUCCEEDED
    assert "Canary successfully promoted" in result.message
    assert "Canary pruned: True" in result.message

    # Patch primary deployment
    executor._apps_api.patch_namespaced_deployment.assert_called_once()
    # Ingress removed
    executor._networking_api.delete_namespaced_ingress.assert_called_once_with(
        name="payment-service-canary",
        namespace="development",
    )
    # Canary deployment pruned
    executor._apps_api.delete_namespaced_deployment.assert_called_once_with(
        name="payment-service-canary",
        namespace="development",
    )

    # Rollback snapshot of pre-promotion primary is saved
    snapshot = rollback_store.get("tsk-p1:act-p-01:tenant-1:rollback-state", tenant_id="tenant-1")
    assert snapshot is not None
    assert snapshot.deployment["metadata"]["name"] == "payment-service"


def test_promote_canary_readiness_timeout_preserves_canary(rollback_store, user_id):
    """If primary rolling update times out, canary is NOT pruned and rollback snapshot is preserved."""
    executor = make_executor(rollback_store)
    executor.READINESS_TIMEOUT_SECONDS = 0.05
    executor.READINESS_POLL_SECONDS = 0.01

    primary_dep = make_ready_deployment("payment-service", 2)
    unready_dep = make_unready_deployment("payment-service", 2)

    call_count = 0
    def mock_read(name, namespace):
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return primary_dep
        return unready_dep

    executor._apps_api.read_namespaced_deployment.side_effect = mock_read


    action = PromoteCanaryAction(
        action_id="act-p-02",
        tenant_id="tenant-1",
        task_id="tsk-p2",
        idempotency_key="key-p2",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        target_image_repository="payment-service",
        target_image_tag="v2.0.0",
        prune_canary=True,
        requested_by=user_id,
    )

    result = executor.execute(action)

    assert result.status == ExecutionStatus.FAILED
    assert result.timed_out is True
    assert "Canary was preserved. Rollback snapshot available" in result.message

    # Canary was NOT deleted
    executor._apps_api.delete_namespaced_deployment.assert_not_called()
    # Ingress was NOT deleted
    executor._networking_api.delete_namespaced_ingress.assert_not_called()


# ---------------------------------------------------------------------------
# 4. AbortCanaryAction Tests
# ---------------------------------------------------------------------------

def test_abort_canary_happy_path(rollback_store, user_id):
    """Aborting canary cuts routing, tears down canary deployment, and verifies primary health."""
    executor = make_executor(rollback_store)

    primary_healthy = make_ready_deployment("payment-service", 2)
    executor._apps_api.read_namespaced_deployment.return_value = primary_healthy

    action = AbortCanaryAction(
        action_id="act-a-01",
        tenant_id="tenant-1",
        task_id="tsk-a1",
        idempotency_key="key-a1",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        reason="P95 latency breach (+48%)",
        reset_routing_to_baseline=True,
        delete_canary_workload=True,
        requested_by=user_id,
    )

    result = executor.execute(action)

    assert result.status == ExecutionStatus.SUCCEEDED
    assert "Canary workload 'payment-service-canary' aborted successfully" in result.message
    assert "stable primary 'payment-service' verified healthy" in result.message

    # Ingress removed
    executor._networking_api.delete_namespaced_ingress.assert_called_once_with(
        name="payment-service-canary",
        namespace="development",
    )
    # Canary deployment deleted
    executor._apps_api.delete_namespaced_deployment.assert_called_once_with(
        name="payment-service-canary",
        namespace="development",
    )


def test_abort_canary_degraded_baseline_requires_intervention(rollback_store, user_id):
    """If primary baseline workload is degraded after abort, returns FAILED with intervention required."""
    executor = make_executor(rollback_store)

    primary_degraded = make_unready_deployment("payment-service", 2)
    executor._apps_api.read_namespaced_deployment.return_value = primary_degraded

    action = AbortCanaryAction(
        action_id="act-a-02",
        tenant_id="tenant-1",
        task_id="tsk-a2",
        idempotency_key="key-a2",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        reason="Elevated 5xx errors",
        reset_routing_to_baseline=True,
        delete_canary_workload=True,
        requested_by=user_id,
    )

    result = executor.execute(action)

    assert result.status == ExecutionStatus.FAILED
    assert "stable baseline workload 'payment-service' is degraded" in result.message
    assert "Manual operator intervention required" in result.message


# ---------------------------------------------------------------------------
# 5. Default-Deny Live Actuation Safety Gate Tests
# ---------------------------------------------------------------------------

def test_default_deny_live_canary_gate_blocks_execution(rollback_store, user_id):
    """When allow_live_canary_actuation is False, canary actions fail closed on non-mock clients."""
    executor = make_executor(rollback_store, allow_live=False)
    # Enforce gate on mock to test the gate logic explicitly
    executor._enforce_gate_on_mocks = True

    action = DeployCanaryAction(
        action_id="act-gate-01",
        tenant_id="tenant-1",
        task_id="tsk-g1",
        idempotency_key="key-g1",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        image_repository="payment-service",
        image_tag="v2.0.0",
        replicas=1,
        requested_by=user_id,
    )

    result = executor.execute(action)

    assert result.status == ExecutionStatus.FAILED
    assert "blocked by default-deny safety gate (M8 Phase 1 boundary)" in result.message
    executor._apps_api.create_namespaced_deployment.assert_not_called()


# ---------------------------------------------------------------------------
# 6. ExecutionController Governed Integration Tests
# ---------------------------------------------------------------------------

def test_execution_controller_canary_e2e_governed_dispatch(rollback_store, user_id):
    """Verify ExecutionController dispatches DeployCanaryAction through KubernetesExecutor."""
    executor = make_executor(rollback_store)
    primary_dep = make_ready_deployment("payment-service", 2)
    canary_ready = make_ready_deployment("payment-service-canary", 1)

    executor._apps_api.read_namespaced_deployment.side_effect = [
        primary_dep,
        ApiException(status=404, reason="Not Found"),
        canary_ready,
    ]

    task_repo = MagicMock()
    task = Task(task_id="tsk-ctrl-01", tenant_id="tenant-1", user_id="u1")
    task.state = TaskState.EXECUTING
    task_repo.get.return_value = task

    idempotency_store = MagicMock()
    idempotency_store.get.return_value = None

    controller = ExecutionController(
        executor=executor,
        idempotency_store=idempotency_store,
        task_repository=task_repo,
    )

    action = DeployCanaryAction(
        action_id="act-ctrl-01",
        tenant_id="tenant-1",
        task_id="tsk-ctrl-01",
        idempotency_key="key-ctrl-01",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        image_repository="payment-service",
        image_tag="v2.0.0",
        replicas=1,
        requested_by=user_id,
    )

    req = ExecutionRequest(
        action=action,
        task_id="tsk-ctrl-01",
        tenant_id="tenant-1",
        policy_decision=PolicyDecision(
            decision=PolicyDecisionType.ALLOW,
            reasons=["Governed test allow"],
            policy="allow_all",
        ),
    )

    result = controller.execute(req)

    assert result.status == ExecutionStatus.SUCCEEDED
    assert "Canary deployment 'payment-service-canary' created successfully" in result.message
    idempotency_store.save.assert_called_once()


def test_unsupported_action_type_returns_failed(rollback_store):
    """Passing an unsupported action returns FAILED."""
    executor = make_executor(rollback_store)
    mock_action = MagicMock()
    mock_action.task_id = "tsk-unsup"
    mock_action.action_id = "act-unsup"

    result = executor.execute(mock_action)

    assert result.status == ExecutionStatus.FAILED
    assert "Unsupported action type" in result.message


def test_canary_conflict_is_marked_retryable(rollback_store, user_id):
    """Kubernetes HTTP 409 Conflict marks ExecutionResult as retryable=True."""
    executor = make_executor(rollback_store)
    primary_dep = make_ready_deployment("payment-service", 1)

    # 409 Conflict on create
    executor._apps_api.read_namespaced_deployment.side_effect = [
        primary_dep,
        ApiException(status=404, reason="Not Found"),
    ]
    executor._apps_api.create_namespaced_deployment.side_effect = ApiException(
        status=409,
        reason="Conflict",
    )

    action = DeployCanaryAction(
        action_id="act-c-409",
        tenant_id="tenant-1",
        task_id="tsk-409",
        idempotency_key="key-409",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        image_repository="payment-service",
        image_tag="v2.0.0",
        replicas=1,
        requested_by=user_id,
    )

    result = executor.execute(action)

    assert result.status == ExecutionStatus.FAILED
    assert result.retryable is True
    assert "Kubernetes API error (409): Conflict" in result.message


def test_promote_canary_prune_false_preserves_canary(rollback_store, user_id):
    """Promoting canary with prune_canary=False keeps the canary deployment active."""
    executor = make_executor(rollback_store)

    primary_dep = make_ready_deployment("payment-service", 2)
    promoted_ready = make_ready_deployment("payment-service", 2)

    executor._apps_api.read_namespaced_deployment.side_effect = [
        primary_dep,
        promoted_ready,
    ]

    action = PromoteCanaryAction(
        action_id="act-p-noprune",
        tenant_id="tenant-1",
        task_id="tsk-p-noprune",
        idempotency_key="key-p-noprune",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        target_image_repository="payment-service",
        target_image_tag="v2.0.0",
        prune_canary=False,
        requested_by=user_id,
    )

    result = executor.execute(action)

    assert result.status == ExecutionStatus.SUCCEEDED
    assert "Canary pruned: False" in result.message
    executor._apps_api.delete_namespaced_deployment.assert_not_called()


def test_abort_canary_smooth_when_ingress_not_found(rollback_store, user_id):
    """Aborting canary succeeds cleanly even if companion Ingress is already absent (404)."""
    executor = make_executor(rollback_store)

    primary_healthy = make_ready_deployment("payment-service", 2)
    executor._apps_api.read_namespaced_deployment.return_value = primary_healthy
    executor._networking_api.delete_namespaced_ingress.side_effect = ApiException(status=404, reason="Not Found")

    action = AbortCanaryAction(
        action_id="act-a-smooth",
        tenant_id="tenant-1",
        task_id="tsk-a-smooth",
        idempotency_key="key-a-smooth",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        reason="Manual operator abort",
        reset_routing_to_baseline=True,
        delete_canary_workload=True,
        requested_by=user_id,
    )

    result = executor.execute(action)

    assert result.status == ExecutionStatus.SUCCEEDED
    assert "Canary workload 'payment-service-canary' aborted successfully" in result.message


def test_rollback_state_preserves_primary_and_canary_snapshots(rollback_store, user_id):
    """Verify RollbackState captures both primary and canary snapshots independently."""
    state = RollbackState(
        state_ref="tsk-test:act-test:tenant-1:rollback-state",
        workload_existed=True,
        deployment={"metadata": {"name": "payment-service", "version": "1.0"}},
        canary_existed=True,
        canary_deployment={"metadata": {"name": "payment-service-canary", "version": "2.0"}},
        routing_existed=True,
        ingress={"metadata": {"name": "payment-service-canary"}},
        target_weight=25.0,
    )
    rollback_store.save(state, tenant_id="tenant-1")

    retrieved = rollback_store.get("tsk-test:act-test:tenant-1:rollback-state", tenant_id="tenant-1")
    assert retrieved is not None
    assert retrieved.deployment["metadata"]["name"] == "payment-service"
    assert retrieved.canary_deployment["metadata"]["name"] == "payment-service-canary"
    assert retrieved.routing_existed is True
    assert retrieved.target_weight == 25.0
    # Confirm primary deployment is NOT overwritten by canary state
    assert retrieved.deployment != retrieved.canary_deployment


# ---------------------------------------------------------------------------
# M8 Phase 2 — Routing Recovery & Failure Scenarios
# ---------------------------------------------------------------------------

def test_configure_traffic_routing_fails_when_canary_service_missing(rollback_store, user_id):
    """Routing fails closed if the canary Service backend does not exist."""
    executor = make_executor(rollback_store)

    primary_dep = make_ready_deployment("payment-service", 2)
    canary_dep = make_ready_deployment("payment-service-canary", 1)

    executor._apps_api.read_namespaced_deployment.side_effect = [
        primary_dep,
        canary_dep,
    ]
    # Canary Service returns 404 Not Found
    executor._core_api.read_namespaced_service.side_effect = ApiException(status=404, reason="Not Found")

    action = ConfigureTrafficRoutingAction(
        action_id="act-r-svc-fail",
        tenant_id="tenant-1",
        task_id="tsk-svc-fail",
        idempotency_key="key-svc-fail",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        target_weight=25.0,
        routing_provider="NginxIngressCanaryAdapter",
        requested_by=user_id,
    )

    result = executor.execute(action)

    assert result.status == ExecutionStatus.FAILED
    assert "Canary Service 'payment-service-canary' not found" in result.message
    executor._networking_api.create_namespaced_ingress.assert_not_called()


def test_configure_traffic_routing_with_explicit_host_and_port(rollback_store, user_id):
    """Verify ingress creation with explicit host and backend port."""
    executor = make_executor(rollback_store)

    primary_dep = make_ready_deployment("payment-service", 2)
    canary_dep = make_ready_deployment("payment-service-canary", 1)
    verified_ing = make_mock_ingress("payment-service-canary", "30")

    executor._apps_api.read_namespaced_deployment.side_effect = [
        primary_dep,
        canary_dep,
    ]
    executor._networking_api.read_namespaced_ingress.side_effect = [
        ApiException(status=404, reason="Not Found"),  # companion ingress does not exist yet
        verified_ing,  # postcondition readback
    ]

    action = ConfigureTrafficRoutingAction(
        action_id="act-r-host-port",
        tenant_id="tenant-1",
        task_id="tsk-host-port",
        idempotency_key="key-host-port",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        target_weight=30.0,
        routing_provider="NginxIngressCanaryAdapter",
        ingress_host="canary.payment.dev.local",
        service_port=8080,
        requested_by=user_id,
    )

    result = executor.execute(action)

    assert result.status == ExecutionStatus.SUCCEEDED
    executor._networking_api.create_namespaced_ingress.assert_called_once()
    created_ing = executor._networking_api.create_namespaced_ingress.call_args[1]["body"]
    assert created_ing.spec.rules[0].host == "canary.payment.dev.local"
    assert created_ing.spec.rules[0].http.paths[0].backend.service.port.number == 8080


def test_configure_traffic_routing_conflict_marked_retryable(rollback_store, user_id):
    """Kubernetes API 409 Conflict during Ingress creation returns retryable=True."""
    executor = make_executor(rollback_store)

    primary_dep = make_ready_deployment("payment-service", 2)
    canary_dep = make_ready_deployment("payment-service-canary", 1)

    executor._apps_api.read_namespaced_deployment.side_effect = [
        primary_dep,
        canary_dep,
    ]
    executor._networking_api.read_namespaced_ingress.side_effect = ApiException(status=404, reason="Not Found")
    executor._networking_api.create_namespaced_ingress.side_effect = ApiException(
        status=409, reason="Conflict: Operation cannot be fulfilled"
    )

    action = ConfigureTrafficRoutingAction(
        action_id="act-r-conflict",
        tenant_id="tenant-1",
        task_id="tsk-conflict",
        idempotency_key="key-conflict",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        target_weight=20.0,
        routing_provider="NginxIngressCanaryAdapter",
        requested_by=user_id,
    )

    result = executor.execute(action)

    assert result.status == ExecutionStatus.FAILED
    assert result.retryable is True
    assert "Conflict" in result.message


def test_routing_rollback_restores_previous_ingress_configuration(rollback_store, user_id):
    """Rollback restores the previous companion Ingress when routing_existed was True."""
    executor = make_executor(rollback_store)

    previous_ingress = {
        "metadata": {
            "name": "payment-service-canary",
            "annotations": {
                "nginx.ingress.kubernetes.io/canary": "true",
                "nginx.ingress.kubernetes.io/canary-weight": "10",
            },
        }
    }

    state = RollbackState(
        state_ref="tsk-r-roll:act-r-roll:tenant-1:rollback-state",
        workload_existed=True,
        deployment=None,  # routing rollback
        routing_existed=True,
        ingress=previous_ingress,
        target_weight=25.0,
    )
    rollback_store.save(state, tenant_id="tenant-1")

    rollback_action = RollbackAction(
        action_id="act-rollback-r1",
        tenant_id="tenant-1",
        task_id="tsk-r-roll",
        idempotency_key="key-roll-1",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        rollback_state_ref="tsk-r-roll:act-r-roll:tenant-1:rollback-state",
        source_action_id="act-r-roll",
        requested_by=user_id,
    )

    result = executor.execute(rollback_action)

    assert result.status == ExecutionStatus.SUCCEEDED
    assert "Canary Ingress 'payment-service-canary' restored to previous configuration" in result.message
    executor._networking_api.replace_namespaced_ingress.assert_called_once()


def test_routing_rollback_deletes_canary_ingress_when_previously_absent(rollback_store, user_id):
    """Rollback deletes the canary Ingress when routing did not exist previously."""
    executor = make_executor(rollback_store)

    state = RollbackState(
        state_ref="tsk-r-roll2:act-r-roll2:tenant-1:rollback-state",
        workload_existed=True,
        deployment=None,
        routing_existed=False,
        ingress=None,
        target_weight=25.0,
    )
    rollback_store.save(state, tenant_id="tenant-1")

    rollback_action = RollbackAction(
        action_id="act-rollback-r2",
        tenant_id="tenant-1",
        task_id="tsk-r-roll2",
        idempotency_key="key-roll-2",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        rollback_state_ref="tsk-r-roll2:act-r-roll2:tenant-1:rollback-state",
        source_action_id="act-r-roll2",
        requested_by=user_id,
    )

    result = executor.execute(rollback_action)

    assert result.status == ExecutionStatus.SUCCEEDED
    assert "Canary Ingress 'payment-service-canary' deleted (restored to baseline)" in result.message
    executor._networking_api.delete_namespaced_ingress.assert_called_once_with(
        name="payment-service-canary",
        namespace="development",
    )


def test_routing_rollback_failure_produces_explicit_failed_status(rollback_store, user_id):
    """Rollback failure produces an explicit FAILED status and error message."""
    executor = make_executor(rollback_store)

    state = RollbackState(
        state_ref="tsk-r-fail:act-r-fail:tenant-1:rollback-state",
        workload_existed=True,
        deployment=None,
        routing_existed=False,
        ingress=None,
        target_weight=25.0,
    )
    rollback_store.save(state, tenant_id="tenant-1")

    # API returns 500 Internal Server Error during deletion
    executor._networking_api.delete_namespaced_ingress.side_effect = ApiException(
        status=500, reason="Internal Server Error"
    )

    rollback_action = RollbackAction(
        action_id="act-rollback-rfail",
        tenant_id="tenant-1",
        task_id="tsk-r-fail",
        idempotency_key="key-roll-fail",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        rollback_state_ref="tsk-r-fail:act-r-fail:tenant-1:rollback-state",
        source_action_id="act-r-fail",
        requested_by=user_id,
    )

    result = executor.execute(rollback_action)

    assert result.status == ExecutionStatus.FAILED
    assert "Kubernetes routing rollback API error (500)" in result.message


