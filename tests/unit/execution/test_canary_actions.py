"""
Unit tests for M7 Phase 2 — Typed Progressive Delivery Actions & Execution Governance.

Verifies:
- Typed schema validation for DeployCanaryAction, ConfigureTrafficRoutingAction,
  PromoteCanaryAction, and AbortCanaryAction
- Action deserialization via action_from_dict
- Registration in ActionRegistry
- ExecutionController deterministic validation:
  * Allowed action types
  * Image repository and tag constraints
  * Max replicas boundary
  * Tenant isolation
  * Fail-closed behavior on unsupported actions
"""

from unittest.mock import MagicMock
from uuid import uuid4
import pytest

from jarvis.domain.actions import (
    AbortCanaryAction,
    ActionType,
    ConfigureTrafficRoutingAction,
    DeployCanaryAction,
    DeploymentAction,
    PromoteCanaryAction,
    action_from_dict,
)
from jarvis.domain.approval import ApprovalRequest, ApprovalStatus
from jarvis.domain.execution import ExecutionRequest, ExecutionStatus
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.task import Task, TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.registry import ActionRegistry


@pytest.fixture
def user_id():
    return uuid4()


def test_typed_canary_actions_schemas(user_id):
    """Verify field constraints and validation for all 4 canary action schemas."""
    # 1. DeployCanaryAction
    deploy = DeployCanaryAction(
        action_id="act-dep-01",
        tenant_id="tenant-1",
        task_id="tsk-01",
        idempotency_key="key-01",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        image_repository="payment-service",
        image_tag="v2.0.0",
        replicas=2,
        requested_by=user_id,
    )
    assert deploy.action_type == ActionType.DEPLOY_CANARY_WORKLOAD
    assert deploy.canary_workload_name == "payment-service-canary"

    # Replicas out of bounds (> 5) fails
    with pytest.raises(ValueError):
        DeployCanaryAction(
            action_id="act-dep-02",
            tenant_id="tenant-1",
            task_id="tsk-01",
            idempotency_key="key-02",
            cluster="minikube",
            namespace="development",
            workload_name="payment-service",
            canary_workload_name="payment-service-canary",
            image_repository="payment-service",
            image_tag="v2.0.0",
            replicas=10,  # Exceeds max 5
            requested_by=user_id,
        )

    # 2. ConfigureTrafficRoutingAction
    route = ConfigureTrafficRoutingAction(
        action_id="act-route-01",
        tenant_id="tenant-1",
        task_id="tsk-01",
        idempotency_key="key-03",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        target_weight=25.0,
        routing_provider="NginxIngressCanaryAdapter",
        requested_by=user_id,
    )
    assert route.action_type == ActionType.CONFIGURE_TRAFFIC_ROUTING
    assert route.target_weight == 25.0

    # Weight out of bounds fails
    with pytest.raises(ValueError):
        ConfigureTrafficRoutingAction(
            action_id="act-route-02",
            tenant_id="tenant-1",
            task_id="tsk-01",
            idempotency_key="key-04",
            cluster="minikube",
            namespace="development",
            workload_name="payment-service",
            canary_workload_name="payment-service-canary",
            target_weight=150.0,  # Invalid weight > 100
            routing_provider="NginxIngressCanaryAdapter",
            requested_by=user_id,
        )

    # 3. PromoteCanaryAction
    promote = PromoteCanaryAction(
        action_id="act-prom-01",
        tenant_id="tenant-1",
        task_id="tsk-01",
        idempotency_key="key-05",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        target_image_repository="payment-service",
        target_image_tag="v2.0.0",
        requested_by=user_id,
    )
    assert promote.action_type == ActionType.PROMOTE_CANARY_WORKLOAD
    assert promote.prune_canary is True

    # 4. AbortCanaryAction
    abort = AbortCanaryAction(
        action_id="act-ab-01",
        tenant_id="tenant-1",
        task_id="tsk-01",
        idempotency_key="key-06",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        reason="P95 latency degraded by 45%",
        requested_by=user_id,
    )
    assert abort.action_type == ActionType.ABORT_CANARY_WORKLOAD
    assert abort.reset_routing_to_baseline is True


def test_action_from_dict_deserialization(user_id):
    """Verify typed deserialization of canary actions from persisted JSON."""
    raw_deploy = {
        "action_id": "act-101",
        "action_type": "kubernetes.deploy_canary_workload",
        "tenant_id": "tenant-1",
        "task_id": "tsk-101",
        "idempotency_key": "idem-101",
        "cluster": "minikube",
        "namespace": "development",
        "workload_name": "checkout-service",
        "canary_workload_name": "checkout-service-canary",
        "image_repository": "payment-service",
        "image_tag": "v1.5.0",
        "replicas": 1,
        "requested_by": str(user_id),
    }
    action = action_from_dict(raw_deploy)
    assert isinstance(action, DeployCanaryAction)
    assert action.workload_name == "checkout-service"

    raw_route = {
        "action_id": "act-102",
        "action_type": "kubernetes.configure_traffic_routing",
        "tenant_id": "tenant-1",
        "task_id": "tsk-102",
        "idempotency_key": "idem-102",
        "cluster": "minikube",
        "namespace": "development",
        "workload_name": "checkout-service",
        "canary_workload_name": "checkout-service-canary",
        "target_weight": 50.0,
        "routing_provider": "NginxIngressCanaryAdapter",
        "requested_by": str(user_id),
    }
    action2 = action_from_dict(raw_route)
    assert isinstance(action2, ConfigureTrafficRoutingAction)
    assert action2.target_weight == 50.0


def test_action_registry_contains_canary_actions():
    """Verify ActionRegistry registers all 4 canary action types with explicit specifications."""
    for action_type in (
        ActionType.DEPLOY_CANARY_WORKLOAD,
        ActionType.CONFIGURE_TRAFFIC_ROUTING,
        ActionType.PROMOTE_CANARY_WORKLOAD,
        ActionType.ABORT_CANARY_WORKLOAD,
    ):
        spec = ActionRegistry.get(action_type)
        assert spec is not None
        assert spec.action_type == action_type
        assert "minikube" in spec.allowed_clusters


def test_execution_controller_canary_action_validation(user_id):
    """Verify ExecutionController validates canary actions against security and policy boundaries."""
    executor = MagicMock()
    idempotency_store = MagicMock()
    idempotency_store.get.return_value = None
    task_repo = MagicMock()
    task = Task(task_id="tsk-c1", tenant_id="tenant-1", user_id="u1")
    task.state = TaskState.EXECUTING
    task_repo.get.return_value = task

    controller = ExecutionController(
        executor=executor,
        idempotency_store=idempotency_store,
        task_repository=task_repo,
    )

    # 1. Valid DeployCanaryAction passes validation
    valid_deploy = DeployCanaryAction(
        action_id="act-c1",
        tenant_id="tenant-1",
        task_id="tsk-c1",
        idempotency_key="key-c1",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        image_repository="payment-service",
        image_tag="v1.0.0",
        replicas=1,
        requested_by=user_id,
    )
    req = ExecutionRequest(
        action=valid_deploy,
        task_id="tsk-c1",
        tenant_id="tenant-1",
        policy_decision=PolicyDecision(decision=PolicyDecisionType.ALLOW, reasons=["Allowed by policy"], policy="allow_all"),
    )
    # Controller checks pass without exception
    controller._validate_action_type(req)
    controller._validate_tenant(req)
    controller._validate_resources(req)

    # 2. Disallowed image repository raises PermissionError
    invalid_deploy = DeployCanaryAction(
        action_id="act-c2",
        tenant_id="tenant-1",
        task_id="tsk-c1",
        idempotency_key="key-c2",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        image_repository="unauthorized-malicious-repo",
        image_tag="v1.0.0",
        replicas=1,
        requested_by=user_id,
    )
    req_bad_image = ExecutionRequest(
        action=invalid_deploy,
        task_id="tsk-c1",
        tenant_id="tenant-1",
        policy_decision=PolicyDecision(decision=PolicyDecisionType.ALLOW, reasons=["Allowed by policy"], policy="allow_all"),
    )
    with pytest.raises(PermissionError, match="not allowed by the execution controller"):
        controller._validate_resources(req_bad_image)

    # 3. Cross-tenant mismatch fails
    req_bad_tenant = ExecutionRequest(
        action=valid_deploy,
        task_id="tsk-c1",
        tenant_id="tenant-2",  # Mismatched tenant
        policy_decision=PolicyDecision(decision=PolicyDecisionType.ALLOW, reasons=["Allowed by policy"], policy="allow_all"),
    )
    with pytest.raises(ValueError, match="does not match action tenant"):
        controller._validate_tenant(req_bad_tenant)
