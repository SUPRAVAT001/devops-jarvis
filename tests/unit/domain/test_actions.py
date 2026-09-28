import pytest
from pydantic import ValidationError
from jarvis.domain.actions import DeploymentAction, SecretRef

from jarvis.domain.actions import (
    ActionType,
    DeploymentAction,
    SecretRef,
)


def test_valid_deployment_action():
    action = DeploymentAction(
            action_id="action-007",
            tenant_id="tenant-001",
            task_id="task-001",
            idempotency_key="task-001:action-007",
            cluster="minikube",
            namespace="staging",
            workload_name="payment-service",
            image_repository="payment-service",
            image_tag="2.4.1",
            replicas=3,
            requested_by="550e8400-e29b-41d4-a716-446655440000",

)
    
    assert action.action_type == ActionType.DEPLOY_WORKLOAD
    assert action.cluster == "minikube"
    assert action.namespace == "staging"
    assert action.workload_name == "payment-service"
    assert action.image_repository == "payment-service"
    assert action.image_tag == "2.4.1"
    assert action.replicas == 3
    assert action.strategy == "ROLLING"
    assert action.max_surge == 1
    assert action.max_unavailable == 0
    assert action.cpu_request is None
    assert action.cpu_limit is None
    assert action.memory_request is None
    assert action.memory_limit is None
    assert action.env_vars is None
    assert action.secret_refs is None

def test_deployment_action_rejects_zero_replicas():
    with pytest.raises(ValidationError):
        DeploymentAction(
            action_id="action-002",
            tenant_id="tenant-001",
            task_id="task-001",
            cluster="minikube",
            namespace="staging",
            workload_name="payment-service",
            image_repository="payment-service",
            image_tag="2.4.1",
            replicas=0,
        )

def test_deployment_action_requires_idempotency_key():
    with pytest.raises(ValidationError):
        DeploymentAction(

            action_id="action-003",
            tenant_id="tenant-001",
            task_id="task-001",
            cluster="minikube",
            namespace="staging",
            workload_name="payment-service",
            image_repository="payment-service",
            image_tag="2.4.1",
            replicas=1,
        )
   

def test_deployment_action_accepts_recreate_strategy():
    action = DeploymentAction(
        action_id="action-004",
        tenant_id="tenant-001",
        task_id="task-001",
        schema_version="1.0",
        idempotency_key="task-001:action-004",
        cluster="minikube",
        namespace="staging",
        workload_name="payment-service",
        image_repository="payment-service",
        image_tag="2.4.1",
        replicas=2,
        strategy="RECREATE",
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )

    assert action.strategy == "RECREATE"

def test_deployment_action_rejects_invalid_strategy():
    with pytest.raises(ValidationError):
        DeploymentAction(
            action_id="action-005",
            tenant_id="tenant-001",
            task_id="task-001",
            cluster="minikube",
            namespace="staging",
            workload_name="payment-service",
            image_repository="payment-service",
            image_tag="2.4.1",
            strategy="BLUE_GREEN",
        )

def test_deployment_action_rejects_negative_rollout_limits():
    with pytest.raises(ValidationError):
        DeploymentAction(
            action_id="action-006",
            tenant_id="tenant-001",
            task_id="task-001",
            cluster="minikube",
            namespace="staging",
            workload_name="payment-service",
            image_repository="payment-service",
            image_tag="2.4.1",
            max_surge=-1,
        )

def test_deployment_action_accepts_resource_values():
    action = DeploymentAction(
        action_id="action-007",
        tenant_id="tenant-001",
        task_id="task-001",
        cluster="minikube",
        namespace="staging",
        workload_name="payment-service",
        image_repository="payment-service",
        image_tag="2.4.1",
        cpu_request="500m",
        cpu_limit="1",
        memory_request="256Mi",
        memory_limit="1Gi",
        idempotency_key="task-001:action-007",
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )

    assert action.cpu_request == "500m"
    assert action.cpu_limit == "1"
    assert action.memory_request == "256Mi"
    assert action.memory_limit == "1Gi"

def test_deployment_action_rejects_invalid_resource_values():
    with pytest.raises(ValidationError):
        DeploymentAction(
            action_id="action-008",
            tenant_id="tenant-001",
            task_id="task-001",
            cluster="minikube",
            namespace="staging",
            workload_name="payment-service",
            image_repository="payment-service",
            image_tag="2.4.1",
            cpu_request="500Mi",
            idempotency_key="task-001:action-007",
        )

def test_deployment_action_accepts_env_vars():
    action = DeploymentAction(
        action_id="action-009",
        tenant_id="tenant-001",
        task_id="task-001",
        idempotency_key="task-001:action-009",
        cluster="minikube",
        namespace="staging",
        workload_name="payment-service",
        image_repository="payment-service",
        image_tag="2.4.1",
        env_vars={
            "APP_ENV": "staging",
            "LOG_LEVEL": "info",
        },
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )

    assert action.env_vars == {
        "APP_ENV": "staging",
        "LOG_LEVEL": "info",
    }

def test_deployment_action_rejects_too_many_env_vars():
    with pytest.raises(ValidationError):
        DeploymentAction(
            action_id="action-010",
            tenant_id="tenant-001",
            task_id="task-001",
            idempotency_key="task-001:action-010",
            cluster="minikube",
            namespace="staging",
            workload_name="payment-service",
            image_repository="payment-service",
            image_tag="2.4.1",
            env_vars={f"VAR_{i}": "value" for i in range(21)},
        )


def test_deployment_action_rejects_invalid_env_key():
    with pytest.raises(ValidationError):
        DeploymentAction(
            action_id="action-011",
            tenant_id="tenant-001",
            task_id="task-001",
            idempotency_key="task-001:action-011",
            cluster="minikube",
            namespace="staging",
            workload_name="payment-service",
            image_repository="payment-service",
            image_tag="2.4.1",
            env_vars={"APP-NAME": "payment"},
        )


def test_deployment_action_rejects_long_env_value():
    with pytest.raises(ValidationError):
        DeploymentAction(
            action_id="action-012",
            tenant_id="tenant-001",
            task_id="task-001",
            idempotency_key="task-001:action-012",
            cluster="minikube",
            namespace="staging",
            workload_name="payment-service",
            image_repository="payment-service",
            image_tag="2.4.1",
            env_vars={"APP_NAME": "x" * 1025},
        )

def test_deployment_action_accepts_secret_refs():
    action = DeploymentAction(
        action_id="action-010",
        tenant_id="tenant-001",
        task_id="task-001",
        cluster="minikube",
        namespace="staging",
        workload_name="payment-service",
        image_repository="payment-service",
        image_tag="2.4.1",
        replicas=1,
        idempotency_key="task-001:action-010",
        requested_by="550e8400-e29b-41d4-a716-446655440000",
        secret_refs=[
            SecretRef(
                name="payment-secret",
                key="DATABASE_PASSWORD",
            ),
        ],
    )

    assert action.secret_refs is not None
    assert action.secret_refs[0].name == "payment-secret"
    assert action.secret_refs[0].key == "DATABASE_PASSWORD"

def test_valid_rollback_action():
    from jarvis.domain.actions import RollbackAction

    action = RollbackAction(
        action_id="rollback-001",
        tenant_id="tenant-001",
        task_id="task-001",
        idempotency_key="task-001:rollback-001",
        cluster="minikube",
        namespace="jarvis-test",
        workload_name="jarvis-demo",
        source_action_id="action-001",
        rollback_state_ref="task-001:action-001:rollback-state",
    )

    assert action.action_type == ActionType.ROLLBACK_WORKLOAD
    assert action.cluster == "minikube"
    assert action.namespace == "jarvis-test"
    assert action.workload_name == "jarvis-demo"
    assert action.source_action_id == "action-001"
    assert action.rollback_state_ref == "task-001:action-001:rollback-state"


def test_rollback_action_requires_source_action_id():
    from jarvis.domain.actions import RollbackAction

    with pytest.raises(ValidationError):
        RollbackAction(
            action_id="rollback-002",
            tenant_id="tenant-001",
            task_id="task-001",
            idempotency_key="task-001:rollback-002",
            cluster="minikube",
            namespace="jarvis-test",
            workload_name="jarvis-demo",
            rollback_state_ref="task-001:action-001:rollback-state",
        )


def test_rollback_action_requires_rollback_state_ref():
    from jarvis.domain.actions import RollbackAction

    with pytest.raises(ValidationError):
        RollbackAction(
            action_id="rollback-003",
            tenant_id="tenant-001",
            task_id="task-001",
            idempotency_key="task-001:rollback-003",
            cluster="minikube",
            namespace="jarvis-test",
            workload_name="jarvis-demo",
            source_action_id="action-001",
        )
def test_action_from_dict_reconstructs_deployment_action():
    from jarvis.domain.actions import DeploymentAction, action_from_dict

    action = DeploymentAction(
        action_id="action-001",
        tenant_id="tenant-001",
        task_id="task-001",
        idempotency_key="task-001:action-001",
        cluster="minikube",
        namespace="jarvis-test",
        workload_name="jarvis-demo",
        image_repository="nginx",
        image_tag="1.27",
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )

    restored = action_from_dict(action.model_dump(mode="json"))

    assert isinstance(restored, DeploymentAction)
    assert restored.action_id == action.action_id


def test_action_from_dict_reconstructs_rollback_action():
    from jarvis.domain.actions import RollbackAction, action_from_dict

    action = RollbackAction(
        action_id="rollback-001",
        tenant_id="tenant-001",
        task_id="task-001",
        idempotency_key="task-001:rollback-001",
        cluster="minikube",
        namespace="jarvis-test",
        workload_name="jarvis-demo",
        source_action_id="action-001",
        rollback_state_ref="task-001:action-001:rollback-state",
    )

    restored = action_from_dict(action.model_dump(mode="json"))

    assert isinstance(restored, RollbackAction)
    assert restored.source_action_id == action.source_action_id