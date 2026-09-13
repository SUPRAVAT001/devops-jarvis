import pytest
from pydantic import ValidationError

from jarvis.domain.actions import (
    ActionType,
    DeploymentAction,
)


def test_valid_deployment_action():
    action = DeploymentAction(
        action_id="action-001",
        tenant_id="tenant-001",
        task_id="task-001",
        schema_version="1.0",
        idempotency_key="task-001:action-001",
        cluster="minikube",
        namespace="staging",
        workload_name="payment-service",
        image_repository="payment-service",
        image_tag="2.4.1",
        replicas=3,
    )
    assert action.action_type == ActionType.DEPLOY_WORKLOAD
    assert action.cluster == "minikube"
    assert action.namespace == "staging"
    assert action.workload_name == "payment-service"
    assert action.image_repository == "payment-service"
    assert action.image_tag == "2.4.1"
    assert action.replicas == 3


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
            service="payment-service",
            image="payment-service:2.4.1",
            replicas=1,
   )