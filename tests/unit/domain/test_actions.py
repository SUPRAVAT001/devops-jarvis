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
        cluster="minikube",
        namespace="staging",
        service="payment-service",
        image="payment-service:2.4.1",
        replicas=3,
    )

    assert action.action_type == ActionType.DEPLOYMENT
    assert action.cluster == "minikube"
    assert action.namespace == "staging"
    assert action.service == "payment-service"
    assert action.image == "payment-service:2.4.1"
    assert action.replicas == 3


def test_deployment_action_rejects_zero_replicas():
    with pytest.raises(ValidationError):
        DeploymentAction(
            action_id="action-002",
            tenant_id="tenant-001",
            task_id="task-001",
            cluster="minikube",
            namespace="staging",
            service="payment-service",
            image="payment-service:2.4.1",
            replicas=0,
        )