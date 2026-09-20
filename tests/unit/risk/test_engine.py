import pytest

from jarvis.domain.actions import DeploymentAction
from jarvis.domain.intent import IntentSchema
from jarvis.domain.risk import RiskLevel
from jarvis.risk.engine import RiskEngine


def make_intent(
    environment: str = "development",
    version: str = "1.0.0",
    replicas: int = 1,
) -> IntentSchema:
    return IntentSchema(
        request_id="req-001",
        tenant_id="tenant-001",
        user_id="user-001",
        action="deploy",
        service="demo-service",
        environment=environment,
        version=version,
        replicas=replicas,
    )


def make_action(
    namespace: str = "development",
    replicas: int = 1,
) -> DeploymentAction:
        return DeploymentAction(
        action_id="action-001",
        action_type="kubernetes.deploy_workload",
        tenant_id="tenant-001",
        task_id="req-001",
        schema_version="1.0",
        idempotency_key="req-001:action-001",
        cluster="minikube",
        namespace=namespace,
        workload_name="payment-service",
        image_repository="payment-service",
        image_tag="1.0.0",
        replicas=replicas,
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )


def test_development_intent_is_low_risk():
    assessment = RiskEngine().assess_intent(
        make_intent(environment="development")
    )

    assert assessment.level == RiskLevel.LOW
    assert assessment.requires_approval is False
    assert assessment.autonomous_execution_allowed is True
    assert assessment.block is False


def test_staging_intent_is_medium_risk():
    assessment = RiskEngine().assess_intent(
        make_intent(environment="staging")
    )

    assert assessment.level == RiskLevel.MEDIUM
    assert assessment.requires_approval is False
    assert assessment.autonomous_execution_allowed is True
    assert assessment.block is False


def test_production_intent_requires_approval():
    assessment = RiskEngine().assess_intent(
        make_intent(environment="production")
    )

    assert assessment.level == RiskLevel.HIGH
    assert assessment.requires_approval is True
    assert assessment.autonomous_execution_allowed is False
    assert assessment.block is False


def test_development_plan_is_low_risk():
    assessment = RiskEngine().assess_plan(
        [make_action(namespace="development")]
    )

    assert assessment.level == RiskLevel.LOW
    assert assessment.requires_approval is False
    assert assessment.block is False

def test_large_deployment_plan_is_medium_risk():
    assessment = RiskEngine().assess_plan(
        [make_action(namespace="development", replicas=10)]
    )

    assert assessment.level == RiskLevel.MEDIUM
    assert assessment.requires_approval is False
    assert assessment.block is False

def test_production_plan_is_critical():
    assessment = RiskEngine().assess_plan(
        [make_action(namespace="production")]
    )

    assert assessment.level == RiskLevel.CRITICAL
    assert assessment.requires_approval is True
    assert assessment.autonomous_execution_allowed is False
    assert assessment.block is True


def test_empty_plan_is_rejected():
    with pytest.raises(ValueError):
        RiskEngine().assess_plan([])
