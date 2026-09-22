import pytest

from jarvis.domain.actions import DeploymentAction
from jarvis.domain.intent import IntentSchema
from jarvis.domain.risk import RiskLevel, PlanRiskAssessment, RiskAssessment, StepRisk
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
    workload_name: str = "demo-service",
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
        workload_name=workload_name,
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
    make_intent(
        environment="development",
        replicas=1,
    ),
    [make_action(namespace="development", workload_name="demo-service")],
)

    assert isinstance(assessment, PlanRiskAssessment)
    assert assessment.overall_risk_level == RiskLevel.LOW
    assert assessment.requires_approval is False
    assert assessment.plan_matches_intent is True
    assert assessment.rollback_feasible is True
    assert assessment.rollback_plan is not None
    assert len(assessment.rollback_plan) == 1
    assert assessment.rollback_plan[0].action_type == "kubernetes.rollback_workload"
    assert assessment.aggregate_blast_radius == "single_workload"
    assert len(assessment.per_step_risk) == 1
    assert assessment.per_step_risk[0].action_id == "action-001"
    assert assessment.per_step_risk[0].risk_level == RiskLevel.LOW

def test_large_deployment_plan_is_medium_risk():
    assessment = RiskEngine().assess_plan(
        make_intent(
            environment="development",
            replicas=10,
        ),
        [make_action(namespace="development", replicas=10, workload_name="demo-service")],
    )

    assert assessment.overall_risk_level == RiskLevel.MEDIUM
    assert assessment.requires_approval is False
    assert assessment.plan_matches_intent is True

def test_production_plan_is_critical():
    assessment = RiskEngine().assess_plan(
    make_intent(
        environment="production",
        replicas=1,
    ),
    [make_action(namespace="production", workload_name="demo-service")],
)
    assert assessment.overall_risk_level == RiskLevel.CRITICAL
    assert assessment.requires_approval is True
    assert assessment.plan_matches_intent is True


def test_empty_plan_is_rejected():
    with pytest.raises(ValueError):
        RiskEngine().assess_plan(
            make_intent(),
            [],
)

def test_plan_drift_is_detected():
    intent = make_intent(
        environment="development",
        replicas=1,
    )

    action = make_action(
        namespace="development",
        replicas=1,
        workload_name="payment-service",
    )

    assessment = RiskEngine().assess_plan(
        intent,
        [action],
    )

    assert assessment.plan_matches_intent is False

def test_matching_plan_matches_intent():
    intent = make_intent(
        environment="development",
        replicas=1,
    )

    action = make_action(
        namespace="development",
        replicas=1,
        workload_name="demo-service",
    )

    assessment = RiskEngine().assess_plan(
        intent,
        [action],
    )

    assert assessment.plan_matches_intent is True

def test_deployment_plan_generates_rollback_plan():
    intent = make_intent(
        environment="development",
        replicas=1,
    )

    action = make_action(
        namespace="development",
        replicas=1,
        workload_name="demo-service",
    )

    assessment = RiskEngine().assess_plan(
        intent,
        [action],
    )

    assert assessment.rollback_feasible is True
    assert assessment.rollback_plan is not None
    assert len(assessment.rollback_plan) == 1

    rollback = assessment.rollback_plan[0]

    assert rollback.action_type == "kubernetes.rollback_workload"
    assert rollback.task_id == action.task_id
    assert rollback.tenant_id == action.tenant_id
    assert rollback.cluster == action.cluster
    assert rollback.namespace == action.namespace
    assert rollback.workload_name == action.workload_name
    assert rollback.source_action_id == action.action_id
    assert rollback.rollback_state_ref == (
        f"{action.task_id}:{action.action_id}:rollback-state"
    )