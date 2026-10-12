"""
Unit tests for Dependency-Aware PlanRisk assessment in RiskEngine.

Verifies:
- Safe action with healthy dependencies stays LOW risk
- Unhealthy critical upstream escalates to HIGH and requires approval
- Large blast radius (CLUSTER / MULTI_CLUSTER) escalates to HIGH and requires approval
- Degraded downstream escalates LOW to MEDIUM
- Production action stays CRITICAL (never downgraded)
- Rollback plan and intent matching preserved
"""

import pytest

from jarvis.domain.actions import DeploymentAction
from jarvis.domain.dependency_safety import (
    DependencyHealthStatus,
    DependencySafetyContext,
)
from jarvis.domain.graph import BlastRadiusClassification
from jarvis.domain.intent import IntentSchema
from jarvis.domain.risk import RiskLevel
from jarvis.risk.engine import RiskEngine


@pytest.fixture
def engine():
    return RiskEngine()


def make_intent(
    environment: str = "development",
    version: str = "1.0.0",
    replicas: int = 1,
    service: str = "checkout-service",
) -> IntentSchema:
    return IntentSchema(
        request_id="req-001",
        tenant_id="tenant-001",
        user_id="user-001",
        action="deploy",
        service=service,
        environment=environment,
        version=version,
        replicas=replicas,
    )


def make_action(
    namespace: str = "development",
    replicas: int = 1,
    workload_name: str = "checkout-service",
    version: str = "1.0.0",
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
        image_repository="checkout",
        image_tag=version,
        replicas=replicas,
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )


def test_assess_plan_with_healthy_dependency_context(engine):
    intent = make_intent()
    action = make_action()
    ctx = DependencySafetyContext(
        tenant_id="tenant-001",
        target_resource="checkout-service",
        target_workload="checkout-service",
        blast_radius_classification=BlastRadiusClassification.ISOLATED,
        blast_radius_score=0.1,
        upstream_health_status=DependencyHealthStatus.HEALTHY,
        downstream_health_status=DependencyHealthStatus.HEALTHY,
        target_health_status=DependencyHealthStatus.HEALTHY,
        critical_dependency_health=DependencyHealthStatus.HEALTHY,
    )

    assessment = engine.assess_plan(intent, [action], dependency_context=ctx)
    assert assessment.overall_risk_level == RiskLevel.LOW
    assert assessment.requires_approval is False
    assert assessment.plan_matches_intent is True
    assert assessment.rollback_feasible is True
    assert len(assessment.rollback_plan) == 1


def test_assess_plan_with_unhealthy_upstream_escalates_to_high(engine):
    intent = make_intent()
    action = make_action()
    ctx = DependencySafetyContext(
        tenant_id="tenant-001",
        target_resource="checkout-service",
        target_workload="checkout-service",
        blast_radius_classification=BlastRadiusClassification.ISOLATED,
        upstream_health_status=DependencyHealthStatus.UNHEALTHY,
        downstream_health_status=DependencyHealthStatus.HEALTHY,
        target_health_status=DependencyHealthStatus.HEALTHY,
        critical_dependency_health=DependencyHealthStatus.UNHEALTHY,
    )

    assessment = engine.assess_plan(intent, [action], dependency_context=ctx)
    assert assessment.overall_risk_level == RiskLevel.HIGH
    assert assessment.requires_approval is True
    assert any("UNHEALTHY" in r for r in assessment.per_step_risk[0].reasons)
    assert "critical dependency risk" in assessment.approval_reason


def test_assess_plan_with_cluster_blast_radius_escalates_to_high(engine):
    intent = make_intent()
    action = make_action()
    ctx = DependencySafetyContext(
        tenant_id="tenant-001",
        target_resource="checkout-service",
        target_workload="checkout-service",
        blast_radius_classification=BlastRadiusClassification.CLUSTER,
        upstream_health_status=DependencyHealthStatus.HEALTHY,
        downstream_health_status=DependencyHealthStatus.HEALTHY,
    )

    assessment = engine.assess_plan(intent, [action], dependency_context=ctx)
    assert assessment.overall_risk_level == RiskLevel.HIGH
    assert assessment.requires_approval is True
    assert assessment.aggregate_blast_radius == "cluster_wide"


def test_assess_plan_with_multi_cluster_blast_radius(engine):
    intent = make_intent()
    action = make_action()
    ctx = DependencySafetyContext(
        tenant_id="tenant-001",
        target_resource="checkout-service",
        target_workload="checkout-service",
        blast_radius_classification=BlastRadiusClassification.MULTI_CLUSTER,
        upstream_health_status=DependencyHealthStatus.HEALTHY,
        downstream_health_status=DependencyHealthStatus.HEALTHY,
    )

    assessment = engine.assess_plan(intent, [action], dependency_context=ctx)
    assert assessment.overall_risk_level == RiskLevel.HIGH
    assert assessment.requires_approval is True
    assert assessment.aggregate_blast_radius == "multi_cluster"


def test_assess_plan_with_degraded_downstream_escalates_to_medium(engine):
    intent = make_intent()
    action = make_action()
    ctx = DependencySafetyContext(
        tenant_id="tenant-001",
        target_resource="checkout-service",
        target_workload="checkout-service",
        blast_radius_classification=BlastRadiusClassification.ISOLATED,
        upstream_health_status=DependencyHealthStatus.HEALTHY,
        downstream_health_status=DependencyHealthStatus.DEGRADED,
    )

    assessment = engine.assess_plan(intent, [action], dependency_context=ctx)
    assert assessment.overall_risk_level == RiskLevel.MEDIUM
    assert any("degraded" in r for r in assessment.per_step_risk[0].reasons)


def test_assess_plan_production_never_downgraded(engine):
    intent = make_intent(environment="production")
    action = make_action(namespace="production")
    ctx = DependencySafetyContext(
        tenant_id="tenant-001",
        target_resource="checkout-service",
        target_workload="checkout-service",
        blast_radius_classification=BlastRadiusClassification.ISOLATED,
        upstream_health_status=DependencyHealthStatus.HEALTHY,
        downstream_health_status=DependencyHealthStatus.HEALTHY,
    )

    assessment = engine.assess_plan(intent, [action], dependency_context=ctx)
    assert assessment.overall_risk_level == RiskLevel.CRITICAL
    assert assessment.requires_approval is True
    assert assessment.aggregate_blast_radius == "production"


def test_assess_plan_case_a_unknown_remains_low(engine):
    """Case A: LOW-risk development action with is_unknown=True remains LOW."""
    intent = make_intent()
    action = make_action()
    ctx = DependencySafetyContext(
        tenant_id="tenant-001",
        target_resource="checkout-service",
        target_workload="checkout-service",
        blast_radius_classification=BlastRadiusClassification.ISOLATED,
        upstream_health_status=DependencyHealthStatus.HEALTHY,
        downstream_health_status=DependencyHealthStatus.HEALTHY,
        is_unknown=True,
    )

    assessment = engine.assess_plan(intent, [action], dependency_context=ctx)
    assert assessment.overall_risk_level == RiskLevel.LOW
    assert assessment.requires_approval is False
    assert any("unknown" in r.lower() for r in assessment.per_step_risk[0].reasons)


def test_assess_plan_case_b_stale_remains_low(engine):
    """Case B: LOW-risk development action with is_stale=True remains LOW."""
    intent = make_intent()
    action = make_action()
    ctx = DependencySafetyContext(
        tenant_id="tenant-001",
        target_resource="checkout-service",
        target_workload="checkout-service",
        blast_radius_classification=BlastRadiusClassification.ISOLATED,
        upstream_health_status=DependencyHealthStatus.HEALTHY,
        downstream_health_status=DependencyHealthStatus.HEALTHY,
        is_stale=True,
    )

    assessment = engine.assess_plan(intent, [action], dependency_context=ctx)
    assert assessment.overall_risk_level == RiskLevel.LOW
    assert assessment.requires_approval is False
    assert any("stale" in r.lower() for r in assessment.per_step_risk[0].reasons)


def test_assess_plan_case_e_namespace_blast_radius_not_escalated(engine):
    """Case E: Healthy isolated action with NAMESPACE blast radius is not escalated to HIGH."""
    intent = make_intent()
    action = make_action()
    ctx = DependencySafetyContext(
        tenant_id="tenant-001",
        target_resource="checkout-service",
        target_workload="checkout-service",
        blast_radius_classification=BlastRadiusClassification.NAMESPACE,
        upstream_health_status=DependencyHealthStatus.HEALTHY,
        downstream_health_status=DependencyHealthStatus.HEALTHY,
    )

    assessment = engine.assess_plan(intent, [action], dependency_context=ctx)
    assert assessment.overall_risk_level == RiskLevel.LOW
    assert assessment.requires_approval is False
    assert assessment.aggregate_blast_radius == "namespace"


def test_assess_plan_case_f_monotonicity_high_never_downgraded(engine):
    """Case F: High-replica (MEDIUM) action with healthy dependency is never downgraded."""
    intent = make_intent(replicas=10)
    action = make_action(replicas=10)
    ctx = DependencySafetyContext(
        tenant_id="tenant-001",
        target_resource="checkout-service",
        target_workload="checkout-service",
        blast_radius_classification=BlastRadiusClassification.ISOLATED,
        upstream_health_status=DependencyHealthStatus.HEALTHY,
        downstream_health_status=DependencyHealthStatus.HEALTHY,
    )

    assessment = engine.assess_plan(intent, [action], dependency_context=ctx)
    assert assessment.overall_risk_level == RiskLevel.MEDIUM

