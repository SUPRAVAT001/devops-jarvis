"""
Unit tests for Dependency-Aware Simulation in SimulationService.

Verifies:
- DependencySafetyContext populates affected upstream/downstream, blast radius, constraints, and verifications
- Upstream and downstream health conditions surface into simulation result
- Non-mutating guarantee: simulation never contacts Kubernetes or mutates infrastructure
- Failed simulation retains dependency context for operator auditability
"""

from uuid import uuid4
import pytest

from jarvis.domain.actions import DeploymentAction
from jarvis.domain.dependency_safety import (
    DependencyHealthStatus,
    DependencyNodeRef,
    DependencySafetyContext,
)
from jarvis.domain.graph import BlastRadiusClassification, NodeType
from jarvis.execution.simulation import SimulationService


def make_action(**overrides) -> DeploymentAction:
    values = {
        "action_id": "action-001",
        "action_type": "kubernetes.deploy_workload",
        "tenant_id": "tenant-001",
        "task_id": "task-001",
        "idempotency_key": "task-001:deployment",
        "cluster": "minikube",
        "namespace": "development",
        "workload_name": "checkout-api",
        "image_repository": "checkout",
        "image_tag": "v2.0.0",
        "replicas": 2,
        "requested_by": uuid4(),
    }
    values.update(overrides)
    return DeploymentAction(**values)


def test_simulation_with_dependency_context():
    upstream_ref = DependencyNodeRef(
        node_id="node-up-1",
        name="payment-service",
        node_type=NodeType.WORKLOAD,
        namespace="development",
        cluster_id="minikube",
        relationship_type="depends_on",
        depth=1,
        is_direct=True,
        health_status=DependencyHealthStatus.HEALTHY,
    )
    downstream_ref = DependencyNodeRef(
        node_id="node-down-1",
        name="frontend-app",
        node_type=NodeType.WORKLOAD,
        namespace="development",
        cluster_id="minikube",
        relationship_type="routes_to",
        depth=1,
        is_direct=True,
        health_status=DependencyHealthStatus.DEGRADED,
    )

    ctx = DependencySafetyContext(
        tenant_id="tenant-001",
        target_resource="checkout-api",
        target_workload="checkout-api",
        direct_upstream_dependencies=[upstream_ref],
        direct_downstream_dependents=[downstream_ref],
        blast_radius_classification=BlastRadiusClassification.NAMESPACE,
        blast_radius_score=0.3,
        upstream_health_status=DependencyHealthStatus.HEALTHY,
        downstream_health_status=DependencyHealthStatus.DEGRADED,
        dependency_constraints=["Downstream dependent 'frontend-app' is currently degraded."],
        verification_requirements=["Verify downstream service 'frontend-app' does not further degrade."],
        advisory_warnings=["Downstream service frontend-app is currently degraded."],
    )

    sim = SimulationService()
    result = sim.simulate(make_action(), dependency_context=ctx)

    assert result.passed is True
    assert result.affected_dependencies == ["payment-service"]
    assert result.affected_downstream == ["frontend-app"]
    assert result.blast_radius_classification == "NAMESPACE"
    assert "Downstream dependent 'frontend-app' is currently degraded." in result.current_health_conditions
    assert "Verify downstream service 'frontend-app' does not further degrade." in result.required_verifications


def test_simulation_failure_preserves_dependency_context():
    ctx = DependencySafetyContext(
        tenant_id="tenant-001",
        target_resource="checkout-api",
        target_workload="checkout-api",
        blast_radius_classification=BlastRadiusClassification.CLUSTER,
        dependency_constraints=["High blast radius across multiple namespaces."],
    )

    sim = SimulationService()
    # Invalid namespace triggers simulation failure
    action = make_action(namespace="forbidden-namespace")
    result = sim.simulate(action, dependency_context=ctx)

    assert result.passed is False
    assert result.blast_radius_classification == "CLUSTER"
    assert "High blast radius across multiple namespaces." in result.current_health_conditions


def test_simulation_non_mutating_no_kubernetes(monkeypatch):
    import kubernetes.config

    def fail_if_called():
        raise AssertionError("Simulation must not load Kubernetes configuration or contact cluster.")

    monkeypatch.setattr(kubernetes.config, "load_kube_config", fail_if_called)

    ctx = DependencySafetyContext(
        tenant_id="tenant-001",
        target_resource="checkout-api",
        target_workload="checkout-api",
    )

    sim = SimulationService()
    result = sim.simulate(make_action(), dependency_context=ctx)
    assert result.passed is True
