from uuid import uuid4

from jarvis.domain.actions import DeploymentAction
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
        "workload_name": "jarvis-demo",
        "image_repository": "nginx",
        "image_tag": "stable",
        "replicas": 1,
        "strategy": "ROLLING",
        "max_surge": 1,
        "max_unavailable": 0,
        "requested_by": uuid4(),
    }
    values.update(overrides)
    return DeploymentAction(**values)


def test_valid_deployment_action_passes_simulation():
    result = SimulationService().simulate(make_action())

    assert result.passed is True
    assert result.action_id == "action-001"
    assert "simulation passed" in result.message.lower()


def test_unsupported_cluster_fails_simulation():
    result = SimulationService().simulate(
        make_action(cluster="production-cluster")
    )

    assert result.passed is False
    assert "cluster" in result.message.lower()


def test_unsupported_namespace_fails_simulation():
    result = SimulationService().simulate(
        make_action(namespace="production")
    )

    assert result.passed is False
    assert "namespace" in result.message.lower()


def test_replica_limit_fails_simulation():
    result = SimulationService().simulate(
        make_action(replicas=6)
    )

    assert result.passed is False
    assert "replica" in result.message.lower()


def test_simulation_does_not_contact_kubernetes(monkeypatch):
    import kubernetes.config

    def fail_if_kubeconfig_loaded():
        raise AssertionError(
            "Simulation must not load Kubernetes configuration."
        )

    monkeypatch.setattr(
        kubernetes.config,
        "load_kube_config",
        fail_if_kubeconfig_loaded,
    )

    result = SimulationService().simulate(make_action())

    assert result.passed is True
