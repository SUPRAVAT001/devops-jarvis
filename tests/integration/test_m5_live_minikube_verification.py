"""
M5 Phase 1 — Live Minikube & PostgreSQL Verification.

STAGE 10:
Verifies:
1. Real Kubernetes cluster observations (Minikube namespaces & deployments) populate EngineeringContext
2. Deterministic graph nodes and edges stored in PostgreSQL
3. Advisory blast-radius analysis against real cluster resources
4. Pure observation path: NO infrastructure mutation occurs (workload replica counts, images, and states remain intact)
"""

from datetime import datetime, timezone
from uuid import uuid4
import pytest
from kubernetes import client, config

from jarvis.domain.graph import (
    BlastRadiusClassification,
    ChangeKind,
    ConfidenceLevel,
    EdgeType,
    NodeType,
)
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.graph.service import EngineeringContextService


@pytest.fixture
def repo():
    return PostgresContextGraphRepository()


@pytest.fixture
def service(repo):
    return EngineeringContextService(graph_repo=repo)


@pytest.fixture
def tenant_live():
    return f"tenant-live-minikube-{uuid4().hex[:8]}"


def test_live_minikube_observations_populate_engineering_context(repo, service, tenant_live):
    """
    Connect to real Minikube cluster via standard Kubernetes client,
    observe existing namespaces and deployments, and populate the Engineering Context.
    """
    # 1. Read live cluster state via official read-only K8s client
    config.load_kube_config()
    apps_v1 = client.AppsV1Api()
    core_v1 = client.CoreV1Api()

    namespaces = [ns.metadata.name for ns in core_v1.list_namespace().items]
    assert len(namespaces) > 0
    assert "kube-system" in namespaces

    # List deployments in development and staging or default
    deployments = apps_v1.list_deployment_for_all_namespaces().items
    observed_workloads = []
    initial_deployment_specs = {}

    for d in deployments:
        ns = d.metadata.namespace
        name = d.metadata.name
        replicas = d.spec.replicas or 1
        containers = [
            {"name": c.name, "image": c.image} for c in d.spec.template.spec.containers
        ]
        initial_deployment_specs[f"{ns}/{name}"] = {
            "replicas": replicas,
            "images": [c["image"] for c in containers],
        }
        observed_workloads.append(
            {
                "name": name,
                "namespace": ns,
                "replicas": replicas,
                "containers": containers,
                "services": [f"{name}-svc"],
            }
        )

    # 2. Ingest into Engineering Context Graph
    sync_result = service.sync_from_kubernetes_observations(
        tenant_id=tenant_live,
        cluster_id="minikube",
        cluster_name="Minikube Primary Cluster",
        environment="development",
        workloads=observed_workloads,
    )
    assert sync_result["nodes_synced"] > 0
    assert sync_result["edges_synced"] > 0

    # 3. Query persisted nodes
    nodes = repo.list_nodes(tenant_live, limit=200)
    assert len(nodes) >= len(observed_workloads)

    # 4. Verify advisory blast-radius analysis on an observed workload
    first_wl = observed_workloads[0]
    wl_node = repo.get_node_by_external_id(
        tenant_live, NodeType.WORKLOAD, f"minikube/{first_wl['namespace']}/{first_wl['name']}"
    )
    assert wl_node is not None

    impact = service.blast_analyzer.analyze_impact(tenant_live, wl_node.node_id)
    assert impact.blast_radius_classification in (
        BlastRadiusClassification.ISOLATED,
        BlastRadiusClassification.NAMESPACE,
        BlastRadiusClassification.CLUSTER,
    )
    assert "ADVISORY ONLY" in impact.analysis_notes

    # 5. Assemble multi-source EngineeringContext for this workload
    ctx = service.assemble_workload_context(
        tenant_id=tenant_live,
        workload_name=first_wl["name"],
        namespace=first_wl["namespace"],
        cluster_id="minikube",
    )
    assert ctx.tenant_id == tenant_live
    assert ctx.workload_name == first_wl["name"]
    assert ctx.impact_analysis is not None

    # 6. CRITICAL VERIFICATION: Ensure ZERO infrastructure mutations occurred
    post_deployments = apps_v1.list_deployment_for_all_namespaces().items
    for d in post_deployments:
        key = f"{d.metadata.namespace}/{d.metadata.name}"
        if key in initial_deployment_specs:
            spec_before = initial_deployment_specs[key]
            assert d.spec.replicas == spec_before["replicas"], f"Replica mutation detected on {key}!"
            current_images = [c.image for c in d.spec.template.spec.containers]
            assert current_images == spec_before["images"], f"Image mutation detected on {key}!"
