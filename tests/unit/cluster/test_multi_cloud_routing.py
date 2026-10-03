"""
Multi-Cloud Mock Verification for Cluster Health and Routing.

DevOps Jarvis — M3 Phase 3A: Multi-Cloud Mock Verification.
Verifies that RoutingEngine and ClusterHealthCollector evaluate:
- Minikube
- AWS EKS
- Google GKE
- Azure AKS
through the exact same provider-neutral abstractions without cloud-specific branches.
"""

from datetime import datetime, timezone
from unittest.mock import MagicMock
import pytest

from jarvis.cluster.health import (
    ClusterHealthCollector,
    InMemoryClusterHealthRepository,
)
from jarvis.cluster.repository import InMemoryClusterRepository
from jarvis.cluster.routing import (
    InMemoryRoutingHistoryRepository,
    RoutingEngine,
    RoutingEvaluationRequest,
)
from jarvis.domain.cluster import (
    CapacityStatus,
    Cluster,
    ClusterHealthStatus,
    RoutingDecisionStatus,
    RoutingReasonCode,
)
from jarvis.cluster.connection import ClusterHealthCheckResult


def test_multi_cloud_triad_health_collection_and_routing():
    """
    Verify Minikube, AWS EKS, Google GKE, and Azure AKS clusters can be registered,
    health-probed via provider-neutral abstractions, and routed deterministically.
    """
    tenant_id = "tenant-multicloud-corp"
    cluster_repo = InMemoryClusterRepository()
    health_repo = InMemoryClusterHealthRepository()
    history_repo = InMemoryRoutingHistoryRepository()

    # 1. Register 4 clusters representing all supported providers
    c_minikube = cluster_repo.register(
        Cluster(
            cluster_id="cluster-minikube-local",
            tenant_id=tenant_id,
            name="minikube-local",
            provider="minikube",
            environment="production",
            region="local",
            endpoint_ref="local://minikube",
            credential_ref="kubeconfig:minikube",
        )
    )
    c_eks = cluster_repo.register(
        Cluster(
            cluster_id="cluster-aws-eks",
            tenant_id=tenant_id,
            name="aws-eks-prod",
            provider="aws-eks",
            environment="production",
            region="us-east-1",
            endpoint_ref="https://123456789012.eks.amazonaws.com",
            credential_ref="vault:eks-role",
        )
    )
    c_gke = cluster_repo.register(
        Cluster(
            cluster_id="cluster-gcp-gke",
            tenant_id=tenant_id,
            name="gcp-gke-prod",
            provider="gcp-gke",
            environment="production",
            region="us-central1",
            endpoint_ref="https://container.googleapis.com/v1/projects/my-proj/clusters/prod-cluster",
            credential_ref="vault:gke-wif",
        )
    )
    c_aks = cluster_repo.register(
        Cluster(
            cluster_id="cluster-azure-aks",
            tenant_id=tenant_id,
            name="azure-aks-prod",
            provider="azure-aks",
            environment="production",
            region="eastus",
            endpoint_ref="https://aks-mycorp-prod.azmk8s.io:443",
            credential_ref="vault:aks-mi",
        )
    )

    # 2. Mock client factory returning distinct latencies across providers
    now = datetime.now(timezone.utc)
    mock_cf = MagicMock()

    def mock_health_check(cluster: Cluster) -> ClusterHealthCheckResult:
        latencies = {
            "minikube": 15.0,     # Fastest
            "aws-eks": 45.0,      # Healthy
            "gcp-gke": 550.0,     # Degraded (> 500ms)
            "azure-aks": 2200.0,  # Unhealthy (> 2000ms)
        }
        lat = latencies.get(cluster.provider, 50.0)
        status = ClusterHealthStatus.HEALTHY
        msg = f"Ping OK from {cluster.provider}"
        if lat > 2000.0:
            status = ClusterHealthStatus.UNHEALTHY
            msg = f"Latency excessive: {lat}ms"
        elif lat > 500.0:
            status = ClusterHealthStatus.DEGRADED
            msg = f"Latency elevated: {lat}ms"
        return ClusterHealthCheckResult(
            status=status,
            latency_ms=lat,
            checked_at=now,
            message=msg,
        )

    mock_cf.health_check.side_effect = mock_health_check

    collector = ClusterHealthCollector(
        client_factory=mock_cf,
        cluster_repository=cluster_repo,
        health_repository=health_repo,
    )

    # Collect snapshots for all 4 clusters
    snapshots = collector.collect_all_for_tenant(tenant_id)
    assert len(snapshots) == 4

    snap_by_id = {s.cluster_id: s for s in snapshots}
    assert snap_by_id[c_minikube.cluster_id].health_status == ClusterHealthStatus.HEALTHY
    assert snap_by_id[c_eks.cluster_id].health_status == ClusterHealthStatus.HEALTHY
    assert snap_by_id[c_gke.cluster_id].health_status == ClusterHealthStatus.DEGRADED
    assert snap_by_id[c_aks.cluster_id].health_status == ClusterHealthStatus.UNHEALTHY

    # Verify capacity status is truthfully unknown across all providers
    for snap in snapshots:
        assert snap.capacity_summary.status == CapacityStatus.CAPACITY_UNKNOWN

    # 3. Evaluate deterministic routing across all 4 multi-cloud clusters
    engine = RoutingEngine(
        cluster_repository=cluster_repo,
        health_collector=collector,
        health_repository=health_repo,
        history_repository=history_repo,
    )

    req = RoutingEvaluationRequest(
        tenant_id=tenant_id,
        environment="production",
    )
    decision = engine.evaluate_routing(req)

    assert decision.status == RoutingDecisionStatus.SELECTED
    # Minikube has lowest latency (15ms vs 45ms), both HEALTHY -> Minikube selected
    assert decision.selected_cluster_id == c_minikube.cluster_id

    # Check candidate filtering:
    cand_by_id = {c.cluster_id: c for c in decision.candidates}
    assert cand_by_id[c_minikube.cluster_id].eligible is True
    assert cand_by_id[c_eks.cluster_id].eligible is True
    assert cand_by_id[c_gke.cluster_id].eligible is True  # Degraded is eligible with penalty
    assert cand_by_id[c_aks.cluster_id].eligible is False  # Unhealthy is excluded!
    assert RoutingReasonCode.UNHEALTHY.value in cand_by_id[c_aks.cluster_id].reason_codes

    # 4. Now filter by specific cloud region: us-east-1 (EKS)
    req_region = RoutingEvaluationRequest(
        tenant_id=tenant_id,
        environment="production",
        region="us-east-1",
    )
    decision_region = engine.evaluate_routing(req_region)
    assert decision_region.status == RoutingDecisionStatus.SELECTED
    assert decision_region.selected_cluster_id == c_eks.cluster_id
    assert RoutingReasonCode.REGION_MATCH.value in decision_region.decision_reasons
