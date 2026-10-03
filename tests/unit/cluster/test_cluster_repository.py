"""
Unit tests for Cluster repositories (Capability 2).
Tests both InMemoryClusterRepository and PostgresClusterRepository.
"""

from uuid import uuid4
import pytest
from jarvis.cluster.repository import (
    ClusterRepository,
    InMemoryClusterRepository,
    PostgresClusterRepository,
)
from jarvis.domain.cluster import (
    Cluster,
    ClusterHealthStatus,
    ClusterNotFoundError,
)


@pytest.fixture(params=["in_memory", "postgres"])
def repo(request) -> ClusterRepository:
    if request.param == "in_memory":
        return InMemoryClusterRepository()
    return PostgresClusterRepository()


def test_register_and_get_cluster(repo: ClusterRepository):
    tenant_id = f"tenant-{uuid4().hex[:8]}"
    cluster = Cluster(
        tenant_id=tenant_id,
        name="dev-cluster",
        provider="minikube",
        environment="development",
        endpoint_ref="local://minikube",
        credential_ref="kubeconfig:minikube",
        namespace_policy=["development", "jarvis-test"],
        is_default=True,
    )

    created = repo.register(cluster)
    assert created.cluster_id == cluster.cluster_id
    assert created.name == "dev-cluster"
    assert created.is_default is True

    fetched = repo.get(cluster.cluster_id, tenant_id=tenant_id)
    assert fetched is not None
    assert fetched.name == "dev-cluster"

    by_name = repo.get_by_name("dev-cluster", tenant_id=tenant_id)
    assert by_name is not None
    assert by_name.cluster_id == cluster.cluster_id


def test_cross_tenant_access_is_prevented(repo: ClusterRepository):
    tenant_a = f"tenant-a-{uuid4().hex[:8]}"
    tenant_b = f"tenant-b-{uuid4().hex[:8]}"

    cluster = repo.register(
        Cluster(
            tenant_id=tenant_a,
            name="cluster-alpha",
            environment="development",
            endpoint_ref="local://alpha",
            credential_ref="kubeconfig:alpha",
        )
    )

    # Tenant B cannot get Tenant A's cluster by ID
    assert repo.get(cluster.cluster_id, tenant_id=tenant_b) is None

    # Tenant B cannot get Tenant A's cluster by name
    assert repo.get_by_name("cluster-alpha", tenant_id=tenant_b) is None


def test_same_cluster_name_allowed_across_different_tenants(repo: ClusterRepository):
    tenant_a = f"tenant-a-{uuid4().hex[:8]}"
    tenant_b = f"tenant-b-{uuid4().hex[:8]}"

    cluster_a = repo.register(
        Cluster(
            tenant_id=tenant_a,
            name="shared-name",
            environment="development",
            endpoint_ref="local://a",
            credential_ref="kubeconfig:a",
        )
    )

    cluster_b = repo.register(
        Cluster(
            tenant_id=tenant_b,
            name="shared-name",
            environment="development",
            endpoint_ref="local://b",
            credential_ref="kubeconfig:b",
        )
    )

    assert cluster_a.cluster_id != cluster_b.cluster_id
    assert repo.get_by_name("shared-name", tenant_id=tenant_a).cluster_id == cluster_a.cluster_id
    assert repo.get_by_name("shared-name", tenant_id=tenant_b).cluster_id == cluster_b.cluster_id


def test_duplicate_cluster_name_rejected_within_same_tenant(repo: ClusterRepository):
    tenant_id = f"tenant-{uuid4().hex[:8]}"
    repo.register(
        Cluster(
            tenant_id=tenant_id,
            name="cluster-1",
            environment="development",
            endpoint_ref="local://1",
            credential_ref="kubeconfig:1",
        )
    )

    with pytest.raises(ValueError, match="already registered"):
        repo.register(
            Cluster(
                tenant_id=tenant_id,
                name="cluster-1",
                environment="staging",
                endpoint_ref="local://1",
                credential_ref="kubeconfig:1",
            )
        )


def test_list_clusters_filters_by_environment_and_enabled(repo: ClusterRepository):
    tenant_id = f"tenant-{uuid4().hex[:8]}"
    repo.register(
        Cluster(
            tenant_id=tenant_id,
            name="cluster-dev-1",
            environment="development",
            endpoint_ref="local://dev-1",
            credential_ref="kubeconfig:dev-1",
            enabled=True,
        )
    )
    repo.register(
        Cluster(
            tenant_id=tenant_id,
            name="cluster-dev-2",
            environment="development",
            endpoint_ref="local://dev-2",
            credential_ref="kubeconfig:dev-2",
            enabled=False,
        )
    )
    repo.register(
        Cluster(
            tenant_id=tenant_id,
            name="cluster-stage-1",
            environment="staging",
            endpoint_ref="local://stage-1",
            credential_ref="kubeconfig:stage-1",
            enabled=True,
        )
    )

    all_clusters = repo.list_for_tenant(tenant_id)
    assert len(all_clusters) == 3

    dev_clusters = repo.list_for_tenant(tenant_id, environment="development")
    assert len(dev_clusters) == 2

    dev_enabled = repo.list_for_tenant(tenant_id, environment="development", enabled_only=True)
    assert len(dev_enabled) == 1
    assert dev_enabled[0].name == "cluster-dev-1"


def test_enable_and_disable_cluster(repo: ClusterRepository):
    tenant_id = f"tenant-{uuid4().hex[:8]}"
    c = repo.register(
        Cluster(
            tenant_id=tenant_id,
            name="cluster-toggle",
            environment="development",
            endpoint_ref="local://toggle",
            credential_ref="kubeconfig:toggle",
            enabled=True,
        )
    )

    disabled = repo.set_enabled(c.cluster_id, False, tenant_id=tenant_id)
    assert disabled.enabled is False
    assert repo.get(c.cluster_id, tenant_id=tenant_id).enabled is False

    enabled = repo.set_enabled(c.cluster_id, True, tenant_id=tenant_id)
    assert enabled.enabled is True
    assert repo.get(c.cluster_id, tenant_id=tenant_id).enabled is True


def test_update_cluster_health(repo: ClusterRepository):
    tenant_id = f"tenant-{uuid4().hex[:8]}"
    c = repo.register(
        Cluster(
            tenant_id=tenant_id,
            name="cluster-health",
            environment="development",
            endpoint_ref="local://health",
            credential_ref="kubeconfig:health",
            health_status=ClusterHealthStatus.HEALTHY,
        )
    )

    unhealthy = repo.update_health(c.cluster_id, ClusterHealthStatus.UNHEALTHY, tenant_id=tenant_id)
    assert unhealthy.health_status == ClusterHealthStatus.UNHEALTHY
    assert repo.get(c.cluster_id, tenant_id=tenant_id).health_status == ClusterHealthStatus.UNHEALTHY


def test_default_flag_exclusivity(repo: ClusterRepository):
    tenant_id = f"tenant-{uuid4().hex[:8]}"
    c1 = repo.register(
        Cluster(
            tenant_id=tenant_id,
            name="cluster-default-1",
            environment="development",
            endpoint_ref="local://1",
            credential_ref="kubeconfig:1",
            is_default=True,
        )
    )
    assert c1.is_default is True

    c2 = repo.register(
        Cluster(
            tenant_id=tenant_id,
            name="cluster-default-2",
            environment="development",
            endpoint_ref="local://2",
            credential_ref="kubeconfig:2",
            is_default=True,
        )
    )
    assert c2.is_default is True

    # Previous default c1 should now be False
    refetched_c1 = repo.get(c1.cluster_id, tenant_id=tenant_id)
    assert refetched_c1.is_default is False
