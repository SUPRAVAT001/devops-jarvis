"""
Unit tests for deterministic ClusterResolver (Capability 3).
"""

import pytest
from jarvis.cluster.repository import InMemoryClusterRepository
from jarvis.cluster.resolver import (
    ClusterResolutionRequest,
    ClusterResolver,
)
from jarvis.domain.cluster import (
    AmbiguousClusterError,
    Cluster,
    ClusterDisabledError,
    ClusterNotFoundError,
    ClusterUnauthorizedError,
)


@pytest.fixture
def repo_and_resolver():
    repo = InMemoryClusterRepository()
    resolver = ClusterResolver(cluster_repository=repo)
    return repo, resolver


def test_resolve_explicit_cluster_id(repo_and_resolver):
    repo, resolver = repo_and_resolver
    c = repo.register(
        Cluster(
            tenant_id="tenant-1",
            name="cluster-dev-primary",
            environment="development",
            endpoint_ref="local://dev-1",
            credential_ref="kubeconfig:dev-1",
            namespace_policy=["development"],
        )
    )

    req = ClusterResolutionRequest(
        tenant_id="tenant-1",
        environment="development",
        explicit_cluster_id=c.cluster_id,
    )
    result = resolver.resolve(req)

    assert result.cluster.cluster_id == c.cluster_id
    assert result.matched_rule == "explicit_cluster_id"


def test_resolve_explicit_cluster_name(repo_and_resolver):
    repo, resolver = repo_and_resolver
    c = repo.register(
        Cluster(
            tenant_id="tenant-1",
            name="cluster-dev-primary",
            environment="development",
            endpoint_ref="local://dev-1",
            credential_ref="kubeconfig:dev-1",
        )
    )

    req = ClusterResolutionRequest(
        tenant_id="tenant-1",
        environment="development",
        explicit_cluster_name="cluster-dev-primary",
    )
    result = resolver.resolve(req)

    assert result.cluster.cluster_id == c.cluster_id
    assert result.matched_rule == "explicit_cluster_name"


def test_resolve_single_matching_cluster(repo_and_resolver):
    repo, resolver = repo_and_resolver
    c = repo.register(
        Cluster(
            tenant_id="tenant-1",
            name="cluster-stage",
            environment="staging",
            endpoint_ref="local://stage",
            credential_ref="kubeconfig:stage",
        )
    )

    req = ClusterResolutionRequest(
        tenant_id="tenant-1",
        environment="staging",
    )
    result = resolver.resolve(req)

    assert result.cluster.cluster_id == c.cluster_id
    assert result.matched_rule == "tenant_environment_unique_match"


def test_resolve_default_among_multiple(repo_and_resolver):
    repo, resolver = repo_and_resolver
    c1 = repo.register(
        Cluster(
            tenant_id="tenant-1",
            name="cluster-dev-1",
            environment="development",
            endpoint_ref="local://dev-1",
            credential_ref="kubeconfig:dev-1",
            is_default=False,
        )
    )
    c2 = repo.register(
        Cluster(
            tenant_id="tenant-1",
            name="cluster-dev-default",
            environment="development",
            endpoint_ref="local://dev-default",
            credential_ref="kubeconfig:dev-default",
            is_default=True,
        )
    )

    req = ClusterResolutionRequest(
        tenant_id="tenant-1",
        environment="development",
    )
    result = resolver.resolve(req)

    assert result.cluster.cluster_id == c2.cluster_id
    assert result.matched_rule == "tenant_environment_default"


def test_ambiguous_clusters_rejected(repo_and_resolver):
    repo, resolver = repo_and_resolver
    repo.register(
        Cluster(
            tenant_id="tenant-1",
            name="cluster-dev-a",
            environment="development",
            endpoint_ref="local://dev-a",
            credential_ref="kubeconfig:dev-a",
            is_default=False,
        )
    )
    repo.register(
        Cluster(
            tenant_id="tenant-1",
            name="cluster-dev-b",
            environment="development",
            endpoint_ref="local://dev-b",
            credential_ref="kubeconfig:dev-b",
            is_default=False,
        )
    )

    req = ClusterResolutionRequest(
        tenant_id="tenant-1",
        environment="development",
    )
    with pytest.raises(AmbiguousClusterError, match="Ambiguous cluster resolution"):
        resolver.resolve(req)


def test_disabled_cluster_rejected(repo_and_resolver):
    repo, resolver = repo_and_resolver
    c = repo.register(
        Cluster(
            tenant_id="tenant-1",
            name="cluster-disabled",
            environment="development",
            endpoint_ref="local://dev",
            credential_ref="kubeconfig:dev",
            enabled=False,
        )
    )

    req = ClusterResolutionRequest(
        tenant_id="tenant-1",
        environment="development",
        explicit_cluster_id=c.cluster_id,
    )
    with pytest.raises(ClusterDisabledError, match="disabled"):
        resolver.resolve(req)


def test_environment_mismatch_rejected(repo_and_resolver):
    repo, resolver = repo_and_resolver
    c = repo.register(
        Cluster(
            tenant_id="tenant-1",
            name="cluster-dev",
            environment="development",
            endpoint_ref="local://dev",
            credential_ref="kubeconfig:dev",
        )
    )

    req = ClusterResolutionRequest(
        tenant_id="tenant-1",
        environment="production",  # Mismatch!
        explicit_cluster_id=c.cluster_id,
    )
    with pytest.raises(ClusterUnauthorizedError, match="does not match requested environment"):
        resolver.resolve(req)


def test_unauthorized_namespace_rejected(repo_and_resolver):
    repo, resolver = repo_and_resolver
    c = repo.register(
        Cluster(
            tenant_id="tenant-1",
            name="cluster-dev",
            environment="development",
            endpoint_ref="local://dev",
            credential_ref="kubeconfig:dev",
            namespace_policy=["development"],
        )
    )

    req = ClusterResolutionRequest(
        tenant_id="tenant-1",
        environment="development",
        explicit_cluster_id=c.cluster_id,
        namespace="kube-system",  # Prohibited!
    )
    with pytest.raises(ClusterUnauthorizedError, match="Namespace 'kube-system' is not permitted"):
        resolver.resolve(req)


def test_nonexistent_cluster_raises_not_found(repo_and_resolver):
    _, resolver = repo_and_resolver
    req = ClusterResolutionRequest(
        tenant_id="tenant-1",
        environment="development",
        explicit_cluster_name="nonexistent-cluster",
    )
    with pytest.raises(ClusterNotFoundError, match="not found"):
        resolver.resolve(req)
