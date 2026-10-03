"""
Unit tests for Cluster domain model (Capability 1).
"""

from datetime import datetime, timezone
import pytest
from jarvis.domain.cluster import (
    Cluster,
    ClusterEnvironment,
    ClusterHealthStatus,
)


def test_cluster_model_valid():
    cluster = Cluster(
        tenant_id="tenant-001",
        name="cluster-development",
        provider="minikube",
        environment="development",
        region="local",
        endpoint_ref="local://minikube-dev",
        credential_ref="kubeconfig:minikube",
        namespace_policy=["development", "jarvis-test"],
        enabled=True,
        health_status=ClusterHealthStatus.HEALTHY,
        is_default=True,
    )
    assert cluster.cluster_id is not None
    assert cluster.tenant_id == "tenant-001"
    assert cluster.name == "cluster-development"
    assert cluster.is_namespace_permitted("development") is True
    assert cluster.is_namespace_permitted("jarvis-test") is True
    assert cluster.is_namespace_permitted("production") is False


def test_cluster_empty_namespace_policy_defaults_to_environment():
    cluster = Cluster(
        tenant_id="tenant-001",
        name="cluster-staging",
        environment="staging",
        endpoint_ref="context://staging",
        credential_ref="kubeconfig:staging",
        namespace_policy=[],
    )
    assert cluster.is_namespace_permitted("staging") is True
    assert cluster.is_namespace_permitted("development") is False


def test_cluster_rejects_raw_kubeconfig_in_credentials():
    with pytest.raises(ValueError, match="Raw credentials or kubeconfig content cannot be stored"):
        Cluster(
            tenant_id="tenant-001",
            name="cluster-bad",
            environment="development",
            endpoint_ref="local://dev",
            credential_ref="apiVersion: v1\nkind: Config\nclusters: []",
        )


def test_cluster_rejects_raw_token_in_credentials():
    with pytest.raises(ValueError, match="Raw credentials or kubeconfig content cannot be stored"):
        Cluster(
            tenant_id="tenant-001",
            name="cluster-bad",
            environment="development",
            endpoint_ref="local://dev",
            credential_ref="bearer eyJhbGciOi...",
        )


def test_cluster_rejects_arbitrary_filesystem_path_in_credentials():
    with pytest.raises(ValueError, match="Direct filesystem path"):
        Cluster(
            tenant_id="tenant-001",
            name="cluster-bad",
            environment="development",
            endpoint_ref="local://dev",
            credential_ref="/etc/kubernetes/admin.conf",
        )


def test_cluster_rejects_command_injection_in_endpoint():
    with pytest.raises(ValueError, match="contains prohibited characters"):
        Cluster(
            tenant_id="tenant-001",
            name="cluster-bad",
            environment="development",
            endpoint_ref="https://127.0.0.1; rm -rf /",
            credential_ref="kubeconfig:minikube",
        )
