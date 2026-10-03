"""
Unit tests for ClusterClientFactory and Credential Boundary (Capability 6).
"""

from unittest.mock import MagicMock
import pytest
from kubernetes import client
from jarvis.cluster.client_factory import DefaultClusterClientFactory
from jarvis.domain.cluster import Cluster, InvalidClusterConfigurationError


def test_client_factory_rejects_arbitrary_filesystem_path():
    factory = DefaultClusterClientFactory()
    bypassed_cluster = Cluster.model_construct(
        cluster_id="c-1",
        tenant_id="tenant-1",
        name="bad-cluster",
        environment="development",
        endpoint_ref="local://dev",
        credential_ref="/etc/kubernetes/admin.conf",
        namespace_policy=[],
        enabled=True,
    )
    with pytest.raises(InvalidClusterConfigurationError, match="Prohibited filesystem path"):
        factory.get_api_client(bypassed_cluster)


def test_client_factory_rejects_unsupported_scheme():
    factory = DefaultClusterClientFactory()
    bypassed_cluster = Cluster.model_construct(
        cluster_id="c-2",
        tenant_id="tenant-1",
        name="bad-scheme-cluster",
        environment="development",
        endpoint_ref="local://dev",
        credential_ref="ftp://secret-server/creds",
        namespace_policy=[],
        enabled=True,
    )
    with pytest.raises(InvalidClusterConfigurationError, match="Unsupported credential scheme"):
        factory.get_api_client(bypassed_cluster)


def test_client_factory_uses_registered_test_client():
    factory = DefaultClusterClientFactory()
    mock_api_client = MagicMock(spec=client.ApiClient)
    mock_apps = MagicMock(spec=client.AppsV1Api)
    mock_core = MagicMock(spec=client.CoreV1Api)

    factory.register_test_client(
        "mock-cluster-id",
        api_client=mock_api_client,
        apps_api=mock_apps,
        core_api=mock_core,
    )

    cluster = Cluster(
        cluster_id="mock-cluster-id",
        tenant_id="tenant-1",
        name="my-test-cluster",
        environment="development",
        endpoint_ref="local://dev",
        credential_ref="mock:test",
    )

    assert factory.get_api_client(cluster) is mock_api_client
    assert factory.get_apps_api(cluster) is mock_apps
    assert factory.get_core_api(cluster) is mock_core
