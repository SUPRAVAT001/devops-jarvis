"""
API tests for Cluster Registry endpoints (GET /api/v1/clusters, POST, PATCH).
"""

from uuid import uuid4
from fastapi.testclient import TestClient
import jwt
import pytest

from jarvis.api.app import app


client = TestClient(app)
SECRET = "test-secret-for-jarvis-jwt-tests-32-bytes-min"


def make_token(tenant_id: str = "tenant-api-test", user_id: str = "user-api-test") -> str:
    return jwt.encode(
        {
            "sub": user_id,
            "tenant_id": tenant_id,
        },
        SECRET,
        algorithm="HS256",
    )


@pytest.fixture(autouse=True)
def setup_jwt_secret(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)


def test_register_cluster_endpoint():
    tenant_id = f"tenant-{uuid4().hex[:8]}"
    token = make_token(tenant_id=tenant_id)
    headers = {"Authorization": f"Bearer {token}"}

    payload = {
        "name": "cluster-dev-01",
        "provider": "minikube",
        "environment": "development",
        "region": "local",
        "endpoint_ref": "local://minikube-dev-01",
        "credential_ref": "kubeconfig:minikube",
        "namespace_policy": ["development", "jarvis-test"],
        "is_default": True,
    }

    res = client.post("/api/v1/clusters", json=payload, headers=headers)
    assert res.status_code == 201
    data = res.json()
    assert data["name"] == "cluster-dev-01"
    assert data["tenant_id"] == tenant_id
    assert data["cluster_id"] is not None
    assert data["is_default"] is True
    # Verify no raw credential leakage
    assert "credential_ref" not in data or "token" not in data


def test_list_and_get_cluster_endpoint():
    tenant_id = f"tenant-{uuid4().hex[:8]}"
    token = make_token(tenant_id=tenant_id)
    headers = {"Authorization": f"Bearer {token}"}

    # Register 2 clusters
    client.post(
        "/api/v1/clusters",
        json={
            "name": "cluster-dev",
            "environment": "development",
            "endpoint_ref": "local://dev",
            "credential_ref": "kubeconfig:dev",
        },
        headers=headers,
    )
    res2 = client.post(
        "/api/v1/clusters",
        json={
            "name": "cluster-stage",
            "environment": "staging",
            "endpoint_ref": "local://stage",
            "credential_ref": "kubeconfig:stage",
        },
        headers=headers,
    )
    stage_cluster_id = res2.json()["cluster_id"]

    # List all
    list_res = client.get("/api/v1/clusters", headers=headers)
    assert list_res.status_code == 200
    list_data = list_res.json()
    assert list_data["total"] == 2

    # Filter by environment
    dev_res = client.get("/api/v1/clusters?environment=development", headers=headers)
    assert dev_res.status_code == 200
    assert dev_res.json()["total"] == 1
    assert dev_res.json()["items"][0]["name"] == "cluster-dev"

    # Get by ID
    get_res = client.get(f"/api/v1/clusters/{stage_cluster_id}", headers=headers)
    assert get_res.status_code == 200
    assert get_res.json()["name"] == "cluster-stage"


def test_cluster_enable_disable_endpoints():
    tenant_id = f"tenant-{uuid4().hex[:8]}"
    token = make_token(tenant_id=tenant_id)
    headers = {"Authorization": f"Bearer {token}"}

    reg_res = client.post(
        "/api/v1/clusters",
        json={
            "name": "cluster-toggle",
            "environment": "development",
            "endpoint_ref": "local://toggle",
            "credential_ref": "kubeconfig:toggle",
        },
        headers=headers,
    )
    cluster_id = reg_res.json()["cluster_id"]

    # Disable
    dis_res = client.patch(f"/api/v1/clusters/{cluster_id}/disable", headers=headers)
    assert dis_res.status_code == 200
    assert dis_res.json()["enabled"] is False

    # Enable
    en_res = client.patch(f"/api/v1/clusters/{cluster_id}/enable", headers=headers)
    assert en_res.status_code == 200
    assert en_res.json()["enabled"] is True


def test_cross_tenant_isolation_in_api():
    tenant_a = f"tenant-a-{uuid4().hex[:8]}"
    tenant_b = f"tenant-b-{uuid4().hex[:8]}"
    token_a = make_token(tenant_id=tenant_a)
    token_b = make_token(tenant_id=tenant_b)

    # Tenant A registers a cluster
    reg_res = client.post(
        "/api/v1/clusters",
        json={
            "name": "cluster-secret",
            "environment": "production",
            "endpoint_ref": "local://secret",
            "credential_ref": "kubeconfig:secret",
        },
        headers={"Authorization": f"Bearer {token_a}"},
    )
    cluster_id = reg_res.json()["cluster_id"]

    # Tenant B tries to get Tenant A's cluster
    b_res = client.get(
        f"/api/v1/clusters/{cluster_id}",
        headers={"Authorization": f"Bearer {token_b}"},
    )
    assert b_res.status_code == 404

    # Tenant B lists clusters -> should be empty
    list_b = client.get(
        "/api/v1/clusters",
        headers={"Authorization": f"Bearer {token_b}"},
    )
    assert list_b.status_code == 200
    assert list_b.json()["total"] == 0
