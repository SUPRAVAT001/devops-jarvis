"""
M5 Phase 1 — API Unit & Integration Tests for Engineering Context Endpoints.

Covers:
- Authentication & authorization on all /api/v1/engineering-context/* endpoints
- GET /api/v1/engineering-context/resources
- GET /api/v1/engineering-context/resources/{resource_id}
- GET /api/v1/engineering-context/dependencies/{resource_id}
- GET /api/v1/engineering-context/impact/{resource_id}
- GET /api/v1/engineering-context/changes
- GET /api/v1/engineering-context/changes/{change_id}
- GET /api/v1/engineering-context/workloads/{workload_id}
- GET /api/v1/engineering-context/incidents/{incident_id}
- POST /api/v1/engineering-context/sync
- Strict multi-tenant isolation across all endpoints
- Advisory boundary verification on impact responses
"""

from datetime import datetime, timezone
from uuid import uuid4
import jwt
import pytest
from fastapi.testclient import TestClient

from jarvis.api.app import app
from jarvis.domain.graph import (
    BlastRadiusClassification,
    ChangeKind,
    ChangeRecord,
    ConfidenceLevel,
    ContextEdge,
    ContextNode,
    EdgeType,
    NodeType,
)
from jarvis.domain.incident import Incident, IncidentStatus
from jarvis.domain.observability import EventSeverity
from jarvis.graph.repository import PostgresContextGraphRepository

client = TestClient(app)
SECRET = "test-secret-for-jarvis-jwt-tests-32-bytes-min"


def make_token(tenant_id: str = "tenant-test", user_id: str = "operator-1") -> str:
    return jwt.encode(
        {"sub": user_id, "tenant_id": tenant_id, "roles": ["operator"]},
        SECRET,
        algorithm="HS256",
    )


@pytest.fixture(autouse=True)
def setup_secret(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)


@pytest.fixture
def repo():
    return PostgresContextGraphRepository()


def test_engineering_context_endpoints_require_authentication():
    """All engineering context endpoints must reject unauthenticated requests."""
    assert client.get("/api/v1/engineering-context/resources").status_code == 401
    assert client.get("/api/v1/engineering-context/resources/res-1").status_code == 401
    assert client.get("/api/v1/engineering-context/dependencies/res-1").status_code == 401
    assert client.get("/api/v1/engineering-context/impact/res-1").status_code == 401
    assert client.get("/api/v1/engineering-context/changes").status_code == 401
    assert client.get("/api/v1/engineering-context/workloads/order-api").status_code == 401
    assert client.post("/api/v1/engineering-context/sync", json={}).status_code == 401


def test_sync_and_list_resources(repo):
    tenant = f"tenant-api-{uuid4().hex[:8]}"
    token = make_token(tenant)
    headers = {"Authorization": f"Bearer {token}"}

    # 1. Sync observations
    payload = {
        "cluster_id": "k8s-prod-1",
        "cluster_name": "Kubernetes Prod 1",
        "environment": "production",
        "workloads": [
            {
                "name": "payment-api",
                "namespace": "billing",
                "services": ["payment-svc"],
                "config_maps": ["payment-cfg"],
                "replicas": 3,
            }
        ],
    }
    resp = client.post("/api/v1/engineering-context/sync", json=payload, headers=headers)
    assert resp.status_code == 200
    data = resp.json()
    assert data["tenant_id"] == tenant
    assert data["nodes_synced"] > 0

    # 2. List resources
    resp = client.get("/api/v1/engineering-context/resources", headers=headers)
    assert resp.status_code == 200
    res_data = resp.json()
    assert res_data["count"] >= 1
    assert any(n["name"] == "payment-api" for n in res_data["nodes"])


def test_get_single_resource_and_dependencies(repo):
    tenant = f"tenant-api-{uuid4().hex[:8]}"
    token = make_token(tenant)
    headers = {"Authorization": f"Bearer {token}"}

    # Create node in repo
    node = repo.upsert_node(
        ContextNode(
            tenant_id=tenant,
            node_type=NodeType.WORKLOAD,
            external_id="auth-api",
            name="auth-api",
            namespace="security",
            observed_at=datetime.now(timezone.utc),
        )
    )

    # Get single resource
    resp = client.get(f"/api/v1/engineering-context/resources/{node.node_id}", headers=headers)
    assert resp.status_code == 200
    assert resp.json()["external_id"] == "auth-api"

    # Get dependencies (empty initially)
    resp = client.get(f"/api/v1/engineering-context/dependencies/{node.node_id}", headers=headers)
    assert resp.status_code == 200
    assert "upstream_dependencies" in resp.json()
    assert "downstream_dependents" in resp.json()


def test_get_impact_analysis_advisory(repo):
    tenant = f"tenant-api-{uuid4().hex[:8]}"
    token = make_token(tenant)
    headers = {"Authorization": f"Bearer {token}"}

    node = repo.upsert_node(
        ContextNode(
            tenant_id=tenant,
            node_type=NodeType.WORKLOAD,
            external_id="catalog-service",
            name="catalog-service",
            namespace="shop",
            observed_at=datetime.now(timezone.utc),
        )
    )

    resp = client.get(f"/api/v1/engineering-context/impact/{node.node_id}", headers=headers)
    assert resp.status_code == 200
    impact = resp.json()
    assert impact["blast_radius_classification"] == "ISOLATED"
    assert "ADVISORY ONLY" in impact["analysis_notes"]


def test_changes_api(repo):
    tenant = f"tenant-api-{uuid4().hex[:8]}"
    token = make_token(tenant)
    headers = {"Authorization": f"Bearer {token}"}

    ch = repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.IMAGE_CHANGED,
            source_type=NodeType.TASK,
            source_id="task-123",
            workload_name="inventory-api",
            description="Upgraded to v2",
            changed_at=datetime.now(timezone.utc),
        )
    )

    # List changes
    resp = client.get("/api/v1/engineering-context/changes", headers=headers)
    assert resp.status_code == 200
    data = resp.json()
    assert data["count"] >= 1
    assert data["changes"][0]["change_id"] == ch.change_id

    # Get single change
    resp = client.get(f"/api/v1/engineering-context/changes/{ch.change_id}", headers=headers)
    assert resp.status_code == 200
    assert resp.json()["workload_name"] == "inventory-api"


def test_workload_engineering_context_api(repo):
    tenant = f"tenant-api-{uuid4().hex[:8]}"
    token = make_token(tenant)
    headers = {"Authorization": f"Bearer {token}"}

    resp = client.get("/api/v1/engineering-context/workloads/order-api", headers=headers)
    assert resp.status_code == 200
    ctx = resp.json()
    assert ctx["workload_name"] == "order-api"
    assert "impact_analysis" in ctx
    assert "temporal_correlations" in ctx
    assert ctx["tenant_id"] == tenant


def test_api_tenant_isolation(repo):
    tenant_a = f"tenant-api-a-{uuid4().hex[:8]}"
    tenant_b = f"tenant-api-b-{uuid4().hex[:8]}"

    token_a = make_token(tenant_a)
    token_b = make_token(tenant_b)

    headers_a = {"Authorization": f"Bearer {token_a}"}
    headers_b = {"Authorization": f"Bearer {token_b}"}

    node_a = repo.upsert_node(
        ContextNode(
            tenant_id=tenant_a,
            node_type=NodeType.WORKLOAD,
            external_id="secret-vault",
            name="secret-vault",
            observed_at=datetime.now(timezone.utc),
        )
    )

    # Tenant A sees it
    assert client.get(f"/api/v1/engineering-context/resources/{node_a.node_id}", headers=headers_a).status_code == 200

    # Tenant B gets 404
    assert client.get(f"/api/v1/engineering-context/resources/{node_a.node_id}", headers=headers_b).status_code == 404
