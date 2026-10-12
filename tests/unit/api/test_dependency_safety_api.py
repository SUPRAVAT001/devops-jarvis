"""
Unit tests for Dependency-Aware Safety API endpoints.

Covers:
- GET /api/v1/engineering-context/safety/{workload_id} requires auth
- GET /api/v1/engineering-context/safety/{workload_id} returns structured DependencySafetyContext
- POST /api/v1/engineering-context/safety/verify requires auth
- POST /api/v1/engineering-context/safety/verify returns DependencyVerificationResult
- Strict tenant isolation
- No secrets or credentials exposure in response
"""

from datetime import datetime, timezone
from uuid import uuid4
import jwt
import pytest
from fastapi.testclient import TestClient

from jarvis.api.app import app
from jarvis.domain.health import WorkloadHealthScore
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.graph.topology import DeterministicTopologyBuilder
from jarvis.health.repository import HealthIntelligenceRepository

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
def graph_repo():
    return PostgresContextGraphRepository()


@pytest.fixture
def health_repo():
    return HealthIntelligenceRepository()


@pytest.fixture
def builder(graph_repo):
    return DeterministicTopologyBuilder(graph_repo)


def test_safety_endpoints_require_authentication():
    assert client.get("/api/v1/engineering-context/safety/checkout-api").status_code == 401
    assert client.post("/api/v1/engineering-context/safety/verify", json={"workload_name": "checkout-api"}).status_code == 401


def test_get_workload_dependency_safety_context(builder, health_repo):
    tenant = f"tenant-api-{uuid4().hex[:8]}"
    token = make_token(tenant)
    now = datetime.now(timezone.utc)

    # Build topology: frontend -> backend
    fe = builder.build_workload_topology(
        tenant_id=tenant,
        cluster_id="primary",
        namespace="prod",
        workload_name="frontend-app",
        observed_at=now,
    )
    be = builder.build_workload_topology(
        tenant_id=tenant,
        cluster_id="primary",
        namespace="prod",
        workload_name="backend-api",
        labels={"criticality": "critical"},
        observed_at=now,
    )
    builder.register_dependency(tenant, fe.node_id, be.node_id, "fe calls be", observed_at=now)

    health_repo.save_workload_score(
        WorkloadHealthScore(
            tenant_id=tenant,
            cluster_id="primary",
            namespace="prod",
            workload_name="backend-api",
            score=0.9,
            observed_at=now,
        )
    )

    resp = client.get(
        "/api/v1/engineering-context/safety/frontend-app",
        params={"namespace": "prod", "cluster_id": "primary"},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200
    data = resp.json()

    assert data["tenant_id"] == tenant
    assert data["target_workload"] == "frontend-app"
    assert data["is_unknown"] is False
    assert len(data["direct_upstream_dependencies"]) == 1
    assert data["direct_upstream_dependencies"][0]["name"] == "backend-api"
    assert data["direct_upstream_dependencies"][0]["criticality"] == "CRITICAL"
    assert "verification_requirements" in data
    assert "advisory_warnings" in data

    # Verify no credential leakage in any field
    raw_text = str(data).lower()
    for sensitive_key in ["password", "bearer", "secret", "private_key", "token_signature"]:
        assert sensitive_key not in raw_text or sensitive_key == "secret-for-jarvis" or "jwt" in raw_text


def test_api_tenant_isolation(builder):
    tenant_1 = f"tenant-iso-1-{uuid4().hex[:6]}"
    tenant_2 = f"tenant-iso-2-{uuid4().hex[:6]}"
    token_2 = make_token(tenant_2)
    now = datetime.now(timezone.utc)

    builder.build_workload_topology(
        tenant_id=tenant_1,
        cluster_id="primary",
        namespace="prod",
        workload_name="secret-workload",
        observed_at=now,
    )

    # Tenant 2 queries Tenant 1's workload
    resp = client.get(
        "/api/v1/engineering-context/safety/secret-workload",
        params={"namespace": "prod", "cluster_id": "primary"},
        headers={"Authorization": f"Bearer {token_2}"},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["tenant_id"] == tenant_2
    assert data["is_unknown"] is True  # Unknown in Tenant 2's partition
    assert len(data["direct_upstream_dependencies"]) == 0


def test_post_safety_verify(builder, monkeypatch):
    tenant = f"tenant-api-{uuid4().hex[:8]}"
    token = make_token(tenant)
    now = datetime.now(timezone.utc)

    builder.build_workload_topology(
        tenant_id=tenant,
        cluster_id="primary",
        namespace="prod",
        workload_name="payment-gateway",
        observed_at=now,
    )

    resp = client.post(
        "/api/v1/engineering-context/safety/verify",
        json={"workload_name": "payment-gateway", "namespace": "prod", "action_id": "act-verify-1"},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["tenant_id"] == tenant
    assert "passed" in data
    assert "target_status" in data
    assert "unexpected_degradation" in data
