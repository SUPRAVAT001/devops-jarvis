"""
Unit tests for Cross-Environment Intelligence REST API endpoints (M5 Phase 4).
"""

from datetime import datetime, timezone
from uuid import uuid4
import jwt
import pytest
from fastapi.testclient import TestClient

from jarvis.api.app import app
from jarvis.domain.graph import ChangeKind, ChangeRecord, ContextNode, NodeType
from jarvis.graph.repository import PostgresContextGraphRepository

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
def client():
    return TestClient(app)


@pytest.fixture
def graph_repo():
    return PostgresContextGraphRepository()


@pytest.fixture
def tenant():
    return f"tenant-api-{uuid4().hex[:8]}"


def test_get_change_lineage_api(client, graph_repo, tenant):
    now = datetime.now(timezone.utc)
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="t-1",
            workload_name="api-gateway",
            environment="staging",
            description="Staging deploy",
            metadata={"version": "v1.0.0"},
            changed_at=now,
        )
    )

    resp = client.get(
        "/api/v1/engineering-context/change-lineage/api-gateway",
        headers={"Authorization": f"Bearer {make_token(tenant)}"},
    )
    assert resp.status_code == 200
    assert isinstance(resp.json(), list)


def test_get_cross_environment_impact_api(client, graph_repo, tenant):
    now = datetime.now(timezone.utc)
    ch = graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="t-impact",
            workload_name="billing-api",
            environment="staging",
            description="Staging billing deploy",
            changed_at=now,
        )
    )

    resp = client.get(
        f"/api/v1/engineering-context/cross-environment-impact/{ch.change_id}?target_environment=production",
        headers={"Authorization": f"Bearer {make_token(tenant)}"},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["source_workload"] == "billing-api"
    assert "ADVISORY ONLY" in data["advisory_disclaimer"]


def test_get_environment_drift_api(client, graph_repo, tenant):
    now = datetime.now(timezone.utc)
    graph_repo.upsert_node(
        ContextNode(
            tenant_id=tenant,
            node_type=NodeType.WORKLOAD,
            external_id="c1/staging/drift-svc",
            name="drift-svc",
            environment="staging",
            observed_at=now,
        )
    )

    resp = client.get(
        "/api/v1/engineering-context/environment-drift?workload_name=drift-svc&source_env=staging&target_env=production",
        headers={"Authorization": f"Bearer {make_token(tenant)}"},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["workload_name"] == "drift-svc"
    assert "classification" in data


def test_get_change_correlations_api(client, tenant):
    resp = client.get(
        "/api/v1/engineering-context/change-correlations?observation_id=inc-1&workload_name=orders",
        headers={"Authorization": f"Bearer {make_token(tenant)}"},
    )
    assert resp.status_code == 200
    assert isinstance(resp.json(), list)


def test_get_unified_cross_environment_context_api(client, graph_repo, tenant):
    now = datetime.now(timezone.utc)
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="t-unified",
            workload_name="unified-svc",
            environment="staging",
            description="Staging deploy",
            changed_at=now,
        )
    )

    resp = client.get(
        "/api/v1/engineering-context/cross-environment/unified-svc",
        headers={"Authorization": f"Bearer {make_token(tenant)}"},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["target_workload"] == "unified-svc"
    assert "drifts" in data
    assert "lineages" in data


def test_lineage_api_with_image_digest(client, graph_repo, tenant):
    from datetime import timedelta
    now = datetime.now(timezone.utc)
    digest = "sha256:5555555555555555555555555555555555555555555555555555555555555555"
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="t-dig-1",
            workload_name="digest-svc",
            environment="development",
            description="Dev deploy",
            new_value="digest-svc:1.0.0",
            image_digest=digest,
            changed_at=now - timedelta(minutes=10),
        )
    )
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="t-dig-2",
            workload_name="digest-svc",
            environment="staging",
            description="Staging deploy",
            new_value="digest-svc:1.0.0",
            image_digest=digest,
            changed_at=now,
        )
    )

    resp = client.get(
        "/api/v1/engineering-context/change-lineage/digest-svc",
        headers={"Authorization": f"Bearer {make_token(tenant)}"},
    )
    assert resp.status_code == 200
    items = resp.json()
    assert len(items) >= 1
    assert items[0]["source_digest"] == digest
    assert items[0]["target_digest"] == digest
    assert items[0]["is_promotion"] is True
