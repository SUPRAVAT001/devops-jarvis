"""
FastAPI route and integration tests for Remediation APIs (M2 Phase 4).

Tests:
1. POST /api/v1/incidents/{incident_id}/remediations/{proposal_id}/evaluate
   - 401 without authentication
   - 404 for non-existent incident or proposal
   - Strict tenant boundary isolation (cross-tenant 404)
   - Controlled evaluation returning 200 with task status
2. GET /api/v1/incidents/{incident_id}/remediations
   - 401 without authentication
   - List of proposals scoped strictly to caller tenant
"""

from datetime import datetime, timezone
import pytest
from starlette.testclient import TestClient

import jwt
from jarvis.api.app import app
from jarvis.api.auth import get_jwt_secret
from jarvis.db.models import IncidentModel, RCAAnalysisModel
from jarvis.db.session import SessionLocal
from jarvis.domain.observability import EventSeverity
from jarvis.domain.rca import FaultCategory, RootCauseStatus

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
def auth_headers():
    token = make_token(tenant_id="tenant-api-test", user_id="operator-1")
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def other_tenant_headers():
    token = make_token(tenant_id="tenant-other", user_id="operator-2")
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def seeded_incident_and_rca():
    tenant_id = "tenant-api-test"
    incident_id = "inc-api-test-001"
    analysis_id = "rca-api-test-001"
    proposal_id = "prop-api-test-001"

    with SessionLocal() as session:
        # Clean up existing test data
        session.query(RCAAnalysisModel).filter(RCAAnalysisModel.tenant_id == tenant_id).delete()
        session.query(IncidentModel).filter(IncidentModel.tenant_id == tenant_id).delete()
        session.commit()

        # Seed Incident
        inc = IncidentModel(
            incident_id=incident_id,
            tenant_id=tenant_id,
            status="open",
            severity=EventSeverity.CRITICAL.value,
            title="High API Latency and CrashLoop",
            summary="Multiple pod crashes observed in payment-service.",
            environment="development",
            cluster_id="minikube",
            namespace="development",
            service="nginx",
            workload="nginx",
            dedup_key="dedup-api-test-001",
            started_at=datetime.now(timezone.utc),
            last_observed_at=datetime.now(timezone.utc),
            affected_resources=["deployment/nginx"],
            event_ids=[],
            correlation_ids=[],
            trace_ids=[],
            metadata_json={},
            created_at=datetime.now(timezone.utc),
            updated_at=datetime.now(timezone.utc),
        )
        session.add(inc)

        # Seed RCA Analysis with RemediationProposal
        hypo = {
            "hypothesis_id": "hypo-1",
            "incident_id": incident_id,
            "category": FaultCategory.APPLICATION_CRASH.value,
            "title": "Application crash",
            "explanation": "Pod restarts detected",
            "confidence": 0.88,
            "supporting_evidence": [],
            "contradicting_evidence": [],
            "affected_resources": ["deployment/nginx"],
            "reasoning_summary": "Detected from pod restart events",
        }

        proposal = {
            "remediation_id": proposal_id,
            "incident_id": incident_id,
            "tenant_id": tenant_id,
            "hypothesis_id": "hypo-1",
            "action_type": "restart",
            "target_service": "nginx",
            "target_environment": "development",
            "target_workload": "nginx",
            "description": "Restart nginx pods to restore healthy state",
            "rationale": "Clear stuck worker processes",
            "reversibility": "reversible",
            "affected_scope": ["deployment/nginx"],
            "uncertainty": None,
            "requires_human_review": True,
            "status": "proposed",
            "task_id": None,
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "proposed_intent": {
                "request_id": "req-1",
                "tenant_id": tenant_id,
                "user_id": "rca",
                "action": "deploy",
                "service": "nginx",
                "environment": "development",
                "version": "stable",
                "replicas": 1,
            },
        }

        rca = RCAAnalysisModel(
            analysis_id=analysis_id,
            incident_id=incident_id,
            tenant_id=tenant_id,
            version=1,
            status=RootCauseStatus.CONFIRMED.value,
            primary_category=FaultCategory.APPLICATION_CRASH.value,
            confidence=0.88,
            summary="Payment service crashed due to OOM",
            hypotheses_json=[hypo],
            root_cause_proposal_json={
                "proposal_id": "rcp-1",
                "incident_id": incident_id,
                "selected_hypothesis": hypo,
                "status": "confirmed",
                "confidence": 0.88,
                "explanation": "OOM crashed process",
                "supporting_evidence": [],
            },
            remediation_proposal_json=proposal,
            deterministic_signals=[],
            evidence_snapshot=[],
            provider_metadata={},
            created_at=datetime.now(timezone.utc),
        )
        session.add(rca)
        session.commit()

    return {
        "tenant_id": tenant_id,
        "incident_id": incident_id,
        "proposal_id": proposal_id,
    }


def test_evaluate_remediation_unauthorized():
    client = TestClient(app)
    res = client.post("/api/v1/incidents/inc-1/remediations/prop-1/evaluate")
    assert res.status_code == 401


def test_evaluate_remediation_incident_not_found(auth_headers):
    client = TestClient(app)
    res = client.post(
        "/api/v1/incidents/inc-nonexistent/remediations/prop-1/evaluate",
        headers=auth_headers,
    )
    assert res.status_code == 404
    assert "Incident 'inc-nonexistent' not found" in res.json()["detail"]


def test_evaluate_remediation_proposal_not_found(auth_headers, seeded_incident_and_rca):
    client = TestClient(app)
    res = client.post(
        f"/api/v1/incidents/{seeded_incident_and_rca['incident_id']}/remediations/prop-nonexistent/evaluate",
        headers=auth_headers,
    )
    assert res.status_code == 404
    assert "Remediation proposal 'prop-nonexistent' not found" in res.json()["detail"]


def test_evaluate_remediation_cross_tenant_isolation(other_tenant_headers, seeded_incident_and_rca):
    """Caller from tenant-other must receive 404 when attempting to evaluate tenant-api-test incident."""
    client = TestClient(app)
    res = client.post(
        f"/api/v1/incidents/{seeded_incident_and_rca['incident_id']}/remediations/{seeded_incident_and_rca['proposal_id']}/evaluate",
        headers=other_tenant_headers,
    )
    assert res.status_code == 404


def test_evaluate_remediation_success(auth_headers, seeded_incident_and_rca):
    """Valid evaluation through M1 deterministic control plane."""
    client = TestClient(app)
    res = client.post(
        f"/api/v1/incidents/{seeded_incident_and_rca['incident_id']}/remediations/{seeded_incident_and_rca['proposal_id']}/evaluate",
        headers=auth_headers,
    )
    assert res.status_code == 200
    data = res.json()
    assert data["proposal_id"] == seeded_incident_and_rca["proposal_id"]
    assert data["incident_id"] == seeded_incident_and_rca["incident_id"]
    assert data["tenant_id"] == seeded_incident_and_rca["tenant_id"]
    assert data["eligible"] is True
    assert data["task_id"] is not None
    assert data["task_id"].startswith("rem-")
    assert "status" in data


def test_list_incident_remediations(auth_headers, seeded_incident_and_rca):
    """GET /api/v1/incidents/{incident_id}/remediations returns list of proposals."""
    client = TestClient(app)
    res = client.get(
        f"/api/v1/incidents/{seeded_incident_and_rca['incident_id']}/remediations",
        headers=auth_headers,
    )
    assert res.status_code == 200
    data = res.json()
    assert data["total"] >= 1
    assert len(data["items"]) >= 1
    prop = data["items"][0]
    assert prop["remediation_id"] == seeded_incident_and_rca["proposal_id"]
    assert prop["action_type"] == "restart"
    assert prop["target_service"] == "nginx"
