"""
End-to-end integration test for Controlled Remediation Proposals (M2 Phase 4).

Proves the complete real operational loop against local infrastructure:
    OperationalEvent
          ↓
    CorrelationEngine
          ↓
    Incident
          ↓
    RCAEngine
          ↓
    RemediationProposal
          ↓
    IntentSchema
          ↓
    Deterministic Planner
          ↓
    Risk Engine
          ↓
    Policy Engine
          ↓
    Simulation
          ↓
    ExecutionController
          ↓
    Kubernetes (Minikube nginx workload in development namespace)
          ↓
    Verification (Ready pods)
          ↓
    Post-Remediation Incident Metadata Update.

Uses real PostgreSQL persistence, real Minikube Kubernetes cluster, and real FastAPI application.
"""

from datetime import datetime, timezone
import pytest
from starlette.testclient import TestClient

from uuid import uuid4
import jwt
from jarvis.api.app import app
from jarvis.db.models import (
    IncidentEvidenceModel,
    IncidentModel,
    OperationalEventModel,
    RCAAnalysisModel,
)
from jarvis.db.session import SessionLocal
from jarvis.domain.observability import EventSeverity, OperationalEventType

SECRET = "test-secret-for-jarvis-jwt-tests-32-bytes-min"


def make_token(tenant_id: str = "tenant-e2e-rem", user_id: str = "operator-e2e") -> str:
    return jwt.encode(
        {"sub": user_id, "tenant_id": tenant_id, "roles": ["operator"]},
        SECRET,
        algorithm="HS256",
    )


@pytest.fixture(autouse=True)
def setup_secret(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)


@pytest.mark.anyio
async def test_full_remediation_e2e_flow():
    tenant_id = f"tenant-e2e-rem-{uuid4().hex[:8]}"
    user_id = "operator-e2e"
    headers = {"Authorization": f"Bearer {make_token(tenant_id=tenant_id, user_id=user_id)}"}
    client = TestClient(app)

    # Clean up any leftover data for this tenant
    with SessionLocal() as session:
        inc_ids = [r[0] for r in session.query(IncidentModel.incident_id).filter(IncidentModel.tenant_id == tenant_id).all()]
        if inc_ids:
            session.query(IncidentEvidenceModel).filter(IncidentEvidenceModel.incident_id.in_(inc_ids)).delete(synchronize_session=False)
        session.query(RCAAnalysisModel).filter(RCAAnalysisModel.tenant_id == tenant_id).delete(synchronize_session=False)
        session.query(IncidentModel).filter(IncidentModel.tenant_id == tenant_id).delete(synchronize_session=False)
        session.query(OperationalEventModel).filter(OperationalEventModel.tenant_id == tenant_id).delete(synchronize_session=False)
        session.commit()

    # Step 1: Ingest operational events indicating failure on nginx in development
    now = datetime.now(timezone.utc)
    ev1_payload = {
        "source": "kubernetes",
        "environment": "development",
        "payload": {
            "name": "nginx-pod-crash-event",
            "reason": "BackOff",
            "message": "Back-off restarting failed container in pod nginx-7c8584857b-e2e",
            "type": "Warning",
            "involvedObject": {
                "kind": "Pod",
                "name": "nginx-7c8584857b-e2e",
                "namespace": "development",
            },
            "timestamp": now.isoformat(),
        },
    }
    r1 = client.post("/api/v1/observability/events/raw", json=ev1_payload, headers=headers)
    assert r1.status_code in {200, 201}, f"Failed ingesting event 1: {r1.text}"

    ev2_payload = {
        "source": "log",
        "environment": "development",
        "payload": {
            "message": "worker process 24 terminated with exit code 137 (OOMKilled) in workload nginx",
            "service": "nginx",
            "workload": "nginx",
            "namespace": "development",
            "timestamp": now.isoformat(),
            "level": "error",
        },
    }
    r2 = client.post("/api/v1/observability/events/raw", json=ev2_payload, headers=headers)
    assert r2.status_code in {200, 201}, f"Failed ingesting event 2: {r2.text}"

    # Step 2: Trigger deterministic event correlation -> Incident synthesized
    r_corr = client.post("/api/v1/incidents/correlate", headers=headers)
    assert r_corr.status_code == 200
    corr_data = r_corr.json()
    assert corr_data["synthesized_count"] >= 1
    incident_id = corr_data["incidents"][0]["incident_id"]

    # Step 3: Trigger RCA analysis -> Generates RootCauseProposal & RemediationProposal
    r_rca = client.post(f"/api/v1/incidents/{incident_id}/rca/analyze", headers=headers)
    assert r_rca.status_code == 200
    rca_data = r_rca.json()
    assert rca_data["incident_id"] == incident_id
    assert rca_data["remediation_proposal"] is not None
    proposal = rca_data["remediation_proposal"]
    proposal_id = proposal["remediation_id"]
    assert proposal["action_type"] in {"restart", "rollback", "deploy", "scale"}

    # Step 4: Verify proposal appears in GET /api/v1/incidents/{incident_id}/remediations
    r_list = client.get(f"/api/v1/incidents/{incident_id}/remediations", headers=headers)
    assert r_list.status_code == 200
    list_data = r_list.json()
    assert list_data["total"] >= 1
    assert list_data["items"][0]["remediation_id"] == proposal_id
    assert list_data["items"][0]["status"] == "proposed"

    # Step 5: Evaluate Remediation Proposal through M1 Deterministic Control Plane
    r_eval = client.post(
        f"/api/v1/incidents/{incident_id}/remediations/{proposal_id}/evaluate",
        headers=headers,
    )
    assert r_eval.status_code == 200
    eval_data = r_eval.json()
    assert eval_data["proposal_id"] == proposal_id
    assert eval_data["incident_id"] == incident_id
    assert eval_data["eligible"] is True
    assert eval_data["task_id"] is not None

    # Step 6: Verify proposal status after execution on Minikube
    # Since environment="development", risk is LOW, policy ALLOWs, simulation PASSes,
    # ExecutionController executes patch on Minikube, verifies Ready pods, status becomes SUCCEEDED
    assert eval_data["status"] == "succeeded"

    # Step 7: Verify parent incident was updated with remediation metadata (Phase 25)
    r_inc = client.get(f"/api/v1/incidents/{incident_id}", headers=headers)
    assert r_inc.status_code == 200
    inc_data = r_inc.json()
    # Incident status remains open/investigating/observing_recovery until observed telemetry verifies resolution
    assert inc_data["status"] in {"open", "investigating", "observing_recovery"}
    assert inc_data["status"] != "resolved"
    rem_meta = inc_data["metadata"].get("remediation", {})
    assert rem_meta.get("remediation_status") == "succeeded"
    assert rem_meta.get("proposal_id") == proposal_id
    assert rem_meta.get("task_id") == eval_data["task_id"]

    # Step 8: Verify idempotency on second evaluation
    r_eval_2 = client.post(
        f"/api/v1/incidents/{incident_id}/remediations/{proposal_id}/evaluate",
        headers=headers,
    )
    assert r_eval_2.status_code == 200
    eval_data_2 = r_eval_2.json()
    assert eval_data_2["task_id"] == eval_data["task_id"]
    assert eval_data_2["status"] == "succeeded"
