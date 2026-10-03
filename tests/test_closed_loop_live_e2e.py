"""
Live Closed-Loop Self-Healing E2E Test (M2 Phase 5).

Executes both live scenarios against real PostgreSQL and real Minikube cluster:
Scenario 1: Full Closed-Loop Recovery (Happy Path)
    OperationalEvent -> Correlate -> Incident -> RCA -> RemediationProposal ->
    M1 Governance -> Minikube Execution -> Verification -> Observation State ->
    Telemetry Verification -> Sustained Recovery Window -> Incident RESOLVED.

Scenario 2: Flapping & Loop Protection (Escalation Path)
    Incident -> Remediation Execution -> Recurring Failure during Observation ->
    Recurrence Detection -> Bounded Attempts -> Exhaustion -> Incident ESCALATED.
"""

from datetime import datetime, timezone, timedelta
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
    RecoveryObservationModel,
)
from jarvis.db.session import SessionLocal
from jarvis.domain.recovery import RecoveryStatus
from jarvis.domain.incident import IncidentStatus

SECRET = "test-secret-for-jarvis-jwt-tests-32-bytes-min"


def make_token(tenant_id: str, user_id: str = "operator-closed-loop") -> str:
    return jwt.encode(
        {"sub": user_id, "tenant_id": tenant_id, "roles": ["operator"]},
        SECRET,
        algorithm="HS256",
    )


@pytest.fixture(autouse=True)
def setup_secret(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)


@pytest.mark.anyio
async def test_live_closed_loop_sustained_recovery_e2e():
    """Scenario 1: Live end-to-end sustained recovery on Minikube development/nginx."""
    tenant_id = f"tenant-live-cl-{uuid4().hex[:8]}"
    headers = {"Authorization": f"Bearer {make_token(tenant_id=tenant_id)}"}
    client = TestClient(app)

    # 1. Ingest operational failure telemetry
    now = datetime.now(timezone.utc)
    ev_crash = {
        "source": "kubernetes",
        "environment": "development",
        "payload": {
            "name": "nginx-live-crash",
            "reason": "CrashLoopBackOff",
            "message": "Back-off restarting failed container in pod nginx-live-e2e",
            "type": "Warning",
            "involvedObject": {
                "kind": "Pod",
                "name": "nginx-live-e2e",
                "namespace": "development",
            },
            "timestamp": now.isoformat(),
        },
    }
    r = client.post("/api/v1/observability/events/raw", json=ev_crash, headers=headers)
    assert r.status_code in {200, 201}

    ev_log = {
        "source": "log",
        "environment": "development",
        "payload": {
            "message": "worker process terminated with exit code 137 (OOMKilled) in workload nginx",
            "service": "nginx",
            "workload": "nginx",
            "namespace": "development",
            "timestamp": now.isoformat(),
            "level": "error",
        },
    }
    r = client.post("/api/v1/observability/events/raw", json=ev_log, headers=headers)
    assert r.status_code in {200, 201}

    # 2. Correlate into an Incident
    r_corr = client.post("/api/v1/incidents/correlate", headers=headers)
    assert r_corr.status_code == 200
    corr_data = r_corr.json()
    assert corr_data["synthesized_count"] >= 1
    incident_id = corr_data["incidents"][0]["incident_id"]

    # 3. Trigger RCA
    r_rca = client.post(f"/api/v1/incidents/{incident_id}/rca/analyze", headers=headers)
    assert r_rca.status_code == 200
    rca_data = r_rca.json()
    proposal = rca_data["remediation_proposal"]
    proposal_id = proposal["remediation_id"]

    # 4. Evaluate and execute remediation through M1 control plane
    r_eval = client.post(
        f"/api/v1/incidents/{incident_id}/remediations/{proposal_id}/evaluate",
        headers=headers,
    )
    assert r_eval.status_code == 200
    eval_data = r_eval.json()
    assert eval_data["status"] == "succeeded"

    # 5. Core Invariant Check: Incident must NOT be resolved merely because execution succeeded!
    r_inc = client.get(f"/api/v1/incidents/{incident_id}", headers=headers)
    assert r_inc.status_code == 200
    inc_data = r_inc.json()
    assert inc_data["status"] == "observing_recovery"
    assert inc_data["status"] != "resolved"

    # 6. Verify observation state exists in recovery API
    r_rec = client.get(f"/api/v1/incidents/{incident_id}/recovery", headers=headers)
    assert r_rec.status_code == 200
    rec_data = r_rec.json()
    assert rec_data["status"] == "observing"
    assert rec_data["attempt_number"] == 1
    assert rec_data["max_attempts"] == 3
    assert rec_data["observation_window_seconds"] > 0
    assert "workload_ready" in rec_data["expected_recovery_signals"]

    # 7. Evaluate recovery while window has elapsed (simulate window elapsed for deterministic test)
    with SessionLocal() as session:
        obs_row = session.query(RecoveryObservationModel).filter(
            RecoveryObservationModel.incident_id == incident_id
        ).first()
        assert obs_row is not None
        # Backdate deadline to simulate window elapsed with sustained health
        obs_row.deadline = datetime.now(timezone.utc) - timedelta(seconds=10)
        session.commit()

    # 8. Evaluate recovery via API
    r_eval_rec = client.post(f"/api/v1/incidents/{incident_id}/recovery/evaluate", headers=headers)
    assert r_eval_rec.status_code == 200
    eval_rec_data = r_eval_rec.json()
    assert eval_rec_data["status"] == "recovered"
    assert eval_rec_data["sustained"] is True
    assert eval_rec_data["recurrence_detected"] is False

    # 9. Verify Incident is now RESOLVED after sustained recovery
    r_inc_final = client.get(f"/api/v1/incidents/{incident_id}", headers=headers)
    assert r_inc_final.status_code == 200
    assert r_inc_final.json()["status"] == "resolved"

    # 10. Idempotency test: subsequent recovery evaluations do not alter terminal resolved state
    r_eval_rec_2 = client.post(f"/api/v1/incidents/{incident_id}/recovery/evaluate", headers=headers)
    assert r_eval_rec_2.status_code == 200
    assert r_eval_rec_2.json()["status"] == "recovered"


@pytest.mark.anyio
async def test_live_flapping_loop_protection_escalation_e2e():
    """Scenario 2: Recurring failure during observation triggers loop protection and escalates."""
    tenant_id = f"tenant-live-flap-{uuid4().hex[:8]}"
    headers = {"Authorization": f"Bearer {make_token(tenant_id=tenant_id)}"}
    client = TestClient(app)

    now = datetime.now(timezone.utc)
    ev_crash = {
        "source": "kubernetes",
        "environment": "development",
        "payload": {
            "name": "nginx-flapping-crash",
            "reason": "OOMKilled",
            "message": "container oom killed repeatedly in pod nginx-flap",
            "type": "Warning",
            "involvedObject": {
                "kind": "Pod",
                "name": "nginx-flap",
                "namespace": "development",
            },
            "timestamp": now.isoformat(),
        },
    }
    client.post("/api/v1/observability/events/raw", json=ev_crash, headers=headers)

    r_corr = client.post("/api/v1/incidents/correlate", headers=headers)
    assert r_corr.status_code == 200
    incident_id = r_corr.json()["incidents"][0]["incident_id"]

    # Trigger RCA and execute remediation
    r_rca = client.post(f"/api/v1/incidents/{incident_id}/rca/analyze", headers=headers)
    proposal_id = r_rca.json()["remediation_proposal"]["remediation_id"]

    r_eval = client.post(
        f"/api/v1/incidents/{incident_id}/remediations/{proposal_id}/evaluate",
        headers=headers,
    )
    assert r_eval.status_code == 200
    assert r_eval.json()["status"] == "succeeded"

    # Simulate attempt 3 (maximum attempts exhausted)
    with SessionLocal() as session:
        obs_row = session.query(RecoveryObservationModel).filter(
            RecoveryObservationModel.incident_id == incident_id
        ).first()
        assert obs_row is not None
        obs_row.attempt_number = 3
        session.commit()

    # Ingest recurring failure event during observation (strictly after observation started)
    recurrence_time = datetime.now(timezone.utc) + timedelta(seconds=5)
    ev_recurrence = {
        "source": "kubernetes",
        "environment": "development",
        "payload": {
            "metadata": {"uid": f"uid-k8s-rec-{uuid4().hex[:8]}"},
            "name": "nginx-recurrence-crash",
            "reason": "OOMKilled",
            "message": "container oom killed repeatedly in pod nginx-flap (recurrence observed)",
            "type": "Warning",
            "involvedObject": {
                "kind": "Pod",
                "name": "nginx-flap",
                "namespace": "development",
            },
            "timestamp": recurrence_time.isoformat(),
        },
    }
    r_ev_rec = client.post("/api/v1/observability/events/raw", json=ev_recurrence, headers=headers)
    assert r_ev_rec.status_code in {200, 201}

    # Evaluate recovery -> should detect recurrence + attempts exhausted -> ESCALATED
    r_eval_rec = client.post(f"/api/v1/incidents/{incident_id}/recovery/evaluate", headers=headers)
    assert r_eval_rec.status_code == 200
    eval_rec_data = r_eval_rec.json()
    assert eval_rec_data["status"] in {"recurrence_detected", "escalated"}
    assert eval_rec_data["escalated"] is True

    # Verify incident is marked ESCALATED
    r_inc = client.get(f"/api/v1/incidents/{incident_id}", headers=headers)
    assert r_inc.status_code == 200
    assert r_inc.json()["status"] == "escalated"

    # Verify escalation status endpoint
    r_esc = client.get(f"/api/v1/incidents/{incident_id}/escalation", headers=headers)
    assert r_esc.status_code == 200
    esc_data = r_esc.json()
    assert esc_data["is_escalated"] is True
    assert esc_data["incident_status"] == "escalated"
    assert "attempts" in esc_data["escalation_reason"].lower() or "limit" in esc_data["escalation_reason"].lower()
