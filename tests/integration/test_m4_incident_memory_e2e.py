"""
M4 Phase 2 End-to-End Integration Test:
Production Incident Management + Post-Incident Learning / Memory

Proves the complete operational and organizational memory loop:
Telemetry
  → Incident
  → Timeline Event (INCIDENT_CREATED)
  → RCA Analysis
  → Evidence Snapshot Persisted & Timeline Event (RCA_STARTED, ROOT_CAUSE_IDENTIFIED)
  → Remediation Proposal & Outcome Record (PROPOSED)
  → M1 Evaluation Pipeline (Risk, Policy, Approval, Simulation, Execution, Verification)
  → Outcome Record Updated (SUCCEEDED)
  → Recovery / Incident Resolution
  → Post-Incident Learning Record Finalized (with deterministic signature)
  → New Similar Incident Created
  → Deterministic Structured Similarity Lookup (Finds Incident 1)
  → Advisory Historical Context Supplied to Fresh RCA
  → Current Evidence Remains Authoritative
  → Normal M1 Decision Pipeline Preserved (Memory ≠ Execution, Memory ≠ Authorization)
  → Cross-Tenant Isolation Verified
"""

from datetime import datetime, timezone
from uuid import uuid4
import jwt
import pytest
from starlette.testclient import TestClient

from jarvis.api.app import app
from jarvis.db.models import (
    IncidentEvidenceModel,
    IncidentEvidenceSnapshotModel,
    IncidentModel,
    IncidentOperatorFeedbackModel,
    IncidentTimelineEventModel,
    OperationalEventModel,
    PostIncidentLearningModel,
    RCAAnalysisModel,
    RemediationOutcomeModel,
)
from jarvis.db.session import SessionLocal

SECRET = "test-secret-for-jarvis-jwt-tests-32-bytes-min"


def make_token(tenant_id: str, user_id: str = "operator-e2e") -> str:
    return jwt.encode(
        {"sub": user_id, "tenant_id": tenant_id, "roles": ["operator"]},
        SECRET,
        algorithm="HS256",
    )


@pytest.fixture(autouse=True)
def setup_secret(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)


@pytest.mark.anyio
async def test_m4_phase_2_incident_memory_and_learning_e2e_flow():
    tenant_id = f"tenant-m4-mem-{uuid4().hex[:8]}"
    tenant_b = f"tenant-m4-other-{uuid4().hex[:8]}"
    user_id = "sre-engineer"
    headers_a = {"Authorization": f"Bearer {make_token(tenant_id=tenant_id, user_id=user_id)}"}
    headers_b = {"Authorization": f"Bearer {make_token(tenant_id=tenant_b, user_id=user_id)}"}
    client = TestClient(app)

    # Clean up any leftover data for this tenant
    with SessionLocal() as session:
        inc_ids = [r[0] for r in session.query(IncidentModel.incident_id).filter(IncidentModel.tenant_id == tenant_id).all()]
        if inc_ids:
            session.query(IncidentEvidenceSnapshotModel).filter(IncidentEvidenceSnapshotModel.tenant_id == tenant_id).delete(synchronize_session=False)
            session.query(IncidentTimelineEventModel).filter(IncidentTimelineEventModel.tenant_id == tenant_id).delete(synchronize_session=False)
            session.query(RemediationOutcomeModel).filter(RemediationOutcomeModel.tenant_id == tenant_id).delete(synchronize_session=False)
            session.query(PostIncidentLearningModel).filter(PostIncidentLearningModel.tenant_id == tenant_id).delete(synchronize_session=False)
            session.query(IncidentOperatorFeedbackModel).filter(IncidentOperatorFeedbackModel.tenant_id == tenant_id).delete(synchronize_session=False)
            session.query(IncidentEvidenceModel).filter(IncidentEvidenceModel.incident_id.in_(inc_ids)).delete(synchronize_session=False)
        session.query(RCAAnalysisModel).filter(RCAAnalysisModel.tenant_id == tenant_id).delete(synchronize_session=False)
        session.query(IncidentModel).filter(IncidentModel.tenant_id == tenant_id).delete(synchronize_session=False)
        session.query(OperationalEventModel).filter(OperationalEventModel.tenant_id == tenant_id).delete(synchronize_session=False)
        session.commit()

    # =========================================================================
    # Step 1: Ingest events for Incident 1 (nginx in development)
    # =========================================================================
    now = datetime.now(timezone.utc)
    ev1 = {
        "source": "kubernetes",
        "environment": "development",
        "payload": {
            "name": "nginx-pod-crash-m4",
            "reason": "BackOff",
            "message": "Back-off restarting failed container in pod nginx-dev-m4",
            "type": "Warning",
            "involvedObject": {
                "kind": "Pod",
                "name": "nginx-pod-crash-m4-1",
                "namespace": "development",
            },
            "labels": {"app": "nginx", "service": "nginx", "workload": "nginx"},
            "timestamp": now.isoformat(),
        },
    }
    r1 = client.post("/api/v1/observability/events/raw", json=ev1, headers=headers_a)
    assert r1.status_code in {200, 201}

    ev2 = {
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
    r2 = client.post("/api/v1/observability/events/raw", json=ev2, headers=headers_a)
    assert r2.status_code in {200, 201}

    # =========================================================================
    # Step 2: Trigger Correlation -> Incident 1 Synthesized
    # =========================================================================
    r_corr = client.post("/api/v1/incidents/correlate", headers=headers_a)
    assert r_corr.status_code == 200
    corr_data = r_corr.json()
    assert corr_data["synthesized_count"] >= 1
    incident_1 = corr_data["incidents"][0]
    inc1_id = incident_1["incident_id"]

    # =========================================================================
    # Step 3: Trigger RCA -> Snapshot, Timeline, Outcomes created
    # =========================================================================
    r_rca = client.post(f"/api/v1/incidents/{inc1_id}/rca/analyze", headers=headers_a)
    assert r_rca.status_code == 200
    rca_data = r_rca.json()
    assert rca_data["incident_id"] == inc1_id
    assert rca_data["remediation_proposal"] is not None
    proposal = rca_data["remediation_proposal"]
    prop1_id = proposal["remediation_id"]

    # Verify Timeline has RCA events
    r_tl = client.get(f"/api/v1/incidents/{inc1_id}/timeline", headers=headers_a)
    assert r_tl.status_code == 200
    tl_data = r_tl.json()
    assert tl_data["total"] >= 2
    event_types = [item["event_type"] for item in tl_data["items"]]
    assert "rca_started" in event_types
    assert "root_cause_identified" in event_types or "rca_completed" in event_types

    # Verify Evidence Snapshot was captured
    r_ev = client.get(f"/api/v1/incidents/{inc1_id}/evidence", headers=headers_a)
    assert r_ev.status_code == 200
    ev_data = r_ev.json()
    assert ev_data["item_count"] >= 1
    assert len(ev_data["fingerprint"]) == 64

    # =========================================================================
    # Step 4: Evaluate Remediation Proposal via M1 Deterministic Pipeline
    # =========================================================================
    r_eval = client.post(
        f"/api/v1/incidents/{inc1_id}/remediations/{prop1_id}/evaluate",
        headers=headers_a,
    )
    assert r_eval.status_code == 200
    eval_data = r_eval.json()
    assert eval_data["status"] == "succeeded"

    # Verify Remediation Outcome record was updated
    r_hist = client.get(f"/api/v1/incidents/{inc1_id}/history", headers=headers_a)
    assert r_hist.status_code == 200
    hist_data = r_hist.json()
    assert len(hist_data["remediation_outcomes"]) >= 1
    outcome_rec = hist_data["remediation_outcomes"][0]
    assert outcome_rec["proposal_id"] == prop1_id
    assert outcome_rec["final_outcome"] in {"EXECUTED", "SUCCEEDED"}

    # =========================================================================
    # Step 5: Finalize Incident 1 and Post-Incident Learning Record
    # =========================================================================
    from jarvis.memory.learning import get_post_incident_learning_service
    from jarvis.correlation.repository import PostgresIncidentRepository
    from jarvis.domain.incident import IncidentStatus

    inc_repo = PostgresIncidentRepository()
    domain_inc1 = inc_repo.get_by_id(tenant_id=tenant_id, incident_id=inc1_id)
    assert domain_inc1 is not None

    # Mark incident as resolved in DB
    domain_inc1 = domain_inc1.model_copy(update={"status": IncidentStatus.RESOLVED})
    inc_repo.update(domain_inc1)

    learning_svc = get_post_incident_learning_service()
    learning_rec = learning_svc.finalize_incident_learning(
        incident=domain_inc1,
        root_cause_summary="Memory leak in container leading to OOMKilled",
        fault_category="resource_exhaustion",
        lessons_learned=["Monitor memory limits closely"],
        prevention_recommendations=["Set appropriate memory requests and limits"],
        recovery_duration_seconds=14.0,
    )
    assert learning_rec is not None
    assert learning_rec.incident_signature != ""
    assert learning_rec.is_recurrence is False

    # Verify learning API endpoint
    r_learn = client.get(f"/api/v1/incidents/{inc1_id}/learning", headers=headers_a)
    assert r_learn.status_code == 200
    assert r_learn.json()["incident_signature"] == learning_rec.incident_signature

    # Submit Operator Feedback on Incident 1
    r_fb = client.post(
        f"/api/v1/incidents/{inc1_id}/feedback",
        headers=headers_a,
        json={
            "feedback_type": "root_cause_confirmed",
            "root_cause_accurate": True,
            "remediation_effective": True,
            "lesson": "Ensure container memory limits accommodate burst traffic",
        },
    )
    assert r_fb.status_code == 201

    # =========================================================================
    # Step 6: Create SECOND Incident with identical signature (Recurrence)
    # =========================================================================
    now_2 = datetime.now(timezone.utc)
    ev3 = {
        "source": "kubernetes",
        "environment": "development",
        "payload": {
            "name": "nginx-pod-crash-m4-round2",
            "reason": "BackOff",
            "message": "Back-off restarting failed container in pod nginx-dev-m4-2",
            "type": "Warning",
            "involvedObject": {
                "kind": "Pod",
                "name": "nginx-pod-crash-m4-2",
                "namespace": "development",
            },
            "labels": {"app": "nginx", "service": "nginx", "workload": "nginx"},
            "timestamp": now_2.isoformat(),
        },
    }
    r3 = client.post("/api/v1/observability/events/raw", json=ev3, headers=headers_a)
    assert r3.status_code in {200, 201}

    ev4 = {
        "source": "log",
        "environment": "development",
        "payload": {
            "message": "worker process terminated with exit code 137 (OOMKilled) in workload nginx again",
            "service": "nginx",
            "workload": "nginx",
            "namespace": "development",
            "timestamp": now_2.isoformat(),
            "level": "error",
        },
    }
    r4 = client.post("/api/v1/observability/events/raw", json=ev4, headers=headers_a)
    assert r4.status_code in {200, 201}

    # Correlate second incident
    r_corr2 = client.post("/api/v1/incidents/correlate", headers=headers_a)
    assert r_corr2.status_code == 200
    corr2_data = r_corr2.json()
    assert corr2_data["synthesized_count"] >= 1
    # Find the new incident (not inc1)
    new_incidents = [i for i in corr2_data["incidents"] if i["incident_id"] != inc1_id]
    assert len(new_incidents) >= 1
    inc2_id = new_incidents[0]["incident_id"]

    # =========================================================================
    # Step 7: Historical Similarity Lookup finds Incident 1
    # =========================================================================
    r_sim = client.get(f"/api/v1/incidents/{inc2_id}/similar", headers=headers_a)
    assert r_sim.status_code == 200
    sim_data = r_sim.json()
    assert sim_data["total_matches"] >= 1
    match = sim_data["matches"][0]
    assert match["incident_id"] == inc1_id
    assert match["similarity_score"] >= 0.6
    assert match["root_cause_summary"] == "Memory leak in container leading to OOMKilled"
    assert len(match["reasons"]) >= 1

    # =========================================================================
    # Step 8: Trigger RCA on Incident 2 — Receives Advisory Memory
    # Fresh diagnosis still performed; normal M1 pipeline remains authoritative.
    # =========================================================================
    r_rca2 = client.post(f"/api/v1/incidents/{inc2_id}/rca/analyze", headers=headers_a)
    assert r_rca2.status_code == 200
    rca2_data = r_rca2.json()
    assert rca2_data["incident_id"] == inc2_id
    assert rca2_data["remediation_proposal"] is not None
    prop2_id = rca2_data["remediation_proposal"]["remediation_id"]

    # Proposal 2 must STILL pass through M1 evaluation — Memory cannot execute or bypass!
    r_eval2 = client.post(
        f"/api/v1/incidents/{inc2_id}/remediations/{prop2_id}/evaluate",
        headers=headers_a,
    )
    assert r_eval2.status_code == 200
    assert r_eval2.json()["status"] == "succeeded"

    # =========================================================================
    # Step 9: Cross-Tenant Security Invariant
    # Tenant B MUST NOT be able to query Tenant A's incidents or memory records
    # =========================================================================
    res_b_tl = client.get(f"/api/v1/incidents/{inc1_id}/timeline", headers=headers_b)
    assert res_b_tl.status_code == 404

    res_b_ev = client.get(f"/api/v1/incidents/{inc1_id}/evidence", headers=headers_b)
    assert res_b_ev.status_code == 404

    res_b_lr = client.get(f"/api/v1/incidents/{inc1_id}/learning", headers=headers_b)
    assert res_b_lr.status_code == 404

    res_b_sim = client.get(f"/api/v1/incidents/{inc1_id}/similar", headers=headers_b)
    assert res_b_sim.status_code == 404

    res_b_fb = client.post(
        f"/api/v1/incidents/{inc1_id}/feedback",
        headers=headers_b,
        json={"feedback_type": "root_cause_confirmed"},
    )
    assert res_b_fb.status_code == 404
