"""
M7 Phase 5 — Full Lifecycle End-to-End Integration Tests.

Validates the complete 10-step progressive delivery lifecycle:
1. Create a rollout through the authenticated REST API.
2. Persist its state in PostgreSQL.
3. Schedule work through the durable operational queue (PostgresOperationalWorkQueue).
4. Acquire work using the existing lease mechanism (ControlLoopWorker).
5. Collect controlled comparative telemetry.
6. Evaluate stage safety deterministically.
7. Enforce dwell and evidence gates.
8. Progress, pause, or abort through governed state transitions.
9. Enqueue and process recovery through the 5-step sequence.
10. Verify terminal state, transition audit history, idempotency, and strict tenant isolation.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch
from uuid import uuid4
import jwt
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import update

from jarvis.api.app import app
from jarvis.db.models import ControlLoopEventModel
from jarvis.db.session import SessionLocal
from jarvis.api.dependencies import get_canary_coordinator, get_canary_repository
from jarvis.canary.coordinator import CanaryRolloutCoordinator
from jarvis.canary.evaluator import CanaryEvaluator
from jarvis.canary.policy import RolloutPolicyConfig
from jarvis.canary.repository import PostgresCanaryRolloutRepository
from jarvis.canary.telemetry import (
    CanaryTelemetryCollector,
    ComparativeTelemetryEvidence,
    WorkloadMetricPoint,
)
from jarvis.control_loop.events import (
    ControlLoopEvent,
    ControlLoopEventStatus,
    ControlLoopEventType,
    EventPriority,
)
from jarvis.control_loop.queue import PostgresOperationalWorkQueue
from jarvis.control_loop.worker import ControlLoopWorker
from jarvis.domain.canary import (
    CanaryRollout,
    ObservationWindowConfig,
    RolloutStage,
    RolloutState,
    RoutingCapability,
    RoutingVerificationStatus,
    StageDecision,
)
from jarvis.recovery.evaluator import RecoveryEvaluator

SECRET = "test-secret-for-jarvis-jwt-tests-32-bytes-min"


def make_token(tenant_id: str, user_id: str = "operator-1") -> str:
    return jwt.encode(
        {"sub": user_id, "tenant_id": tenant_id, "roles": ["operator"]},
        SECRET,
        algorithm="HS256",
    )


@pytest.fixture(autouse=True)
def setup_secret(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)


@pytest.fixture
def test_tenant_a():
    return f"tenant-e2e-a-{uuid4().hex[:8]}"


@pytest.fixture
def test_tenant_b():
    return f"tenant-e2e-b-{uuid4().hex[:8]}"


@pytest.fixture
def repo():
    return PostgresCanaryRolloutRepository()


@pytest.fixture
def queue():
    return PostgresOperationalWorkQueue()


@pytest.fixture
def mock_telemetry():
    collector = MagicMock(spec=CanaryTelemetryCollector)
    return collector


@pytest.fixture
def mock_recovery_eval():
    evaluator = MagicMock(spec=RecoveryEvaluator)
    evaluator._default_k8s_workload_checker.return_value = {
        "healthy": True,
        "replicas": 3,
        "ready_replicas": 3,
        "updated_replicas": 3,
        "available_replicas": 3,
        "workload_type": "Deployment",
        "error": None,
    }
    return evaluator


@pytest.fixture
def coordinator(repo, queue, mock_telemetry, mock_recovery_eval):
    return CanaryRolloutCoordinator(
        rollout_repo=repo,
        queue=queue,
        telemetry_collector=mock_telemetry,
        evaluator=CanaryEvaluator(),
        recovery_evaluator=mock_recovery_eval,
    )


@pytest.fixture
def client(repo, coordinator):
    app.dependency_overrides[get_canary_repository] = lambda: repo
    app.dependency_overrides[get_canary_coordinator] = lambda: coordinator
    c = TestClient(app)
    yield c
    app.dependency_overrides.clear()


def test_canary_e2e_full_lifecycle_progression(
    client,
    repo,
    queue,
    coordinator,
    mock_telemetry,
    test_tenant_a,
):
    """
    Exercise full progressive delivery lifecycle:
    API Creation -> PostgreSQL Persistence -> Work Queue Scheduling ->
    Lease Acquisition -> Controlled Telemetry -> Stage Safety -> Dwell Enforcement ->
    Governed Advancement -> Audit Trail Verification.
    """
    token_a = make_token(tenant_id=test_tenant_a)
    headers_a = {"Authorization": f"Bearer {token_a}"}

    # 1. Create a rollout through the authenticated API
    create_payload = {
        "workload_name": "checkout-svc",
        "target_image": "checkout-svc:2.2.0",
        "stable_image": "checkout-svc:2.1.0",
        "namespace": "development",
        "cluster": "minikube",
        "environment": "development",
        "dwell_seconds": 60,
        "min_samples": 20,
    }
    res = client.post("/api/v1/canary/rollouts", json=create_payload, headers=headers_a)
    assert res.status_code == 201, res.text
    rollout_data = res.json()
    rollout_id = rollout_data["rollout_id"]

    assert rollout_data["current_stage"] == "10%"
    assert rollout_data["current_state"] == "STAGE_OBSERVING"
    assert rollout_data["is_live_executable"] is False
    assert "LIVE_ACTUATOR_PENDING" in rollout_data["execution_status_summary"]

    # 2. Verify PostgreSQL persistence
    persisted = repo.get_rollout(rollout_id, tenant_id=test_tenant_a)
    assert persisted is not None
    assert persisted.rollout_id == rollout_id
    assert persisted.workload_name == "checkout-svc"
    assert persisted.current_stage == RolloutStage.STAGE_1_CANARY_10
    assert persisted.current_state == RolloutState.STAGE_OBSERVING

    # 3. Verify work scheduled in operational work queue
    # There should be an observation scheduled event for rollout
    worker = ControlLoopWorker(tenant_id=test_tenant_a, poll_interval_seconds=0.01)
    with patch.object(worker, "_get_canary_coordinator", return_value=coordinator):
        # 4. Acquire work using lease mechanism
        # Prepare mock telemetry: clean healthy metrics
        now = datetime.now(timezone.utc)
        mock_telemetry.collect_comparative_evidence.return_value = ComparativeTelemetryEvidence(
            tenant_id=test_tenant_a,
            workload_name="checkout-svc",
            canary_workload_name="checkout-svc-canary",
            namespace="development",
            cluster="minikube",
            environment="development",
            window_start=now - timedelta(minutes=1),
            window_end=now,
            baseline_metrics=WorkloadMetricPoint(
                workload_name="checkout-svc",
                is_canary=False,
                request_count=100,
                error_count_5xx=0,
                error_rate_5xx_percent=0.0,
                p95_latency_ms=50.0,
                crashloop_count=0,
                restart_count=0,
                source_timestamp=now,
            ),
            canary_metrics=WorkloadMetricPoint(
                workload_name="checkout-svc-canary",
                is_canary=True,
                request_count=50,
                error_count_5xx=0,
                error_rate_5xx_percent=0.0,
                p95_latency_ms=52.0,
                crashloop_count=0,
                restart_count=0,
                source_timestamp=now,
            ),
            collection_timestamp=now,
            sample_count=50,
            is_fresh=True,
            is_comparable=True,
            is_missing_data=False,
        )

        # 5, 6, 7. Run worker once: dwell window has not elapsed yet (dwell_seconds=60)
        processed = worker.run_once()
        assert processed is True

    # Rollout should remain in STAGE_OBSERVING because dwell has not elapsed
    reloaded = repo.get_rollout(rollout_id, tenant_id=test_tenant_a)
    assert reloaded.current_state == RolloutState.STAGE_OBSERVING
    assert reloaded.latest_decision == StageDecision.SAFE_TO_PROGRESS

    # 8. Attempting to advance before dwell window completes fails closed (409 Conflict)
    res_premature_advance = client.post(
        f"/api/v1/canary/rollouts/{rollout_id}/advance",
        json={"reason": "Operator trying to skip dwell"},
        headers=headers_a,
    )
    assert res_premature_advance.status_code == 409
    assert "ELIGIBLE_PROGRESSION" in res_premature_advance.json()["detail"]

    # Now simulate dwell expiration and advance next_retry_at for queued observation job
    reloaded.stage_started_at = datetime.now(timezone.utc) - timedelta(seconds=70)
    repo.save_rollout(reloaded)

    with SessionLocal() as session:
        session.execute(
            update(ControlLoopEventModel)
            .where(ControlLoopEventModel.tenant_id == test_tenant_a)
            .where(ControlLoopEventModel.status == "PENDING")
            .values(next_retry_at=datetime.now(timezone.utc) - timedelta(seconds=1))
        )
        session.commit()

    # Process next observation cycle
    with patch.object(worker, "_get_canary_coordinator", return_value=coordinator):
        processed_2 = worker.run_once()
        assert processed_2 is True

    # Rollout should now be ELIGIBLE_PROGRESSION
    eligible_rollout = repo.get_rollout(rollout_id, tenant_id=test_tenant_a)
    assert eligible_rollout.current_state == RolloutState.ELIGIBLE_PROGRESSION
    assert eligible_rollout.dwell_completed_at is not None

    # 8. Advance through governed stage progression
    res_advance = client.post(
        f"/api/v1/canary/rollouts/{rollout_id}/advance",
        json={"reason": "Stage 1 dwell complete; advance to 25%"},
        headers=headers_a,
    )
    assert res_advance.status_code == 200, res_advance.text
    advanced_data = res_advance.json()
    assert advanced_data["operation"] == "advance"
    assert advanced_data["status"] == "ACCEPTED"
    assert advanced_data["rollout"]["current_stage"] == "25%"
    assert advanced_data["rollout"]["current_state"] == "ROUTING_CONFIGURING"
    assert advanced_data["rollout"]["requested_weight"] == 25.0

    # 10. Verify audit history and evaluations
    res_evals = client.get(
        f"/api/v1/canary/rollouts/{rollout_id}/evaluations",
        headers=headers_a,
    )
    assert res_evals.status_code == 200
    evals = res_evals.json()["items"]
    assert len(evals) >= 1
    assert evals[0]["decision"] == "safe_to_progress"
    assert evals[0]["sample_count"] == 50

    res_trans = client.get(
        f"/api/v1/canary/rollouts/{rollout_id}/transitions",
        headers=headers_a,
    )
    assert res_trans.status_code == 200
    transitions = res_trans.json()["items"]
    states_traversed = [t["to_state"] for t in transitions]
    assert "STAGE_OBSERVING" in states_traversed
    assert "ELIGIBLE_PROGRESSION" in states_traversed
    assert "ROUTING_CONFIGURING" in states_traversed


def test_canary_e2e_governed_abort_and_recovery(
    client,
    repo,
    queue,
    coordinator,
    mock_recovery_eval,
    test_tenant_a,
):
    """
    Exercise governed abort and 5-step recovery lifecycle:
    API Creation -> Operator Abort Request -> ABORT_INITIATED state ->
    Durable RECOVERY_QUEUED event -> Worker Claim ->
    5-step Recovery Execution -> Stable Baseline Verification -> ABORTED terminal state.
    """
    token_a = make_token(tenant_id=test_tenant_a)
    headers_a = {"Authorization": f"Bearer {token_a}"}

    create_payload = {
        "workload_name": "payment-api",
        "target_image": "payment-api:3.0.0",
        "stable_image": "payment-api:2.9.0",
        "namespace": "development",
        "cluster": "minikube",
        "environment": "development",
        "dwell_seconds": 60,
    }
    res = client.post("/api/v1/canary/rollouts", json=create_payload, headers=headers_a)
    assert res.status_code == 201
    rollout_id = res.json()["rollout_id"]

    # Operator triggers abort
    abort_payload = {"reason": "Elevated canary anomalies observed during live smoke test"}
    res_abort = client.post(
        f"/api/v1/canary/rollouts/{rollout_id}/abort",
        json=abort_payload,
        headers=headers_a,
    )
    assert res_abort.status_code == 200
    abort_data = res_abort.json()
    assert abort_data["rollout"]["current_state"] == "ABORT_INITIATED"
    assert abort_data["status"] == "RECOVERY_QUEUED"
    assert abort_data["rollout"]["recovery_status"] == "RECOVERY_QUEUED"
    assert abort_data["rollout"]["is_live_executable"] is False

    # Process recovery via worker
    worker = ControlLoopWorker(tenant_id=test_tenant_a, poll_interval_seconds=0.01)
    with patch.object(worker, "_get_canary_coordinator", return_value=coordinator):
        # Claim recovery job
        processed = worker.run_once()
        assert processed is True

    # Verify rollout is now in terminal ABORTED state
    aborted_rollout = repo.get_rollout(rollout_id, tenant_id=test_tenant_a)
    assert aborted_rollout.current_state == RolloutState.ABORTED
    assert aborted_rollout.recovery_status == "SUCCESS"
    assert aborted_rollout.intervention_required is False
    assert aborted_rollout.requested_weight == 0.0
    assert aborted_rollout.verified_weight == 0.0

    # Verify baseline health checker was invoked during step 4
    assert mock_recovery_eval._default_k8s_workload_checker.called

    # Verify duplicate abort request is rejected/handled safely
    res_dup_abort = client.post(
        f"/api/v1/canary/rollouts/{rollout_id}/abort",
        json={"reason": "Repeated abort"},
        headers=headers_a,
    )
    assert res_dup_abort.status_code == 200
    assert res_dup_abort.json()["rollout"]["current_state"] == "ABORTED"


def test_canary_e2e_tenant_isolation_defense(
    client,
    repo,
    coordinator,
    test_tenant_a,
    test_tenant_b,
):
    """
    Verify strict multi-tenant isolation across all 9 canary REST endpoints:
    Tenant B cannot view, advance, pause, resume, abort, or inspect Tenant A rollouts.
    Cross-tenant attempts strictly return 404 Not Found without leaking existence.
    """
    token_a = make_token(tenant_id=test_tenant_a)
    token_b = make_token(tenant_id=test_tenant_b)
    headers_a = {"Authorization": f"Bearer {token_a}"}
    headers_b = {"Authorization": f"Bearer {token_b}"}

    res = client.post(
        "/api/v1/canary/rollouts",
        json={
            "workload_name": "auth-gateway",
            "target_image": "auth-gateway:1.4.0",
            "stable_image": "auth-gateway:1.3.0",
            "namespace": "development",
            "cluster": "minikube",
            "environment": "development",
        },
        headers=headers_a,
    )
    assert res.status_code == 201
    rollout_id = res.json()["rollout_id"]

    # 1. Tenant B cannot get rollout
    res_b_get = client.get(f"/api/v1/canary/rollouts/{rollout_id}", headers=headers_b)
    assert res_b_get.status_code == 404

    # 2. Tenant B cannot advance rollout
    res_b_adv = client.post(
        f"/api/v1/canary/rollouts/{rollout_id}/advance",
        json={},
        headers=headers_b,
    )
    assert res_b_adv.status_code == 404

    # 3. Tenant B cannot pause rollout
    res_b_pause = client.post(
        f"/api/v1/canary/rollouts/{rollout_id}/pause",
        json={},
        headers=headers_b,
    )
    assert res_b_pause.status_code == 404

    # 4. Tenant B cannot resume rollout
    res_b_resume = client.post(
        f"/api/v1/canary/rollouts/{rollout_id}/resume",
        json={},
        headers=headers_b,
    )
    assert res_b_resume.status_code == 404

    # 5. Tenant B cannot abort rollout
    res_b_abort = client.post(
        f"/api/v1/canary/rollouts/{rollout_id}/abort",
        json={"reason": "Malicious abort attempt"},
        headers=headers_b,
    )
    assert res_b_abort.status_code == 404

    # 6. Tenant B cannot view evaluations
    res_b_evals = client.get(
        f"/api/v1/canary/rollouts/{rollout_id}/evaluations",
        headers=headers_b,
    )
    assert res_b_evals.status_code == 404

    # 7. Tenant B cannot view transitions
    res_b_trans = client.get(
        f"/api/v1/canary/rollouts/{rollout_id}/transitions",
        headers=headers_b,
    )
    assert res_b_trans.status_code == 404

    # 8. Tenant B listing rollouts does not contain Tenant A rollout
    res_b_list = client.get("/api/v1/canary/rollouts", headers=headers_b)
    assert res_b_list.status_code == 200
    b_rollout_ids = [r["rollout_id"] for r in res_b_list.json()["items"]]
    assert rollout_id not in b_rollout_ids
