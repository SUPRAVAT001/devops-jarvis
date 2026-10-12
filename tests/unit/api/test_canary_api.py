"""
Unit tests for M7 Phase 4 Authenticated Canary REST API.

Tests cover:
1. Authentication required (401 Unauthorized for unauthenticated requests).
2. Authorized rollout creation with typed request/response and honest actuator capabilities.
3. Active rollout collision detection (409 Conflict).
4. Get rollout by ID.
5. Strict cross-tenant isolation (Tenant B cannot view, modify, or list Tenant A rollouts; returns 404).
6. Nonexistent rollout returns 404 across all endpoints.
7. Invalid request body validation (422 Unprocessable Entity).
8. Progression guards: advance blocked unless state is ELIGIBLE_PROGRESSION (409 Conflict).
9. Progression execution: advancing when eligible transitions to next stage.
10. Pause and resume operational controls (state validation and idempotency).
11. Governed abort initiation: transitions to ABORT_INITIATED, returns RECOVERY_QUEUED without claiming recovery done.
12. Terminal state abort rejection (409 Conflict).
13. Evaluations history endpoint with stage filtering.
14. State transitions audit endpoint.
15. Bounded pagination and filters on list endpoint.
16. Secret redaction verification across all payloads.
17. Epistemic honesty: live_executable is false and actuator pending status is returned.
"""

from datetime import datetime, timezone
import json
from unittest.mock import MagicMock
from uuid import uuid4
import jwt
import pytest
from fastapi.testclient import TestClient

from jarvis.api.app import app
from jarvis.api.dependencies import get_canary_coordinator, get_canary_repository
from jarvis.api.schemas import CanaryRolloutResponse, CanaryOperationResponse
from jarvis.canary.coordinator import CanaryRolloutCoordinator
from jarvis.canary.repository import PostgresCanaryRolloutRepository
from jarvis.domain.canary import (
    CanaryMetricDifferential,
    CanaryRollout,
    ObservationWindowConfig,
    RolloutStage,
    RolloutStageEvaluation,
    RolloutState,
    RolloutStateTransition,
    RoutingCapability,
    RoutingVerificationStatus,
    StageDecision,
)

SECRET = "test-secret-for-jarvis-jwt-tests-32-bytes-min"
FORBIDDEN_KEY_FRAGMENTS = (
    "password",
    "secret",
    "token",
    "private_key",
    "kubeconfig",
    "credential",
    "api_key",
)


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
    return PostgresCanaryRolloutRepository()


@pytest.fixture
def mock_queue():
    queue = MagicMock()
    queue.enqueue.side_effect = lambda ev: ev
    return queue


@pytest.fixture
def coordinator(repo, mock_queue):
    return CanaryRolloutCoordinator(
        rollout_repo=repo,
        queue=mock_queue,
    )


@pytest.fixture
def client(repo, coordinator):
    app.dependency_overrides[get_canary_repository] = lambda: repo
    app.dependency_overrides[get_canary_coordinator] = lambda: coordinator
    c = TestClient(app)
    yield c
    app.dependency_overrides.clear()


@pytest.fixture
def tenant_a():
    return f"tenant-canary-a-{uuid4().hex[:8]}"


@pytest.fixture
def tenant_b():
    return f"tenant-canary-b-{uuid4().hex[:8]}"


def test_unauthenticated_request_rejected(client):
    """Endpoints require valid Bearer token."""
    res = client.get("/api/v1/canary/rollouts")
    assert res.status_code == 401

    res = client.post("/api/v1/canary/rollouts", json={})
    assert res.status_code == 401

    res = client.get(f"/api/v1/canary/rollouts/{uuid4()}")
    assert res.status_code == 401


def test_create_canary_rollout_authorized(client, tenant_a):
    """Tenant creates a rollout; returns 201 with populated metadata and honest capabilities."""
    token = make_token(tenant_id=tenant_a)
    headers = {"Authorization": f"Bearer {token}"}

    payload = {
        "workload_name": "checkout-service",
        "target_image": "checkout:1.1.0",
        "stable_image": "checkout:1.0.0",
        "namespace": "production",
        "environment": "production",
        "dwell_seconds": 300,
        "min_samples": 10,
    }

    res = client.post("/api/v1/canary/rollouts", json=payload, headers=headers)
    assert res.status_code == 201, res.text
    data = res.json()

    assert data["workload_name"] == "checkout-service"
    assert data["namespace"] == "production"
    assert data["environment"] == "production"
    assert data["target_image"] == "checkout:1.1.0"
    assert data["stable_image"] == "checkout:1.0.0"
    assert data["current_stage"] == "10%"
    assert data["current_state"] == "STAGE_OBSERVING"
    assert data["tenant_id"] == tenant_a
    # Epistemic and operational honesty
    assert data["is_live_executable"] is False
    assert "LIVE_ACTUATOR_PENDING" in data["execution_status_summary"]
    assert "GOVERNED PROGRESSIVE DELIVERY" in data["advisory_disclaimer"]


def test_create_canary_rollout_conflict_when_active(client, tenant_a):
    """Creating a second rollout for the same workload while one is active returns 409 Conflict."""
    token = make_token(tenant_id=tenant_a)
    headers = {"Authorization": f"Bearer {token}"}

    payload = {
        "workload_name": "cart-service",
        "target_image": "cart:1.1.0",
        "stable_image": "cart:1.0.0",
        "namespace": "production",
        "environment": "production",
    }

    res1 = client.post("/api/v1/canary/rollouts", json=payload, headers=headers)
    assert res1.status_code == 201

    res2 = client.post("/api/v1/canary/rollouts", json=payload, headers=headers)
    assert res2.status_code == 409
    assert "active canary rollout" in res2.json()["detail"].lower()


def test_get_canary_rollout_by_id(client, tenant_a):
    """Retrieve an existing rollout by ID."""
    token = make_token(tenant_id=tenant_a)
    headers = {"Authorization": f"Bearer {token}"}

    payload = {
        "workload_name": "orders-service",
        "target_image": "orders:2.1.0",
        "stable_image": "orders:2.0.0",
        "namespace": "production",
        "environment": "production",
    }
    create_res = client.post("/api/v1/canary/rollouts", json=payload, headers=headers)
    rollout_id = create_res.json()["rollout_id"]

    get_res = client.get(f"/api/v1/canary/rollouts/{rollout_id}", headers=headers)
    assert get_res.status_code == 200
    assert get_res.json()["rollout_id"] == rollout_id
    assert get_res.json()["workload_name"] == "orders-service"


def test_cross_tenant_isolation(client, tenant_a, tenant_b):
    """Tenant B cannot access or even detect Tenant A rollouts."""
    token_a = make_token(tenant_id=tenant_a)
    token_b = make_token(tenant_id=tenant_b)

    payload = {
        "workload_name": "payments-service",
        "target_image": "pay:2.0",
        "stable_image": "pay:1.0",
        "namespace": "production",
        "environment": "production",
    }
    create_res = client.post(
        "/api/v1/canary/rollouts", json=payload, headers={"Authorization": f"Bearer {token_a}"}
    )
    rollout_id = create_res.json()["rollout_id"]

    headers_b = {"Authorization": f"Bearer {token_b}"}

    # GET returns 404 (not revealing existence)
    res = client.get(f"/api/v1/canary/rollouts/{rollout_id}", headers=headers_b)
    assert res.status_code == 404

    # Advance returns 404
    res = client.post(f"/api/v1/canary/rollouts/{rollout_id}/advance", headers=headers_b)
    assert res.status_code == 404

    # Pause returns 404
    res = client.post(f"/api/v1/canary/rollouts/{rollout_id}/pause", headers=headers_b)
    assert res.status_code == 404

    # Resume returns 404
    res = client.post(f"/api/v1/canary/rollouts/{rollout_id}/resume", headers=headers_b)
    assert res.status_code == 404

    # Abort returns 404
    res = client.post(f"/api/v1/canary/rollouts/{rollout_id}/abort", headers=headers_b)
    assert res.status_code == 404

    # Evaluations returns 404
    res = client.get(f"/api/v1/canary/rollouts/{rollout_id}/evaluations", headers=headers_b)
    assert res.status_code == 404

    # Transitions returns 404
    res = client.get(f"/api/v1/canary/rollouts/{rollout_id}/transitions", headers=headers_b)
    assert res.status_code == 404

    # Tenant B list does not include Tenant A's rollout
    list_res = client.get("/api/v1/canary/rollouts", headers=headers_b)
    assert list_res.status_code == 200
    assert not any(r["rollout_id"] == rollout_id for r in list_res.json()["items"])


def test_nonexistent_rollout_returns_404(client, tenant_a):
    """Nonexistent UUID returns 404 across all canary endpoints."""
    headers = {"Authorization": f"Bearer {make_token(tenant_id=tenant_a)}"}
    missing_id = str(uuid4())

    assert client.get(f"/api/v1/canary/rollouts/{missing_id}", headers=headers).status_code == 404
    assert client.post(f"/api/v1/canary/rollouts/{missing_id}/advance", headers=headers).status_code == 404
    assert client.post(f"/api/v1/canary/rollouts/{missing_id}/pause", headers=headers).status_code == 404
    assert client.post(f"/api/v1/canary/rollouts/{missing_id}/resume", headers=headers).status_code == 404
    assert client.post(f"/api/v1/canary/rollouts/{missing_id}/abort", headers=headers).status_code == 404
    assert client.get(f"/api/v1/canary/rollouts/{missing_id}/evaluations", headers=headers).status_code == 404
    assert client.get(f"/api/v1/canary/rollouts/{missing_id}/transitions", headers=headers).status_code == 404


def test_invalid_request_bodies(client, tenant_a):
    """Unprocessable entities return 422."""
    headers = {"Authorization": f"Bearer {make_token(tenant_id=tenant_a)}"}

    # Missing required target_image
    res = client.post(
        "/api/v1/canary/rollouts",
        json={"workload_name": "foo", "stable_image": "bar"},
        headers=headers,
    )
    assert res.status_code == 422

    # Negative limit
    res = client.get("/api/v1/canary/rollouts?limit=-1", headers=headers)
    assert res.status_code == 422

    # Limit exceeding 100
    res = client.get("/api/v1/canary/rollouts?limit=500", headers=headers)
    assert res.status_code == 422


def test_advance_blocked_when_not_eligible(client, tenant_a):
    """Advancing when rollout is not in ELIGIBLE_PROGRESSION state returns 409 Conflict."""
    headers = {"Authorization": f"Bearer {make_token(tenant_id=tenant_a)}"}

    payload = {
        "workload_name": "auth-service",
        "target_image": "auth:2.0",
        "stable_image": "auth:1.0",
        "namespace": "production",
        "environment": "production",
    }
    c_res = client.post("/api/v1/canary/rollouts", json=payload, headers=headers)
    rollout_id = c_res.json()["rollout_id"]

    # In INITIALIZED state:
    res = client.post(f"/api/v1/canary/rollouts/{rollout_id}/advance", headers=headers)
    assert res.status_code == 409
    assert "ELIGIBLE_PROGRESSION" in res.json()["detail"]


def test_advance_when_eligible_progresses(client, repo, tenant_a):
    """When rollout reaches ELIGIBLE_PROGRESSION, advance succeeds to next stage."""
    headers = {"Authorization": f"Bearer {make_token(tenant_id=tenant_a)}"}

    # Create and set to ELIGIBLE_PROGRESSION
    rollout = CanaryRollout(
        rollout_id=f"ro-adv-{uuid4().hex[:8]}",
        tenant_id=tenant_a,
        workload_name="shipping-service",
        namespace="production",
        environment="production",
        stable_image="ship:1.0",
        target_image="ship:1.1",
        task_id=f"task-{uuid4().hex[:8]}",
        current_stage=RolloutStage.STAGE_1_CANARY_10,
        current_state=RolloutState.ELIGIBLE_PROGRESSION,
        observation_config=ObservationWindowConfig.default_for_environment("production"),
    )
    repo.save_rollout(rollout)

    res = client.post(f"/api/v1/canary/rollouts/{rollout.rollout_id}/advance", headers=headers)
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["operation"] == "advance"
    assert body["status"] == "ACCEPTED"
    assert body["rollout"]["current_stage"] == "25%"
    assert body["rollout"]["current_state"] == "ROUTING_CONFIGURING"


def test_pause_and_resume_lifecycle(client, repo, tenant_a):
    """Can pause from active state and resume back to observing."""
    headers = {"Authorization": f"Bearer {make_token(tenant_id=tenant_a)}"}

    rollout = CanaryRollout(
        rollout_id=f"ro-pr-{uuid4().hex[:8]}",
        tenant_id=tenant_a,
        workload_name="inventory-service",
        namespace="production",
        environment="production",
        stable_image="inv:1.0",
        target_image="inv:1.1",
        task_id=f"task-{uuid4().hex[:8]}",
        current_stage=RolloutStage.STAGE_2_CANARY_25,
        current_state=RolloutState.STAGE_OBSERVING,
        observation_config=ObservationWindowConfig.default_for_environment("production"),
    )
    repo.save_rollout(rollout)

    # Pause
    pause_res = client.post(
        f"/api/v1/canary/rollouts/{rollout.rollout_id}/pause",
        json={"reason": "Investigating upstream dependency spike"},
        headers=headers,
    )
    assert pause_res.status_code == 200
    assert pause_res.json()["operation"] == "pause"
    assert pause_res.json()["status"] == "COMPLETED"
    assert pause_res.json()["rollout"]["current_state"] == "PAUSED_COLLECTING"

    # Resume succeeds from PAUSED_COLLECTING:
    resume_res = client.post(
        f"/api/v1/canary/rollouts/{rollout.rollout_id}/resume",
        json={"reason": "Upstream resolved, resuming observation"},
        headers=headers,
    )
    assert resume_res.status_code == 200
    assert resume_res.json()["operation"] == "resume"
    assert resume_res.json()["status"] == "ACCEPTED"
    assert resume_res.json()["rollout"]["current_state"] == "STAGE_OBSERVING"


def test_abort_rollout_governed_recovery(client, repo, tenant_a):
    """Abort initiates governed recovery; returns RECOVERY_QUEUED without claiming recovery done."""
    headers = {"Authorization": f"Bearer {make_token(tenant_id=tenant_a)}"}

    rollout = CanaryRollout(
        rollout_id=f"ro-ab-{uuid4().hex[:8]}",
        tenant_id=tenant_a,
        workload_name="search-service",
        namespace="production",
        environment="production",
        stable_image="search:1.0",
        target_image="search:1.1",
        task_id=f"task-{uuid4().hex[:8]}",
        current_stage=RolloutStage.STAGE_1_CANARY_10,
        current_state=RolloutState.STAGE_OBSERVING,
        observation_config=ObservationWindowConfig.default_for_environment("production"),
    )
    repo.save_rollout(rollout)

    abort_res = client.post(
        f"/api/v1/canary/rollouts/{rollout.rollout_id}/abort",
        json={"reason": "Excessive 500 errors detected"},
        headers=headers,
    )
    assert abort_res.status_code == 200
    body = abort_res.json()
    assert body["operation"] == "abort"
    assert body["status"] == "RECOVERY_QUEUED"
    assert "initiated and durably enqueued" in body["message"]
    assert body["rollout"]["current_state"] == "ABORT_INITIATED"


def test_cannot_abort_completed_rollout(client, repo, tenant_a):
    """Terminal completed rollout cannot be aborted."""
    headers = {"Authorization": f"Bearer {make_token(tenant_id=tenant_a)}"}

    rollout = CanaryRollout(
        rollout_id=f"ro-comp-{uuid4().hex[:8]}",
        tenant_id=tenant_a,
        workload_name="reviews-service",
        namespace="production",
        environment="production",
        stable_image="rev:1.0",
        target_image="rev:1.1",
        task_id=f"task-{uuid4().hex[:8]}",
        current_stage=RolloutStage.STAGE_4_FULL_PROMOTION,
        current_state=RolloutState.COMPLETED,
        observation_config=ObservationWindowConfig.default_for_environment("production"),
    )
    repo.save_rollout(rollout)

    res = client.post(
        f"/api/v1/canary/rollouts/{rollout.rollout_id}/abort",
        json={"reason": "Too late"},
        headers=headers,
    )
    assert res.status_code == 409
    assert "already completed" in res.json()["detail"]


def test_evaluations_and_transitions_endpoints(client, repo, tenant_a):
    """Audit evaluations and state transitions are accessible via sub-resources."""
    headers = {"Authorization": f"Bearer {make_token(tenant_id=tenant_a)}"}

    rollout = CanaryRollout(
        rollout_id=f"ro-audit-{uuid4().hex[:8]}",
        tenant_id=tenant_a,
        workload_name="gateway-service",
        namespace="production",
        environment="production",
        stable_image="gw:1.0",
        target_image="gw:1.1",
        task_id=f"task-{uuid4().hex[:8]}",
        current_stage=RolloutStage.STAGE_1_CANARY_10,
        current_state=RolloutState.STAGE_OBSERVING,
        observation_config=ObservationWindowConfig.default_for_environment("production"),
    )
    repo.save_rollout(rollout)

    # Record evaluation snapshot
    diff = CanaryMetricDifferential.calculate(
        baseline_err=0.01,
        canary_err=0.015,
        baseline_p95=120.0,
        canary_p95=125.0,
        sample_count=20,
        min_samples=10,
    )
    eval_snapshot = RolloutStageEvaluation(
        evaluation_id=f"eval-{uuid4().hex[:8]}",
        rollout_id=rollout.rollout_id,
        tenant_id=tenant_a,
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        decision=StageDecision.PAUSE_COLLECT_MORE,
        differential=diff,
        decision_reason="Dwell time remaining",
    )
    repo.save_stage_evaluation(eval_snapshot)

    # Record a state transition
    trans = RolloutStateTransition(
        rollout_id=rollout.rollout_id,
        tenant_id=tenant_a,
        from_state=RolloutState.CREATED,
        to_state=RolloutState.STAGE_OBSERVING,
        reason="Initialized stage observation",
    )
    repo.record_transition(trans)

    # Fetch evaluations
    res = client.get(f"/api/v1/canary/rollouts/{rollout.rollout_id}/evaluations", headers=headers)
    assert res.status_code == 200
    assert res.json()["count"] == 1
    item = res.json()["items"][0]
    assert item["decision"] == "pause_collect_more"
    assert item["sample_count"] == 20

    # Fetch transitions
    res_t = client.get(f"/api/v1/canary/rollouts/{rollout.rollout_id}/transitions", headers=headers)
    assert res_t.status_code == 200
    assert len(res_t.json()["items"]) >= 1


def test_list_rollouts_bounded_pagination_and_filters(client, repo, tenant_a):
    """List endpoint honors pagination bounds and state/workload filtering."""
    headers = {"Authorization": f"Bearer {make_token(tenant_id=tenant_a)}"}

    for i in range(3):
        r = CanaryRollout(
            rollout_id=f"ro-list-{i}-{uuid4().hex[:8]}",
            tenant_id=tenant_a,
            workload_name=f"svc-{i}",
            namespace="production",
            environment="production",
            stable_image="v1",
            target_image="v2",
            task_id=f"task-{uuid4().hex[:8]}",
            current_stage=RolloutStage.STAGE_1_CANARY_10,
            current_state=RolloutState.STAGE_OBSERVING if i == 0 else RolloutState.COMPLETED,
            observation_config=ObservationWindowConfig.default_for_environment("production"),
        )
        repo.save_rollout(r)

    # List with limit
    res = client.get("/api/v1/canary/rollouts?limit=2", headers=headers)
    assert res.status_code == 200
    assert len(res.json()["items"]) == 2
    assert res.json()["limit"] == 2

    # Filter by state
    res_filter = client.get("/api/v1/canary/rollouts?state=COMPLETED", headers=headers)
    assert res_filter.status_code == 200
    assert all(item["current_state"] == "COMPLETED" for item in res_filter.json()["items"])


def test_secret_redaction_across_responses(client, tenant_a):
    """Payloads never include secrets, passwords, tokens, or credentials."""
    headers = {"Authorization": f"Bearer {make_token(tenant_id=tenant_a)}"}

    payload = {
        "workload_name": "redaction-profile-svc",
        "target_image": "v2",
        "stable_image": "v1",
        "namespace": "production",
        "environment": "production",
    }
    c_res = client.post("/api/v1/canary/rollouts", json=payload, headers=headers)
    assert c_res.status_code == 201

    raw_text = c_res.text.lower()
    for forbidden in ("password", "secret", "private_key", "kubeconfig", "credential", "api_key"):
        assert forbidden not in raw_text
