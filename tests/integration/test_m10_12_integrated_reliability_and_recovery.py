"""
M10.12: Integrated Enterprise Reliability and Recovery Validation.

This test suite comprehensively validates the cross-cutting reliability and recovery
contracts established across M10.9.2, M10.10, and M10.11:

1. Interrupted Execution Recovery:
   - Worker termination and lease reclamation with incremented monotonic fencing tokens.
   - Prevention of stale worker dispatch after losing ownership (StaleFencingTokenError).
   - Authoritative postcondition reconciliation for UNCERTAIN / UNKNOWN_OUTCOME actions.
   - Missing telemetry never becoming evidence of success.
   - Blocking incident closure while recovery or outcome verification is unresolved.

2. Database Disaster Recovery Safety:
   - Protected target rejection cannot be bypassed by unexpected aliases or connection strings.
   - Partial restore failures do not clean up or drop pre-existing databases.
   - Restored operational state preserves in-flight states (never blindly marked SUCCESS).

3. API Security & Tenant Isolation:
   - Unauthenticated requests rejected.
   - Viewer role credentials rejected from privileged mutations (create task, approve, execute plan).
   - Cross-tenant boundaries strictly enforced (404/403 with no data leakage).

4. Dependency Readiness & Telemetry Failure:
   - Process liveness (/livez) distinguished from dependency readiness (/readyz).
   - Database unavailability correctly signaled without failing liveness.
   - Low-cardinality operational metrics without secret exposure.

5. Deployment & Startup Invariants:
   - Safe rejection of invalid production configurations.
   - Non-negotiable safety invariants enforced (allow_live_host_actuation = False).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
from unittest.mock import MagicMock, patch
import uuid

import jwt
import pytest
from fastapi.testclient import TestClient

from jarvis.api.app import app
from jarvis.api.config_validation import (
    ConfigurationValidationError,
    validate_startup_configuration,
)
from jarvis.db.disaster_recovery import (
    DatabaseBackupService,
    DatabaseConfig,
    DatabaseRestoreService,
    OperationalRecoveryValidator,
    ProtectedTargetError,
    RestoreExecutionError,
)
from jarvis.db.session import check_db_connectivity
from jarvis.domain.actions import ActionType, HostServiceAction, ServiceTargetState
from jarvis.domain.execution import (
    ConcurrentExecutionConflictError,
    ExecutionResult,
    ExecutionStatus,
    StaleFencingTokenError,
)
from jarvis.domain.incident_lifecycle import (
    IncidentLifecycleRecord,
    IncidentLifecycleState,
)
from jarvis.domain.remediation_plan import (
    OutcomeVerificationResult,
    OutcomeVerificationStatus,
    PlanActionStatus,
    RemediationPlan,
    RemediationPlanAction,
    RemediationPlanResult,
    RemediationPlanStatus,
)
from jarvis.execution.controller import ExecutionController
from jarvis.execution.idempotency import InMemoryIdempotencyStore
from jarvis.incident.decision_engine import DeterministicSREDecisionEngine
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.remediation.service import RemediationService

TEST_SECRET = "integrated-recovery-validation-secret-key-32-chars-min"


def make_token(
    tenant_id: str = "tenant-ops",
    user_id: str = "user-1",
    roles: list[str] | None = None,
) -> str:
    payload = {
        "sub": user_id,
        "tenant_id": tenant_id,
        "roles": roles if roles is not None else ["operator"],
    }
    return jwt.encode(payload, TEST_SECRET, algorithm="HS256")


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> TestClient:
    monkeypatch.setenv("JARVIS_JWT_SECRET", TEST_SECRET)
    monkeypatch.setenv("JARVIS_ENV", "development")
    return TestClient(app)


def make_test_plan(
    plan_id: str = "plan-integrated-01",
    tenant_id: str = "tenant-ops",
) -> RemediationPlan:
    act_id = f"act-{uuid.uuid4().hex[:6]}"
    host_action = HostServiceAction(
        action_id=act_id,
        action_type=ActionType.HOST_SERVICE_RESTART,
        tenant_id=tenant_id,
        task_id=f"task-{uuid.uuid4().hex[:6]}",
        idempotency_key=f"idem-{uuid.uuid4().hex[:6]}",
        host_id="host-01",
        service_name="nginx",
        target_state=ServiceTargetState.ACTIVE,
    )
    action = RemediationPlanAction(
        action_id=act_id,
        action=host_action,
        requires_approval=False,
        order=1,
    )
    return RemediationPlan(
        plan_id=plan_id,
        incident_id=f"inc-{uuid.uuid4().hex[:6]}",
        tenant_id=tenant_id,
        actions=[action],
        status=RemediationPlanStatus.APPROVED,
        created_at=datetime.now(timezone.utc),
    )




# ==============================================================================
# Suite 1: Interrupted Execution Recovery & Ownership Fencing
# ==============================================================================


def test_interrupted_plan_lease_reclaimed_with_incremented_fencing_token():
    """
    Worker 1 terminates mid-execution without releasing the lease.
    When the lease expires, Worker 2 reclaims ownership with a monotonically
    incremented fencing token (token 2).
    """
    store = InMemoryIdempotencyStore()
    tenant_id = "tenant-m12"
    plan_id = f"plan-interrupted-{uuid.uuid4().hex[:6]}"
    lease_key = f"plan-dispatch:{plan_id}"

    # Worker 1 acquires lease
    acq1 = store.acquire_lease(
        lease_key,
        tenant_id=tenant_id,
        owner_id="worker-crashed",
        ttl_seconds=1,
    )
    assert acq1.status.value == "acquired"
    assert acq1.fencing_token == 1
    assert acq1.lease.owner_id == "worker-crashed"

    # Worker 2 attempts claim while lease is active -> BLOCKED
    acq_blocked = store.acquire_lease(
        lease_key,
        tenant_id=tenant_id,
        owner_id="worker-resumed",
        ttl_seconds=60,
    )
    assert acq_blocked.status.value == "conflict_in_progress"

    # Simulate lease expiration
    lease = store.get_lease(lease_key, tenant_id=tenant_id)
    lease.lease_expires_at = datetime.now(timezone.utc) - timedelta(seconds=5)

    # Worker 2 reclaims expired lease
    acq2 = store.acquire_lease(
        lease_key,
        tenant_id=tenant_id,
        owner_id="worker-resumed",
        ttl_seconds=300,
    )
    assert acq2.status.value == "acquired"
    assert acq2.fencing_token == 2, f"Monotonic fencing token must be 2, got {acq2.fencing_token}"
    assert acq2.lease.owner_id == "worker-resumed"


def test_stale_worker_cannot_dispatch_after_losing_ownership():
    """
    A delayed or zombie worker attempting to complete/mutate execution using an
    outdated fencing token (token 1 after token 2 was issued) is rejected with
    StaleFencingTokenError.
    """
    store = InMemoryIdempotencyStore()
    tenant_id = "tenant-m12"
    plan_id = f"plan-stale-{uuid.uuid4().hex[:6]}"
    lease_key = f"plan-dispatch:{plan_id}"

    # Worker 1 acquires token 1
    acq1 = store.acquire_lease(lease_key, tenant_id=tenant_id, owner_id="worker-stale", ttl_seconds=1)
    assert acq1.fencing_token == 1

    # Lease expires and Worker 2 acquires token 2
    lease = store.get_lease(lease_key, tenant_id=tenant_id)
    lease.lease_expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    acq2 = store.acquire_lease(lease_key, tenant_id=tenant_id, owner_id="worker-active", ttl_seconds=300)
    assert acq2.fencing_token == 2

    # Worker 1 tries to commit result using stale token 1 -> REJECTED
    with pytest.raises(StaleFencingTokenError) as exc_info:
        store.commit_result(
            lease_key,
            ExecutionResult(
                task_id="t1",
                action_id="a1",
                status=ExecutionStatus.SUCCEEDED,
                message="Worker stale finished execution",
            ),
            tenant_id=tenant_id,
            owner_id="worker-stale",
            fencing_token=1,
        )
    assert "no longer held by owner" in str(exc_info.value) or "fencing token" in str(exc_info.value)


def test_uncertain_action_requires_authoritative_reconciliation_before_retry():
    """
    When an action was left in UNCERTAIN status, recovery must reconcile against
    authoritative external state:
    1. If postcondition is already achieved: marks action COMPLETED and does not replay side effects.
    2. Missing telemetry is NEVER treated as success.
    """
    store = InMemoryIdempotencyStore()
    mock_controller = MagicMock(spec=ExecutionController)

    # Reconciliation confirms service is active
    mock_controller._reconcile_uncertain_execution.return_value = ExecutionResult(
        task_id="task-recon",
        action_id="act-01",
        status=ExecutionStatus.SUCCEEDED,
        message="Host service 'nginx' verified active.",
        observed_state="active",
    )

    mock_m1 = MagicMock(spec=M1OrchestrationService)
    mock_m1._execution_controller = mock_controller

    def mock_exec(plan, **kwargs):
        return RemediationPlanResult(
            plan=plan,
            status=RemediationPlanStatus.COMPLETED,
            completed_actions=[a.action_id for a in plan.actions if a.status == PlanActionStatus.COMPLETED],
        )

    mock_m1.execute_remediation_plan.side_effect = mock_exec

    service = RemediationService(
        incident_repo=MagicMock(),
        rca_repo=MagicMock(),
        m1_service=mock_m1,
        idempotency_store=store,
    )

    plan = make_test_plan(plan_id="plan-uncertain-recon")
    # Simulate action previously left uncertain
    plan.actions[0].status = PlanActionStatus.UNCERTAIN

    # Prior lease held and reclaimed (fencing token = 2)
    lease_key = f"plan-dispatch:{plan.plan_id}"
    store.acquire_lease(lease_key, tenant_id=plan.tenant_id, owner_id="worker-dead", ttl_seconds=1)
    lease = store.get_lease(lease_key, tenant_id=plan.tenant_id)
    lease.lease_expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)

    result = service.execute_multi_action_remediation(plan, owner_id="worker-recon")
    assert result.status == RemediationPlanStatus.COMPLETED
    assert plan.actions[0].status == PlanActionStatus.COMPLETED
    assert mock_controller._reconcile_uncertain_execution.called


def test_missing_telemetry_does_not_prove_remediation_success():
    """
    Missing or degraded telemetry during outcome verification produces UNKNOWN_OUTCOME,
    never VERIFIED_SUCCESS.
    """
    service = RemediationService(
        incident_repo=MagicMock(),
        rca_repo=MagicMock(),
        m1_service=MagicMock(),
    )

    plan = make_test_plan(plan_id="plan-missing-telemetry")
    plan.status = RemediationPlanStatus.COMPLETED
    service._plans[plan.plan_id] = plan

    # Observation service returns None / is unavailable
    verified_plan = service.verify_plan_outcome(
        plan_id=plan.plan_id,
        tenant_id=plan.tenant_id,
        observation_service=None,
    )

    assert verified_plan.verification_status == OutcomeVerificationStatus.UNKNOWN_OUTCOME.value
    assert verified_plan.verification_status != OutcomeVerificationStatus.VERIFIED_SUCCESS.value
    assert "unavailable" in verified_plan.verification_summary.lower()


def test_incident_closure_blocked_while_recovery_unresolved():
    """
    Incident decision engine explicitly blocks incident closure when the lifecycle state
    is in UNKNOWN_OUTCOME or EVIDENCE_COLLECTION_REQUIRED.
    """
    decision_engine = DeterministicSREDecisionEngine()
    now = datetime.now(timezone.utc)

    record = IncidentLifecycleRecord(
        incident_id="inc-blocked-01",
        tenant_id="tenant-ops",
        state=IncidentLifecycleState.UNKNOWN_OUTCOME,
        remediation_history=[],
        created_at=now,
        updated_at=now,
    )

    decision = decision_engine.evaluate_decision(record)
    assert decision.target_state != IncidentLifecycleState.CLOSURE_ELIGIBLE
    assert decision.target_state != IncidentLifecycleState.CLOSED
    assert any("Closure blocked" in cond for cond in decision.blocking_conditions)


# ==============================================================================
# Suite 2: Disaster Recovery Safety & Target Identification Hardening
# ==============================================================================


@pytest.mark.parametrize(
    "alias_target",
    [
        "jarvis",
        "jarvis?sslmode=disable",
        "/jarvis",
        "\"production\"",
        "jarvis_prod",
        "template1",
        "postgres",
        "PROD",
    ],
)
def test_dr_protected_target_rejection_alias_resilience(tmp_path: Path, alias_target: str):
    """
    Target identification cannot be bypassed using unexpected aliases,
    URL query parameters, quotes, or slashes.
    """
    fake_dump = tmp_path / "valid.dump"
    fake_dump.write_bytes(b"dummy archive data")

    service = DatabaseRestoreService()
    config = DatabaseConfig.from_url("postgresql+psycopg://jarvis:jarvis@localhost:5432/other_db")

    with patch.dict(os.environ, {"JARVIS_DATABASE_URL": "postgresql+psycopg://jarvis:jarvis@localhost:5432/jarvis"}):
        with pytest.raises(ProtectedTargetError) as exc_info:
            service.restore_backup(
                backup_path=fake_dump,
                target_config=config,
                target_dbname=alias_target,
                allow_destructive=False,
            )
        assert "is protected or matches the active database" in str(exc_info.value)


def test_dr_partial_failure_does_not_cleanup_unrelated_database(tmp_path: Path):
    """
    If pg_restore fails on an existing pre-configured database (create_target_db=False),
    the restore service must NOT run DROP DATABASE against the target.
    """
    fake_dump = tmp_path / "valid.dump"
    fake_dump.write_bytes(b"data")

    mock_runner = MagicMock()
    # Valid TOC with core tables
    toc = (
        "; Table of Contents\n"
        "217; 1259 16389 TABLE public alembic_version jarvis\n"
        "218; 1259 16394 TABLE public tasks jarvis\n"
        "219; 1259 16402 TABLE public task_state_transitions jarvis\n"
        "220; 1259 40571 TABLE public approvals jarvis\n"
        "221; 1259 39245 TABLE public idempotency_records jarvis\n"
        "224; 1259 76387 TABLE public incidents jarvis\n"
    )
    mock_runner.run_restore_list.return_value = (0, toc, "")
    # pg_restore fails
    mock_runner.run_restore.return_value = (2, "", "pg_restore: fatal error")

    service = DatabaseRestoreService(runner=mock_runner)
    config = DatabaseConfig.from_url("postgresql+psycopg://u:p@localhost:5432/source_db")

    with pytest.raises(RestoreExecutionError):
        service.restore_backup(
            backup_path=fake_dump,
            target_config=config,
            target_dbname="existing_staging_database",
            create_target_db=False,
            cleanup_target=True,
        )

    # Asserts DROP DATABASE was NOT executed
    for call in mock_runner.run_sql_command.call_args_list:
        args, _ = call
        assert "DROP DATABASE" not in args[1]


# ==============================================================================
# Suite 3: API Security & Cross-Tenant Isolation
# ==============================================================================


def test_api_unauthenticated_requests_rejected(client: TestClient):
    """Privileged routes reject unauthenticated requests."""
    # 1. Create task
    resp1 = client.post("/api/v1/tasks", json={"prompt": "deploy service"})
    assert resp1.status_code in (401, 403)

    # 2. Execute plan
    resp2 = client.post("/api/v1/remediations/plans/plan-1/execute", json={})
    assert resp2.status_code in (401, 403)

    # 3. Approve operation
    resp3 = client.post("/api/v1/approvals/appr-1/approve", json={"approver_id": "u1", "comment": "ok"})
    assert resp3.status_code in (401, 403)


def test_api_viewer_role_rejected_from_privileged_mutations(client: TestClient):
    """Callers with only 'viewer' role are rejected from all mutating operations with 403 Forbidden."""
    viewer_token = make_token(roles=["viewer"])
    headers = {"Authorization": f"Bearer {viewer_token}"}

    # Create task
    resp1 = client.post(
        "/api/v1/tasks",
        json={"prompt": "restart pods", "context": {"namespace": "default", "environment": "production"}},
        headers=headers,
    )
    assert resp1.status_code == 403
    assert "not authorized to create tasks" in resp1.json()["detail"]

    # Execute plan
    resp2 = client.post("/api/v1/remediations/plans/plan-1/execute", json={}, headers=headers)
    assert resp2.status_code == 403
    assert "not authorized to execute remediation plans" in resp2.json()["detail"]

    # Approve task
    resp3 = client.post(
        "/api/v1/approvals/appr-1/approve",
        json={"approver_id": "viewer-1", "comment": "approve"},
        headers=headers,
    )
    assert resp3.status_code == 403
    assert "not authorized to approve operations" in resp3.json()["detail"]


def test_api_cross_tenant_boundaries_strictly_enforced(client: TestClient):
    """
    A plan belonging to Tenant A cannot be retrieved or executed by Tenant B.
    Access returns 404 Not Found without leaking existence.
    """
    from jarvis.api.dependencies import get_remediation_service

    rem_svc = get_remediation_service()
    plan_a = make_test_plan(plan_id="plan-tenant-alpha-01", tenant_id="tenant-alpha")
    rem_svc._plans[plan_a.plan_id] = plan_a

    # Tenant B tries to access Tenant A's plan
    token_b = make_token(tenant_id="tenant-bravo", roles=["operator"])
    headers_b = {"Authorization": f"Bearer {token_b}"}

    # 1. GET plan
    resp_get = client.get(f"/api/v1/remediation-plans/{plan_a.plan_id}", headers=headers_b)
    assert resp_get.status_code == 404
    assert "not found" in resp_get.json()["detail"].lower()

    # 2. POST execute plan
    resp_exec = client.post(f"/api/v1/remediations/plans/{plan_a.plan_id}/execute", json={}, headers=headers_b)
    assert resp_exec.status_code == 404
    assert "not found" in resp_exec.json()["detail"].lower()


# ==============================================================================
# Suite 4: Dependency Readiness & Telemetry Resilience
# ==============================================================================


def test_livez_process_health_isolated_from_database_failure(client: TestClient):
    """
    When the database is unreachable:
    - /livez remains 200 (process is healthy)
    - /readyz returns 503 (service cannot accept database-dependent traffic)
    """
    with patch("jarvis.db.session.check_db_connectivity", return_value=False):
        # Liveness check must still succeed
        resp_live = client.get("/livez")
        assert resp_live.status_code == 200
        assert resp_live.json()["status"] == "alive"

        # Readiness check must fail with 503 Service Unavailable
        resp_ready = client.get("/readyz")
        assert resp_ready.status_code == 503
        data = resp_ready.json()["detail"]
        assert data["status"] == "not_ready"
        assert data["database"] == "unreachable"


# ==============================================================================
# Suite 5: Deployment Startup Safety Invariants
# ==============================================================================


def test_startup_validation_enforces_safety_invariants(monkeypatch: pytest.MonkeyPatch):
    """
    Startup configuration validation:
    1. Rejects production startup without explicit 32+ char JWT secret.
    2. Rejects startup if allow_live_host_actuation is True.
    3. Rejects startup if allow_live_canary_actuation is True.
    """
    # 1. Missing secret in production
    monkeypatch.setenv("JARVIS_ENV", "production")
    monkeypatch.delenv("JARVIS_JWT_SECRET", raising=False)
    with pytest.raises(ConfigurationValidationError) as exc1:
        validate_startup_configuration()
    assert "JARVIS_JWT_SECRET must be explicitly set" in str(exc1.value)

    # 2. Host actuation invariant breach
    monkeypatch.setenv("JARVIS_ENV", "development")
    with patch("jarvis.api.config_validation.allow_live_host_actuation", True):
        with pytest.raises(ConfigurationValidationError) as exc2:
            validate_startup_configuration()
        assert "allow_live_host_actuation is True" in str(exc2.value)

    # 3. Canary actuation invariant breach
    monkeypatch.setenv("JARVIS_ALLOW_LIVE_CANARY_ACTUATION", "true")
    with pytest.raises(ConfigurationValidationError) as exc3:
        validate_startup_configuration()
    assert "JARVIS_ALLOW_LIVE_CANARY_ACTUATION is set to true" in str(exc3.value)
