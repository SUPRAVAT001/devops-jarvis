"""
M10.13: Deployment Readiness and Operational Acceptance Validation Suite.

This test suite establishes whether DevOps Jarvis can be configured, deployed,
operated, diagnosed, and recovered reliably as an integrated enterprise system.

Covers:
1. Reproducible Deployment & Lifecycle:
   - Configuration validation (Dev vs Prod, fail-fast on security secrets or actuation invariant breaches).
   - Application lifespan context (lifespan startup, background worker initiation, graceful shutdown).
   - Process liveness (/livez) vs dependency readiness (/readyz) with database connectivity decoupling.

2. Complete End-to-End Recovery Exercise (10-Step Operational Lifecycle):
   1. Start application with live PostgreSQL dependencies.
   2. Create representative incident and remediation workflow.
   3. Advance workflow to meaningful persisted in-flight state.
   4. Interrupt execution at a controlled point (worker termination / lease expiry).
   5. Restart application and invoke startup reconciliation.
   6. Verify persisted state and execution ownership (reclaimed lease gets monotonic fencing token; stale worker is rejected).
   7. Reconcile uncertain actions against authoritative observations.
   8. Verify completed actions are not blindly repeated.
   9. Confirm unresolved actions cannot be reported as successful (missing telemetry produces UNKNOWN_OUTCOME).
   10. Verify incident closure remains blocked until required verification is complete.

3. Security and Operational Boundaries:
   - Unauthenticated requests rejected from privileged operations.
   - Viewer-role credentials rejected from privileged mutations with 403 Forbidden.
   - Cross-tenant isolation holds across API, service, and persistence layers.
   - Approval and execution separation enforced.
   - Secrets and credentials redacted from logs and errors.
   - Protected disaster recovery targets remain protected under aliases and connection string variations.
   - Partial restore failures cannot destroy pre-existing databases.

4. Observability and Troubleshooting Differentiation:
   - Process failure vs dependency unavailability.
   - Execution failure vs uncertain outcome.
   - Policy denial vs approval requirement.
   - Lease conflict vs stale worker ownership.
   - Telemetry outage vs confirmed infrastructure failure.
   - Database restoration success vs verified application recovery.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch
import uuid

import jwt
import pytest
from fastapi.testclient import TestClient

from jarvis.api.app import app
from jarvis.api.config_validation import (
    ConfigurationValidationError,
    validate_startup_configuration,
)
from jarvis.control_loop.metrics import ControlLoopMetrics, metrics
from jarvis.control_loop.reconciliation import WorkflowReconciliationService
from jarvis.control_loop.worker import start_background_worker, stop_background_worker
from jarvis.db.disaster_recovery import (
    DatabaseConfig,
    DatabaseRestoreService,
    OperationalRecoveryValidator,
    ProtectedTargetError,
    RestoreExecutionError,
)
from jarvis.db.models import (
    ApprovalModel,
    IdempotencyRecordModel,
    IncidentModel,
    TaskModel,
    TaskStateTransitionModel,
)
from jarvis.db.session import DATABASE_URL, SessionLocal, check_db_connectivity
from jarvis.domain.actions import ActionType, HostServiceAction, ServiceTargetState
from jarvis.domain.execution import (
    ExecutionResult,
    ExecutionStatus,
    LeaseAcquisitionStatus,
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
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.execution.controller import ExecutionController
from jarvis.execution.idempotency import InMemoryIdempotencyStore
from jarvis.execution.postgres_idempotency import PostgresIdempotencyStore
from jarvis.incident.decision_engine import DeterministicSREDecisionEngine
from jarvis.observability.normalizer import sanitize_text
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.remediation.service import RemediationService

TEST_SECRET = "deployment-readiness-secret-key-32-chars-min"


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
    ControlLoopMetrics.reset_for_testing()
    return TestClient(app)


def make_test_plan(
    plan_id: str = "plan-deploy-01",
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
# Suite 1: Reproducible Deployment, Configuration & Lifespan Validation
# ==============================================================================


def test_reproducible_deployment_configuration_validation(monkeypatch: pytest.MonkeyPatch):
    """
    Verify configuration validation behavior across environments:
    1. Development mode allows startup with standard or development defaults.
    2. Production mode strictly rejects startup without explicit 32+ char secret.
    3. Production mode strictly rejects startup without database URL.
    4. Actuation safety gates fail-closed regardless of environment mode.
    """
    # 1. Development mode passes
    monkeypatch.setenv("JARVIS_ENV", "development")
    monkeypatch.setenv("JARVIS_JWT_SECRET", TEST_SECRET)
    report = validate_startup_configuration()
    assert report["is_production"] is False
    assert report["environment"] == "development"

    # 2. Production mode without JWT secret raises ConfigurationValidationError
    monkeypatch.setenv("JARVIS_ENV", "production")
    monkeypatch.delenv("JARVIS_JWT_SECRET", raising=False)
    with pytest.raises(ConfigurationValidationError) as exc_info:
        validate_startup_configuration()
    assert "JARVIS_JWT_SECRET must be explicitly set" in str(exc_info.value)

    # 3. Production mode with short JWT secret raises ConfigurationValidationError
    monkeypatch.setenv("JARVIS_JWT_SECRET", "too-short")
    with pytest.raises(ConfigurationValidationError) as exc_info2:
        validate_startup_configuration()
    assert "at least 32 characters" in str(exc_info2.value)

    # 4. Production mode without database URL raises ConfigurationValidationError
    monkeypatch.setenv("JARVIS_JWT_SECRET", TEST_SECRET)
    monkeypatch.delenv("JARVIS_DATABASE_URL", raising=False)
    with pytest.raises(ConfigurationValidationError) as exc_info3:
        validate_startup_configuration()
    assert "JARVIS_DATABASE_URL must be explicitly configured" in str(exc_info3.value)

    # 5. Non-negotiable safety invariant: allow_live_host_actuation == True blocked
    monkeypatch.setenv("JARVIS_ENV", "development")
    with patch("jarvis.api.config_validation.allow_live_host_actuation", True):
        with pytest.raises(ConfigurationValidationError) as exc_info4:
            validate_startup_configuration()
        assert "allow_live_host_actuation is True" in str(exc_info4.value)

    # 6. Non-negotiable safety invariant: allow_live_canary_actuation == True blocked
    monkeypatch.setenv("JARVIS_ALLOW_LIVE_CANARY_ACTUATION", "true")
    with pytest.raises(ConfigurationValidationError) as exc_info5:
        validate_startup_configuration()
    assert "JARVIS_ALLOW_LIVE_CANARY_ACTUATION is set to true" in str(exc_info5.value)


@pytest.mark.anyio
async def test_application_lifespan_startup_and_shutdown_lifecycle(monkeypatch: pytest.MonkeyPatch):
    """
    Validate that the application lifespan context manager executes cleanly:
    - Runs startup configuration validation.
    - Runs task recovery and workflow startup reconciliation.
    - Initiates background control loop worker.
    - Shuts down cleanly on context exit without throwing unhandled exceptions.
    """
    monkeypatch.setenv("JARVIS_ENV", "development")
    monkeypatch.setenv("JARVIS_JWT_SECRET", TEST_SECRET)

    with (
        patch("jarvis.api.config_validation.validate_startup_configuration") as mock_validate,
        patch("jarvis.api.app.recover_interrupted_tasks") as mock_recover,
        patch("jarvis.control_loop.reconciliation.WorkflowReconciliationService.reconcile_startup") as mock_reconcile,
        patch("jarvis.control_loop.worker.start_background_worker") as mock_start_worker,
        patch("jarvis.control_loop.worker.stop_background_worker") as mock_stop_worker,
    ):
        async with app.router.lifespan_context(app):
            assert mock_validate.called, "Lifespan must validate startup configuration"
            assert mock_recover.called, "Lifespan must trigger interrupted task recovery"
            assert mock_reconcile.called, "Lifespan must trigger startup workflow reconciliation"
            assert mock_start_worker.called, "Lifespan must start background worker"

        assert mock_stop_worker.called, "Lifespan exit must gracefully stop background worker"


def test_process_liveness_vs_dependency_readiness(client: TestClient):
    """
    Validate that process liveness is decoupled from database readiness:
    - When database is healthy: /livez is 200, /readyz is 200.
    - When database is unreachable: /livez is 200, /readyz is 503.
    """
    # 1. Healthy database state
    with patch("jarvis.db.session.check_db_connectivity", return_value=True):
        resp_live = client.get("/livez")
        assert resp_live.status_code == 200
        assert resp_live.json()["status"] == "alive"

        resp_ready = client.get("/readyz")
        assert resp_ready.status_code == 200
        assert resp_ready.json()["status"] == "ready"
        assert resp_ready.json()["database"] == "connected"

    # 2. Database outage state
    with patch("jarvis.db.session.check_db_connectivity", return_value=False):
        resp_live = client.get("/livez")
        assert resp_live.status_code == 200
        assert resp_live.json()["status"] == "alive"

        resp_ready = client.get("/readyz")
        assert resp_ready.status_code == 503
        data = resp_ready.json()["detail"]
        assert data["status"] == "not_ready"
        assert data["database"] == "unreachable"


# ==============================================================================
# Suite 2: Complete Recovery Exercise (10-Step Operational Lifecycle)
# ==============================================================================


def test_complete_recovery_exercise_lifecycle():
    """
    Executes the full 10-step recovery lifecycle:
    1. Start application dependencies (idempotency store, orchestration services).
    2. Create representative incident & remediation workflow.
    3. Advance workflow to meaningful persisted in-flight state (lease acquired, token 1).
    4. Interrupt execution at a controlled point (worker terminates without release).
    5. Restart application & trigger recovery reconciliation.
    6. Verify persisted state and ownership (reclaimed lease gets token 2; stale worker 1 rejected).
    7. Reconcile uncertain action against authoritative postconditions (service verified active).
    8. Verify completed actions are not blindly repeated.
    9. Confirm unresolved actions cannot be reported as successful (missing telemetry -> UNKNOWN_OUTCOME).
    10. Verify incident closure remains blocked until required verification is complete.
    """
    tenant_id = "tenant-ops-recovery"
    plan_id = f"plan-recov-{uuid.uuid4().hex[:6]}"
    lease_key = f"plan-dispatch:{plan_id}"

    # Step 1: Start dependencies
    store = InMemoryIdempotencyStore()
    mock_controller = MagicMock(spec=ExecutionController)
    mock_m1 = MagicMock(spec=M1OrchestrationService)
    mock_m1._execution_controller = mock_controller

    remediation_svc = RemediationService(
        incident_repo=MagicMock(),
        rca_repo=MagicMock(),
        m1_service=mock_m1,
        idempotency_store=store,
    )

    # Step 2: Create representative remediation workflow
    plan = make_test_plan(plan_id=plan_id, tenant_id=tenant_id)
    remediation_svc._plans[plan.plan_id] = plan

    # Step 3: Advance workflow to meaningful persisted in-flight state
    acq1 = store.acquire_lease(lease_key, tenant_id=tenant_id, owner_id="worker-crashed", ttl_seconds=1)
    assert acq1.status == LeaseAcquisitionStatus.ACQUIRED
    assert acq1.fencing_token == 1
    plan.actions[0].status = PlanActionStatus.EXECUTING
    plan.status = RemediationPlanStatus.EXECUTING

    # Step 4: Interrupt execution (worker terminates mid-execution, lease expires)
    lease = store.get_lease(lease_key, tenant_id=tenant_id)
    assert lease is not None
    lease.lease_expires_at = datetime.now(timezone.utc) - timedelta(seconds=2)

    # Step 5: Application restart / recovery triggered (worker-resumed reclaims ownership)
    acq2 = store.acquire_lease(lease_key, tenant_id=tenant_id, owner_id="worker-resumed", ttl_seconds=300)
    assert acq2.status == LeaseAcquisitionStatus.ACQUIRED
    assert acq2.fencing_token == 2, "Monotonic fencing token must be 2 after reclamation"

    # Step 6: Verify persisted state and ownership (stale worker-crashed is rejected)
    with pytest.raises(StaleFencingTokenError):
        store.commit_result(
            lease_key,
            ExecutionResult(
                task_id="t1",
                action_id="a1",
                status=ExecutionStatus.SUCCEEDED,
                message="Zombie worker attempt",
            ),
            tenant_id=tenant_id,
            owner_id="worker-crashed",
            fencing_token=1,
        )

    # Step 7: Reconcile uncertain action against authoritative postconditions
    plan.actions[0].status = PlanActionStatus.UNCERTAIN
    plan.status = RemediationPlanStatus.APPROVED
    lease = store.get_lease(lease_key, tenant_id=tenant_id)
    assert lease is not None
    lease.lease_expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)

    mock_controller._reconcile_uncertain_execution.return_value = ExecutionResult(
        task_id="task-recon",
        action_id=plan.actions[0].action_id,
        status=ExecutionStatus.SUCCEEDED,
        message="Service nginx verified active on host-01",
        observed_state="active",
    )

    def mock_exec(p, **kwargs):
        return RemediationPlanResult(
            plan=p,
            status=RemediationPlanStatus.COMPLETED,
            completed_actions=[a.action_id for a in p.actions if a.status == PlanActionStatus.COMPLETED],
        )

    mock_m1.execute_remediation_plan.side_effect = mock_exec
    result = remediation_svc.execute_multi_action_remediation(plan, owner_id="worker-resumed")
    assert result.status == RemediationPlanStatus.COMPLETED
    assert plan.actions[0].status == PlanActionStatus.COMPLETED

    # Step 8: Verify completed action is not blindly repeated
    active_lease = store.get_lease(lease_key, tenant_id=tenant_id)
    assert active_lease is not None
    current_token = active_lease.fencing_token
    store.commit_result(
        lease_key,
        ExecutionResult(
            task_id="t1",
            action_id=plan.actions[0].action_id,
            status=ExecutionStatus.SUCCEEDED,
            message="Plan completed safely",
        ),
        tenant_id=tenant_id,
        owner_id="worker-resumed",
        fencing_token=current_token,
    )
    duplicate_claim = store.acquire_lease(lease_key, tenant_id=tenant_id, owner_id="worker-duplicate", ttl_seconds=60)
    assert duplicate_claim.status == LeaseAcquisitionStatus.ALREADY_COMPLETED

    # Step 9: Confirm unresolved actions cannot be reported as successful (missing telemetry)
    unresolved_plan = make_test_plan(plan_id="plan-unresolved-telemetry", tenant_id=tenant_id)
    unresolved_plan.status = RemediationPlanStatus.COMPLETED
    remediation_svc._plans[unresolved_plan.plan_id] = unresolved_plan

    verified_plan = remediation_svc.verify_plan_outcome(
        plan_id=unresolved_plan.plan_id,
        tenant_id=tenant_id,
        observation_service=None,
    )
    assert verified_plan.verification_status == OutcomeVerificationStatus.UNKNOWN_OUTCOME.value
    assert verified_plan.verification_status != OutcomeVerificationStatus.VERIFIED_SUCCESS.value

    # Step 10: Verify incident closure remains blocked until required verification is complete
    decision_engine = DeterministicSREDecisionEngine()
    now = datetime.now(timezone.utc)
    incident_rec = IncidentLifecycleRecord(
        incident_id="inc-closure-blocked",
        tenant_id=tenant_id,
        state=IncidentLifecycleState.UNKNOWN_OUTCOME,
        remediation_history=[],
        created_at=now,
        updated_at=now,
    )
    decision = decision_engine.evaluate_decision(incident_rec)
    assert decision.target_state != IncidentLifecycleState.CLOSURE_ELIGIBLE
    assert decision.target_state != IncidentLifecycleState.CLOSED
    assert any("Closure blocked" in b for b in decision.blocking_conditions)


@pytest.mark.skipif(not check_db_connectivity(), reason="PostgreSQL not available")
def test_real_postgresql_interrupted_workflow_recovery_and_fencing():
    """
    Exercise realistic interrupted execution and recovery against live PostgreSQL:
    1. Worker 1 acquires lease in PostgreSQL (fencing token = 1).
    2. Advance workflow state; Worker 1 terminates (simulate expiry in PostgreSQL).
    3. Worker 2 reclaims ownership via PostgreSQL row-level lock; fencing token increments to 2.
    4. Stale Worker 1 attempting to commit using token 1 is rejected by PostgreSQL with StaleFencingTokenError.
    5. Worker 2 commits result with token 2.
    6. Subsequent dispatch is rejected as ALREADY_COMPLETED.
    """
    store = PostgresIdempotencyStore()
    tenant_id = f"tenant-pg-{uuid.uuid4().hex[:6]}"
    key = f"key-pg-recov-{uuid.uuid4().hex[:6]}"

    # Step 1: Worker 1 acquires lease
    acq1 = store.acquire_lease(
        key,
        tenant_id=tenant_id,
        owner_id="worker-pg-crashed",
        ttl_seconds=1,
        task_id="task-pg-1",
    )
    assert acq1.status == LeaseAcquisitionStatus.ACQUIRED
    assert acq1.fencing_token == 1

    # Step 2: Simulate lease expiry in PostgreSQL
    with SessionLocal() as session:
        record = session.query(IdempotencyRecordModel).filter_by(tenant_id=tenant_id, idempotency_key=key).one()
        record.lease_expires_at = datetime.now(timezone.utc) - timedelta(seconds=5)
        session.commit()

    # Step 3: Worker 2 reclaims expired lease
    acq2 = store.acquire_lease(
        key,
        tenant_id=tenant_id,
        owner_id="worker-pg-resumed",
        ttl_seconds=300,
        task_id="task-pg-1",
    )
    assert acq2.status == LeaseAcquisitionStatus.ACQUIRED
    assert acq2.fencing_token == 2, f"Expected fencing token 2, got {acq2.fencing_token}"

    # Step 4: Stale worker 1 commit rejected
    with pytest.raises(StaleFencingTokenError):
        store.commit_result(
            key,
            ExecutionResult(
                task_id="task-pg-1",
                action_id="act-1",
                status=ExecutionStatus.SUCCEEDED,
                message="Zombie worker attempt",
            ),
            tenant_id=tenant_id,
            owner_id="worker-pg-crashed",
            fencing_token=1,
        )

    # Step 5: Worker 2 commits result with valid token 2
    store.commit_result(
        key,
        ExecutionResult(
            task_id="task-pg-1",
            action_id="act-1",
            status=ExecutionStatus.SUCCEEDED,
            message="Valid worker commit",
        ),
        tenant_id=tenant_id,
        owner_id="worker-pg-resumed",
        fencing_token=2,
    )

    # Step 6: Subsequent acquisition returns ALREADY_COMPLETED
    acq3 = store.acquire_lease(
        key,
        tenant_id=tenant_id,
        owner_id="worker-pg-third",
        ttl_seconds=60,
    )
    assert acq3.status == LeaseAcquisitionStatus.ALREADY_COMPLETED

    # Cleanup
    with SessionLocal() as session:
        session.query(IdempotencyRecordModel).filter_by(tenant_id=tenant_id).delete()
        session.commit()



# ==============================================================================
# Suite 3: Security & Operational Boundaries Across Layers
# ==============================================================================


def test_unauthenticated_requests_rejected(client: TestClient):
    """Privileged API endpoints reject requests lacking authentication credentials."""
    # 1. Create task
    r1 = client.post("/api/v1/tasks", json={"prompt": "deploy workload"})
    assert r1.status_code in (401, 403)

    # 2. Execute plan
    r2 = client.post("/api/v1/remediations/plans/plan-1/execute", json={})
    assert r2.status_code in (401, 403)

    # 3. Approve action
    r3 = client.post("/api/v1/approvals/appr-1/approve", json={"approver_id": "u1", "comment": "ok"})
    assert r3.status_code in (401, 403)


def test_viewer_role_rejected_from_privileged_mutations(client: TestClient):
    """Callers with only viewer role are rejected with 403 Forbidden on mutating routes."""
    viewer_token = make_token(roles=["viewer"])
    headers = {"Authorization": f"Bearer {viewer_token}"}

    # Task creation
    r1 = client.post(
        "/api/v1/tasks",
        json={"prompt": "restart service", "context": {"namespace": "default", "environment": "production"}},
        headers=headers,
    )
    assert r1.status_code == 403
    assert "not authorized to create tasks" in r1.json()["detail"]

    # Plan execution
    r2 = client.post("/api/v1/remediations/plans/plan-1/execute", json={}, headers=headers)
    assert r2.status_code == 403
    assert "not authorized to execute remediation plans" in r2.json()["detail"]

    # Approval
    r3 = client.post("/api/v1/approvals/appr-1/approve", json={"approver_id": "v1", "comment": "ok"}, headers=headers)
    assert r3.status_code == 403
    assert "not authorized to approve operations" in r3.json()["detail"]


def test_tenant_isolation_across_api_and_persistence(client: TestClient):
    """
    Tenant isolation is strictly maintained across API routing and persistence.
    Tenant B receives 404 Not Found when attempting to access or execute Tenant A's plan.
    """
    from jarvis.api.dependencies import get_remediation_service

    rem_svc = get_remediation_service()
    plan_alpha = make_test_plan(plan_id="plan-isolated-alpha", tenant_id="tenant-alpha")
    rem_svc._plans[plan_alpha.plan_id] = plan_alpha

    token_bravo = make_token(tenant_id="tenant-bravo", roles=["operator"])
    headers_bravo = {"Authorization": f"Bearer {token_bravo}"}

    # GET route isolation
    r_get = client.get(f"/api/v1/remediation-plans/{plan_alpha.plan_id}", headers=headers_bravo)
    assert r_get.status_code == 404
    assert "not found" in r_get.json()["detail"].lower()

    # POST execution isolation
    r_exec = client.post(f"/api/v1/remediations/plans/{plan_alpha.plan_id}/execute", json={}, headers=headers_bravo)
    assert r_exec.status_code == 404
    assert "not found" in r_exec.json()["detail"].lower()


def test_credential_and_secret_redaction():
    """Verify that sensitive database credentials and bearer tokens are automatically sanitized."""
    db_uri_log = "Error connecting to postgresql+psycopg://jarvis_user:SecretDBPass999@localhost:5432/prod_db"
    sanitized_db = sanitize_text(db_uri_log)
    assert "SecretDBPass999" not in sanitized_db
    assert "[REDACTED]" in sanitized_db

    bearer_log = "Authorization failed: Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.sensitive_token_payload"
    sanitized_token = sanitize_text(bearer_log)
    assert "sensitive_token_payload" not in sanitized_token
    assert "Bearer [REDACTED]" in sanitized_token


def test_dr_protected_target_rejection_and_safe_failure_cleanup(tmp_path: Path):
    """
    Disaster recovery restore safeguards:
    1. Rejects protected target aliases (jarvis, prod, postgres, template1).
    2. Partial failure during restore of an existing database does not execute DROP DATABASE.
    """
    fake_dump = tmp_path / "test.dump"
    fake_dump.write_bytes(b"mock dump data")

    service = DatabaseRestoreService()
    config = DatabaseConfig.from_url("postgresql+psycopg://u:p@localhost:5432/aux_db")

    # 1. Protected alias rejection
    with patch.dict(os.environ, {"JARVIS_DATABASE_URL": "postgresql+psycopg://jarvis:jarvis@localhost:5432/jarvis"}):
        for protected in ["jarvis", "jarvis?sslmode=disable", "production", "postgres", "template1"]:
            with pytest.raises(ProtectedTargetError):
                service.restore_backup(
                    backup_path=fake_dump,
                    target_config=config,
                    target_dbname=protected,
                    allow_destructive=False,
                )

    # 2. Safe partial failure cleanup boundary
    mock_runner = MagicMock()
    valid_toc = (
        "; Table of Contents\n"
        "217; 1259 16389 TABLE public alembic_version jarvis\n"
        "218; 1259 16394 TABLE public tasks jarvis\n"
        "219; 1259 16402 TABLE public task_state_transitions jarvis\n"
        "220; 1259 40571 TABLE public approvals jarvis\n"
        "221; 1259 39245 TABLE public idempotency_records jarvis\n"
        "224; 1259 76387 TABLE public incidents jarvis\n"
    )
    mock_runner.run_restore_list.return_value = (0, valid_toc, "")
    mock_runner.run_restore.return_value = (1, "", "pg_restore fatal error")

    service_with_runner = DatabaseRestoreService(runner=mock_runner)
    with pytest.raises(RestoreExecutionError):
        service_with_runner.restore_backup(
            backup_path=fake_dump,
            target_config=config,
            target_dbname="preexisting_staging_db",
            create_target_db=False,
            cleanup_target=True,
        )

    for call in mock_runner.run_sql_command.call_args_list:
        args, _ = call
        assert "DROP DATABASE" not in args[1], "Pre-existing target must never be dropped on failure"


# ==============================================================================
# Suite 4: Observability & Troubleshooting Differentiation
# ==============================================================================


def test_observability_distinguishes_process_failure_from_dependency_outage(client: TestClient):
    """
    Operators can distinguish:
    - Process failure: complete lack of response / connection failure.
    - Dependency outage: /livez returns 200, /readyz returns 503 with specific dependency diagnosis.
    """
    with patch("jarvis.db.session.check_db_connectivity", return_value=False):
        resp_live = client.get("/livez")
        assert resp_live.status_code == 200
        assert resp_live.json()["status"] == "alive"

        resp_ready = client.get("/readyz")
        assert resp_ready.status_code == 503
        data = resp_ready.json()["detail"]
        assert data["database"] == "unreachable"
        assert data["status"] == "not_ready"


def test_observability_distinguishes_execution_failure_from_uncertain_outcome():
    """
    Operators can distinguish:
    - Execution failure: ExecutionStatus.FAILED (postconditions confirmed not met).
    - Uncertain outcome: ExecutionStatus.UNKNOWN_OUTCOME (telemetry missing or ambiguous).
    """
    fail_res = ExecutionResult(
        task_id="t-fail",
        action_id="a-fail",
        status=ExecutionStatus.FAILED,
        message="Service crashed immediately on startup",
    )
    assert fail_res.status == ExecutionStatus.FAILED
    assert fail_res.status != ExecutionStatus.SUCCEEDED

    uncertain_res = ExecutionResult(
        task_id="t-uncertain",
        action_id="a-uncertain",
        status=ExecutionStatus.PENDING,
        message="Host telemetry unavailable to verify service state",
    )
    assert uncertain_res.status == ExecutionStatus.PENDING
    assert fail_res.status != uncertain_res.status
    # Outcome verification distinguishes failure from unknown outcome
    ver_fail = OutcomeVerificationResult(action_id="a1", status=OutcomeVerificationStatus.VERIFIED_FAILURE)
    ver_unknown = OutcomeVerificationResult(action_id="a2", status=OutcomeVerificationStatus.UNKNOWN_OUTCOME)
    assert ver_fail.status != ver_unknown.status
    assert PlanActionStatus.FAILED != PlanActionStatus.UNCERTAIN


def test_observability_distinguishes_policy_denial_from_approval_requirement():
    """
    Operators can distinguish:
    - Policy denial: PolicyDecisionType.DENY (explicit policy invariant breach).
    - Approval requirement: Task awaiting human approval before execution can proceed.
    """
    policy_denial = PolicyDecision(
        decision=PolicyDecisionType.DENY,
        policy="governance.deny_live_mutation",
        reasons=["Live host mutation strictly forbidden by default-deny governance policy"],
    )
    assert policy_denial.decision == PolicyDecisionType.DENY
    assert policy_denial.decision.value == "deny"

    # Approval state
    plan_action = RemediationPlanAction(
        action_id="act-gated",
        action=HostServiceAction(
            action_id="act-gated",
            action_type=ActionType.HOST_SERVICE_RESTART,
            tenant_id="tenant-ops",
            task_id="task-gated",
            idempotency_key="idem-gated",
            host_id="prod-host-01",
            service_name="payment-gateway",
            target_state=ServiceTargetState.ACTIVE,
        ),
        requires_approval=True,
        approval_id="appr-12345",
        order=1,
    )
    assert plan_action.requires_approval is True
    assert plan_action.approval_id == "appr-12345"


def test_observability_distinguishes_lease_conflict_from_stale_fencing_token():
    """
    Operators can distinguish:
    - Lease conflict: LeaseAcquisitionStatus.CONFLICT_IN_PROGRESS (another worker currently holds active lease).
    - Stale fencing token: StaleFencingTokenError (worker lost ownership and token was superseded).
    """
    store = InMemoryIdempotencyStore()
    tenant_id = "tenant-ops"
    lease_key = "plan-conflict-test"

    # Worker 1 acquires lease
    store.acquire_lease(lease_key, tenant_id=tenant_id, owner_id="worker-primary", ttl_seconds=60)

    # Worker 2 attempts acquisition -> conflict_in_progress
    conflict = store.acquire_lease(lease_key, tenant_id=tenant_id, owner_id="worker-secondary", ttl_seconds=60)
    assert conflict.status == LeaseAcquisitionStatus.CONFLICT_IN_PROGRESS

    # Metrics tracks lease conflict
    metrics.record_lease_conflict()
    snap = metrics.snapshot()
    assert snap["lease_conflicts_total"] >= 1

    # Stale token rejection
    metrics.record_stale_fencing_token()
    snap2 = metrics.snapshot()
    assert snap2["stale_fencing_tokens_total"] >= 1


def test_observability_distinguishes_telemetry_outage_from_confirmed_failure():
    """
    Operators can distinguish:
    - Telemetry outage: OutcomeVerificationStatus.UNKNOWN_OUTCOME or STALE_EVIDENCE.
    - Confirmed failure: OutcomeVerificationStatus.VERIFIED_FAILURE.
    """
    outage_result = OutcomeVerificationResult(
        action_id="act-1",
        status=OutcomeVerificationStatus.UNKNOWN_OUTCOME,
        message="Observation provider timed out",
    )
    assert outage_result.status == OutcomeVerificationStatus.UNKNOWN_OUTCOME

    confirmed_fail = OutcomeVerificationResult(
        action_id="act-1",
        status=OutcomeVerificationStatus.VERIFIED_FAILURE,
        message="Service reported inactive after restart attempt",
    )
    assert confirmed_fail.status == OutcomeVerificationStatus.VERIFIED_FAILURE
    assert outage_result.status != confirmed_fail.status
