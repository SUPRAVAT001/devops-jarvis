"""
M10.11: End-to-End PostgreSQL Disaster Recovery Integration Tests.

These tests execute against a real running PostgreSQL instance (jarvis-postgres).
They validate:
1. Real logical backup creation in custom archive format (-Fc) with SHA-256 manifest.
2. Safe restore into an isolated test database (never touching protected/production databases).
3. Operational recovery validation:
   - Preservation of Alembic schema version.
   - Preservation of domain record integrity across tasks, approvals, incidents, and audit trails.
   - Strict tenant isolation between tenants (tenant-alpha vs tenant-bravo).
   - Interrupted workflow safety (tasks marked EXECUTING / UNCERTAIN are preserved as in-flight
     and are never blindly advanced to SUCCESS).
   - Preservation of idempotency records and distributed fencing tokens to prevent unsafe duplicate dispatch.
4. Safeguards rejecting restore into protected databases.
5. Automated disaster recovery drill and CLI execution.
"""

from datetime import datetime, timezone, timedelta
from pathlib import Path
import subprocess
import sys
import uuid
import pytest
from sqlalchemy import create_engine, select, text

from jarvis.db.session import DATABASE_URL, SessionLocal, check_db_connectivity
from jarvis.db.models import (
    ApprovalModel,
    IdempotencyRecordModel,
    IncidentModel,
    TaskModel,
    TaskStateTransitionModel,
)
from jarvis.db.disaster_recovery import (
    DatabaseBackupService,
    DatabaseConfig,
    DatabaseRestoreService,
    OperationalRecoveryValidator,
    ProtectedTargetError,
    execute_recovery_drill,
)

pytestmark = pytest.mark.skipif(
    not check_db_connectivity(),
    reason="Live PostgreSQL database is not available for integration testing",
)


@pytest.fixture
def db_config() -> DatabaseConfig:
    return DatabaseConfig.from_url(DATABASE_URL)


@pytest.fixture
def unique_tenants() -> tuple[str, str]:
    suffix = uuid.uuid4().hex[:6]
    return f"dr-alpha-{suffix}", f"dr-bravo-{suffix}"


def test_real_postgresql_backup_and_manifest_generation(tmp_path: Path, db_config: DatabaseConfig):
    """
    Validate that DatabaseBackupService executes against real PostgreSQL,
    producing a valid non-empty custom format archive and companion SHA-256 manifest.
    """
    backup_service = DatabaseBackupService(default_backup_dir=tmp_path)
    backup_name = f"test_e2e_backup_{uuid.uuid4().hex[:8]}"

    manifest = backup_service.create_backup(
        source_config=db_config,
        destination_dir=tmp_path,
        backup_name=backup_name,
        validate_artifact=True,
    )

    dump_path = Path(manifest.backup_path)
    assert dump_path.exists(), f"Dump file {dump_path} does not exist"
    assert dump_path.stat().st_size > 1000, "Dump file size should be substantial"

    manifest_path = dump_path.with_suffix(".manifest.json")
    assert manifest_path.exists(), f"Manifest file {manifest_path} does not exist"

    assert manifest.source_database == db_config.dbname
    assert manifest.format == "custom"
    assert manifest.toc_entry_count > 0
    assert "alembic_version" in manifest.detected_tables
    assert "tasks" in manifest.detected_tables
    assert "approvals" in manifest.detected_tables
    assert "idempotency_records" in manifest.detected_tables
    assert "incidents" in manifest.detected_tables
    assert len(manifest.sha256_checksum) == 64


def test_real_postgresql_restore_into_isolated_db_and_operational_validation(
    tmp_path: Path,
    db_config: DatabaseConfig,
    unique_tenants: tuple[str, str],
):
    """
    End-to-End Test:
    1. Seed representative domain records in the live DB (tenant isolation, interrupted workflow, approvals, idempotency).
    2. Create a backup.
    3. Clean test records from live DB.
    4. Restore backup into a freshly created, isolated test database.
    5. Validate operational recovery on the isolated database:
       - In-flight 'executing' task remains 'executing' (not 'success').
       - 'awaiting_approval' task remains 'awaiting_approval'.
       - Idempotency lease owner and fencing token are preserved.
       - Tenant isolation is strictly preserved.
       - Audit history transitions are intact.
    6. Drop isolated test database.
    """
    tenant_a, tenant_b = unique_tenants
    now = datetime.now(timezone.utc)
    task_executing_id = f"task-exec-{uuid.uuid4().hex[:8]}"
    task_approval_id = f"task-appr-{uuid.uuid4().hex[:8]}"
    task_bravo_id = f"task-bravo-{uuid.uuid4().hex[:8]}"
    approval_id = f"appr-{uuid.uuid4().hex[:8]}"
    incident_id = f"inc-{uuid.uuid4().hex[:8]}"
    idempotency_key = f"idem-key-{uuid.uuid4().hex[:8]}"
    transition_id = f"trans-{uuid.uuid4().hex[:8]}"

    # Step 1: Seed representative records in source DB
    with SessionLocal() as session:
        # Tenant A: Interrupted in-flight task
        t_exec = TaskModel(
            task_id=task_executing_id,
            tenant_id=tenant_a,
            user_id="operator-1",
            state="executing",
            current_step="run_diagnostic_check",
            attempt=1,
            created_at=now - timedelta(minutes=5),
            updated_at=now,
        )
        # Tenant A: Task awaiting approval
        t_appr = TaskModel(
            task_id=task_approval_id,
            tenant_id=tenant_a,
            user_id="operator-1",
            state="awaiting_approval",
            current_step="restart_deployment",
            attempt=1,
            created_at=now - timedelta(minutes=10),
            updated_at=now,
        )
        # Tenant B: Task in simulating state
        t_bravo = TaskModel(
            task_id=task_bravo_id,
            tenant_id=tenant_b,
            user_id="operator-2",
            state="simulating",
            current_step="simulate_canary",
            attempt=1,
            created_at=now - timedelta(minutes=2),
            updated_at=now,
        )
        # Audit record
        trans = TaskStateTransitionModel(
            transition_id=transition_id,
            task_id=task_executing_id,
            tenant_id=tenant_a,
            from_state="simulating",
            to_state="executing",
            reason="Approved execution triggered",
            created_at=now,
        )
        # Approval record
        appr = ApprovalModel(
            approval_id=approval_id,
            task_id=task_approval_id,
            action_id="act-remediation-restart",
            tenant_id=tenant_a,
            requester_id="operator-1",
            reason="Restart pods to mitigate memory pressure",
            status="pending",
            expires_at=now + timedelta(hours=1),
            created_at=now,
        )
        # Idempotency record with distributed lease and fencing token
        idem = IdempotencyRecordModel(
            tenant_id=tenant_a,
            idempotency_key=idempotency_key,
            task_id=task_executing_id,
            action_id="act-remediation-restart",
            action_type="restart_deployment",
            status="LOCKED",
            owner_id="worker-agent-dr-1",
            fencing_token=42,
            lease_expires_at=now + timedelta(minutes=15),
            created_at=now,
            updated_at=now,
        )
        # Incident record
        inc = IncidentModel(
            incident_id=incident_id,
            tenant_id=tenant_a,
            status="investigating",
            severity="high",
            title="DR Integration Memory Leak",
            summary="Worker high memory utilization under load",
            environment="production",
            dedup_key=f"dedup-{uuid.uuid4().hex[:8]}",
            started_at=now,
            last_observed_at=now,
            created_at=now,
            updated_at=now,
        )

        session.add_all([t_exec, t_appr, t_bravo, trans, appr, idem, inc])
        session.commit()

    isolated_db_name = f"jarvis_dr_test_{uuid.uuid4().hex[:8]}"

    try:
        # Step 2: Create backup containing the seeded state
        backup_service = DatabaseBackupService(default_backup_dir=tmp_path)
        manifest = backup_service.create_backup(
            source_config=db_config,
            destination_dir=tmp_path,
            backup_name=f"backup_for_restore_{isolated_db_name}",
        )

        # Step 3: Remove seeded records from source DB to ensure source remains clean
        with SessionLocal() as session:
            session.query(TaskStateTransitionModel).filter_by(transition_id=transition_id).delete()
            session.query(ApprovalModel).filter_by(approval_id=approval_id).delete()
            session.query(IdempotencyRecordModel).filter_by(idempotency_key=idempotency_key, tenant_id=tenant_a).delete()
            session.query(TaskModel).filter(TaskModel.task_id.in_([task_executing_id, task_approval_id, task_bravo_id])).delete()
            session.query(IncidentModel).filter_by(incident_id=incident_id).delete()
            session.commit()

        # Step 4: Restore backup into the newly created isolated test database
        restore_service = DatabaseRestoreService()
        restore_res = restore_service.restore_backup(
            backup_path=manifest.backup_path,
            target_config=db_config,
            target_dbname=isolated_db_name,
            create_target_db=True,
            cleanup_target=False,
        )
        assert restore_res.status == "success"
        assert restore_res.target_database == isolated_db_name
        assert restore_res.table_count >= 5

        # Step 5: Direct verification on isolated database
        isolated_url = db_config.build_url(target_dbname=isolated_db_name)
        isolated_engine = create_engine(isolated_url, pool_pre_ping=True)

        with isolated_engine.connect() as conn:
            # 5a. Interrupted workflow safety check:
            # Task that was executing must NOT be marked success
            row_exec = conn.execute(
                select(TaskModel.state, TaskModel.current_step).where(TaskModel.task_id == task_executing_id)
            ).fetchone()
            assert row_exec is not None
            assert row_exec[0] == "executing", "Interrupted executing task must remain executing, never blindly marked success"
            assert row_exec[0] != "success"

            row_appr = conn.execute(
                select(TaskModel.state).where(TaskModel.task_id == task_approval_id)
            ).fetchone()
            assert row_appr is not None
            assert row_appr[0] == "awaiting_approval"

            # 5b. Approval record verification
            appr_row = conn.execute(
                select(ApprovalModel.status, ApprovalModel.reason).where(ApprovalModel.approval_id == approval_id)
            ).fetchone()
            assert appr_row is not None
            assert appr_row[0] == "pending"

            # 5c. Idempotency and lease owner verification (prevents unsafe duplicate dispatch)
            idem_row = conn.execute(
                select(IdempotencyRecordModel.owner_id, IdempotencyRecordModel.fencing_token, IdempotencyRecordModel.status)
                .where(IdempotencyRecordModel.idempotency_key == idempotency_key)
            ).fetchone()
            assert idem_row is not None
            assert idem_row[0] == "worker-agent-dr-1"
            assert idem_row[1] == 42
            assert idem_row[2] == "LOCKED"

            # 5d. Incident verification
            inc_row = conn.execute(
                select(IncidentModel.title, IncidentModel.status).where(IncidentModel.incident_id == incident_id)
            ).fetchone()
            assert inc_row is not None
            assert inc_row[0] == "DR Integration Memory Leak"
            assert inc_row[1] == "investigating"

            # 5e. Audit history verification
            trans_row = conn.execute(
                select(TaskStateTransitionModel.from_state, TaskStateTransitionModel.to_state)
                .where(TaskStateTransitionModel.transition_id == transition_id)
            ).fetchone()
            assert trans_row is not None
            assert trans_row[0] == "simulating"
            assert trans_row[1] == "executing"

            # 5f. Strict tenant isolation verification
            tasks_alpha = conn.execute(
                select(TaskModel.task_id).where(TaskModel.tenant_id == tenant_a)
            ).fetchall()
            alpha_ids = {r[0] for r in tasks_alpha}
            assert task_executing_id in alpha_ids
            assert task_approval_id in alpha_ids
            assert task_bravo_id not in alpha_ids

            tasks_bravo = conn.execute(
                select(TaskModel.task_id).where(TaskModel.tenant_id == tenant_b)
            ).fetchall()
            bravo_ids = {r[0] for r in tasks_bravo}
            assert task_bravo_id in bravo_ids
            assert task_executing_id not in bravo_ids
            assert task_approval_id not in bravo_ids

        # Step 6: Operational validator report
        validator = OperationalRecoveryValidator()
        report = validator.validate_restored_state(
            isolated_url,
            test_tenant_a=tenant_a,
            test_tenant_b=tenant_b,
        )
        assert report.valid is True, f"Operational validation failed: {report.issues}"
        assert report.tenant_isolation_verified is True
        assert report.interrupted_workflow_safety_verified is True
        assert report.audit_trail_preserved is True
        assert report.record_counts.get("tasks", 0) >= 3

    finally:
        # Step 7: Clean up isolated test database
        runner = restore_service._runner
        runner.run_sql_command(
            db_config,
            f"DROP DATABASE IF EXISTS {isolated_db_name} WITH (FORCE);",
            target_db="postgres",
        )


def test_real_postgresql_rejects_live_database_overwrite_without_explicit_opt_in(
    tmp_path: Path,
    db_config: DatabaseConfig,
):
    """Restoring over the live active database must be rejected by default."""
    backup_service = DatabaseBackupService(default_backup_dir=tmp_path)
    manifest = backup_service.create_backup(source_config=db_config, destination_dir=tmp_path)

    restore_service = DatabaseRestoreService()

    # Attempting to restore over the live active database without allow_destructive=True
    with pytest.raises(ProtectedTargetError) as exc_info:
        restore_service.restore_backup(
            backup_path=manifest.backup_path,
            target_config=db_config,
            target_dbname=db_config.dbname,
            allow_destructive=False,
        )
    assert "matches the active database" in str(exc_info.value)
    assert "Destructive restoration rejected" in str(exc_info.value)


def test_real_postgresql_rejects_protected_production_target(
    tmp_path: Path,
    db_config: DatabaseConfig,
):
    """Restoring into 'production' target is rejected."""
    backup_service = DatabaseBackupService(default_backup_dir=tmp_path)
    manifest = backup_service.create_backup(source_config=db_config, destination_dir=tmp_path)

    restore_service = DatabaseRestoreService()

    with pytest.raises(ProtectedTargetError) as exc_info:
        restore_service.restore_backup(
            backup_path=manifest.backup_path,
            target_config=db_config,
            target_dbname="production",
            allow_destructive=False,
        )
    assert "is protected" in str(exc_info.value)


def test_real_postgresql_automated_recovery_drill_e2e(tmp_path: Path, db_config: DatabaseConfig):
    """
    Exercise the full automated disaster recovery drill:
    1. Creates backup of live DB.
    2. Provisions temporary isolated DB.
    3. Restores into isolated DB.
    4. Validates operational state and tenant isolation.
    5. Cleans up isolated DB automatically.
    """
    drill_db_name = f"jarvis_drill_{uuid.uuid4().hex[:8]}"
    result = execute_recovery_drill(
        source_config=db_config,
        backup_dir=tmp_path,
        isolated_dbname=drill_db_name,
        cleanup_isolated_db=True,
    )

    assert result["status"] == "success"
    assert result["validation"]["valid"] is True
    assert result["validation"]["tenant_isolation_verified"] is True
    assert result["validation"]["interrupted_workflow_safety_verified"] is True
    assert result["isolated_database_cleaned_up"] is True


def test_real_postgresql_cli_backup_and_validate_e2e(tmp_path: Path, db_config: DatabaseConfig):
    """Validate that scripts/backup_restore.py CLI commands work end-to-end without credential leakage."""
    cli_path = Path(__file__).resolve().parent.parent.parent / "scripts" / "backup_restore.py"
    assert cli_path.exists()

    # 1. Execute CLI backup
    cmd_backup = [
        sys.executable,
        str(cli_path),
        "backup",
        "--destination", str(tmp_path),
        "--name", f"cli_test_backup_{uuid.uuid4().hex[:8]}",
    ]
    proc = subprocess.run(cmd_backup, capture_output=True, text=True, check=False)
    assert proc.returncode == 0, f"CLI backup failed: {proc.stderr}\n{proc.stdout}"
    assert "Backup Succeeded" in proc.stdout
    # Ensure plain text database credentials are never leaked in CLI output
    if db_config.password:
        assert f":{db_config.password}@" not in proc.stdout
        assert f":{db_config.password}@" not in proc.stderr

    # Locate dump and manifest
    dump_files = list(tmp_path.glob("cli_test_backup_*.dump"))
    assert len(dump_files) >= 1
    dump_file = dump_files[0]

    # 2. Execute CLI validate
    cmd_validate = [
        sys.executable,
        str(cli_path),
        "validate",
        "--backup-path", str(dump_file),
    ]
    proc_val = subprocess.run(cmd_validate, capture_output=True, text=True, check=False)
    assert proc_val.returncode == 0, f"CLI validate failed: {proc_val.stderr}\n{proc_val.stdout}"
    assert "TOC Entry Count" in proc_val.stdout
