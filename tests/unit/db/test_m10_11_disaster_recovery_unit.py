"""
Unit Tests for M10.11 PostgreSQL Disaster Recovery, Backup, and Restore.

Validates:
1. DatabaseConfig parsing, URL generation, and safe credential redaction.
2. BackupService configuration validation and failure handling.
3. Protected-target safeguards (rejection of production, prod, live DB overwrite without explicit opt-in).
4. Schema compatibility validation (rejection of dumps missing core tables).
5. Retention policy enforcement with safe pruning boundaries.
6. Credential redaction in errors, logs, and command outputs.
"""

from __future__ import annotations

import os
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from jarvis.db.disaster_recovery import (
    BackupConfigurationError,
    BackupExecutionError,
    BackupManifest,
    CorruptBackupArtifactError,
    DatabaseBackupService,
    DatabaseConfig,
    DatabaseRestoreService,
    IncompatibleSchemaError,
    PgToolRunner,
    ProtectedTargetError,
    RestoreConfigurationError,
)


# ==============================================================================
# Suite 1: Configuration & Credential Redaction
# ==============================================================================


def test_database_config_parsing_and_safe_url():
    """DatabaseConfig extracts connection details and redacts password in safe_url."""
    raw_url = "postgresql+psycopg://admin_user:SuperSecretPassword123@db.ops.internal:5432/jarvis_main"
    config = DatabaseConfig.from_url(raw_url)

    assert config.user == "admin_user"
    assert config.password == "SuperSecretPassword123"
    assert config.host == "db.ops.internal"
    assert config.port == 5432
    assert config.dbname == "jarvis_main"
    assert config.scheme == "postgresql+psycopg"

    # Redaction
    assert "SuperSecretPassword123" not in config.safe_url
    assert "postgresql+psycopg://admin_user:[REDACTED]@db.ops.internal:5432/jarvis_main" in config.safe_url


def test_database_config_empty_url_raises_error():
    """Empty database URL raises BackupConfigurationError."""
    with pytest.raises(BackupConfigurationError):
        DatabaseConfig.from_url("")


def test_database_config_build_url_swaps_database():
    """build_url can target a different database on the same host."""
    config = DatabaseConfig.from_url("postgresql+psycopg://user:pass@localhost:5432/source_db")
    target_url = config.build_url("test_target_db")
    assert target_url == "postgresql+psycopg://user:pass@localhost:5432/test_target_db"


# ==============================================================================
# Suite 2: Backup Failures and Integrity Handling
# ==============================================================================


def test_backup_fails_if_command_returns_nonzero(tmp_path: Path):
    """When pg_dump exits with a non-zero return code, BackupExecutionError is raised."""
    mock_runner = MagicMock(spec=PgToolRunner)
    mock_runner.run_dump.return_value = (1, "", "Connection to server at 'localhost' failed")

    service = DatabaseBackupService(runner=mock_runner, default_backup_dir=tmp_path)
    config = DatabaseConfig.from_url("postgresql+psycopg://u:p@localhost:5432/jarvis")

    with pytest.raises(BackupExecutionError) as exc_info:
        service.create_backup(config, destination_dir=tmp_path)

    assert "Backup command failed for database 'jarvis'" in str(exc_info.value)
    assert "Connection to server" in str(exc_info.value)


def test_backup_fails_if_artifact_missing_or_empty(tmp_path: Path):
    """If pg_dump exits 0 but does not produce a valid non-empty file, fail visibly."""
    mock_runner = MagicMock(spec=PgToolRunner)
    # Runner simulates 0 code but does not write to file
    mock_runner.run_dump.return_value = (0, "OK", "")

    service = DatabaseBackupService(runner=mock_runner, default_backup_dir=tmp_path)
    config = DatabaseConfig.from_url("postgresql+psycopg://u:p@localhost:5432/jarvis")

    with pytest.raises(BackupExecutionError) as exc_info:
        service.create_backup(config, destination_dir=tmp_path)

    assert "valid non-empty file" in str(exc_info.value)


def test_backup_fails_if_toc_inspection_fails(tmp_path: Path):
    """If pg_restore --list fails on the produced artifact, CorruptBackupArtifactError is raised."""
    mock_runner = MagicMock(spec=PgToolRunner)

    def write_dummy_dump(config, out_file, **kwargs):
        out_file.write_bytes(b"corrupted binary data")
        return 0, "", ""

    mock_runner.run_dump.side_effect = write_dummy_dump
    mock_runner.run_restore_list.return_value = (1, "", "input file appears to be corrupted")

    service = DatabaseBackupService(runner=mock_runner, default_backup_dir=tmp_path)
    config = DatabaseConfig.from_url("postgresql+psycopg://u:p@localhost:5432/jarvis")

    with pytest.raises(CorruptBackupArtifactError) as exc_info:
        service.create_backup(config, destination_dir=tmp_path, validate_artifact=True)

    assert "corrupted" in str(exc_info.value)


def test_backup_manifest_creation_and_retention(tmp_path: Path):
    """Successful backup writes a companion .manifest.json and prunes only matching backups."""
    mock_runner = MagicMock(spec=PgToolRunner)

    def write_valid_dump(config, out_file, **kwargs):
        out_file.write_bytes(b"dummy archive data")
        return 0, "", ""

    mock_runner.run_dump.side_effect = write_valid_dump
    toc_output = (
        "; Table of Contents\n"
        "217; 1259 16389 TABLE public alembic_version jarvis\n"
        "220; 1259 40571 TABLE public tasks jarvis\n"
    )
    mock_runner.run_restore_list.return_value = (0, toc_output, "")

    service = DatabaseBackupService(runner=mock_runner, default_backup_dir=tmp_path)
    config = DatabaseConfig.from_url("postgresql+psycopg://u:p@localhost:5432/jarvis")

    # Create 3 backups
    m1 = service.create_backup(config, destination_dir=tmp_path, backup_name="jarvis_backup_jarvis_1")
    m2 = service.create_backup(config, destination_dir=tmp_path, backup_name="jarvis_backup_jarvis_2")
    m3 = service.create_backup(
        config,
        destination_dir=tmp_path,
        backup_name="jarvis_backup_jarvis_3",
        retention_count=2,
    )

    manifest_file = Path(m3.backup_path).with_suffix(".manifest.json")
    assert manifest_file.exists()
    loaded_manifest = BackupManifest.from_json(manifest_file.read_text())
    assert loaded_manifest.source_database == "jarvis"
    assert "alembic_version" in loaded_manifest.detected_tables
    assert "tasks" in loaded_manifest.detected_tables

    # Check retention: only 2 newest should remain
    remaining = list(tmp_path.glob("jarvis_backup_jarvis_*.dump"))
    assert len(remaining) == 2
    assert not (tmp_path / "jarvis_backup_jarvis_1.dump").exists()


# ==============================================================================
# Suite 3: Restore Safeguards & Protected Targets
# ==============================================================================


def test_restore_rejects_missing_target_database(tmp_path: Path):
    """Restoration without an explicit target database name is rejected."""
    service = DatabaseRestoreService()
    fake_dump = tmp_path / "test.dump"
    fake_dump.write_bytes(b"data")

    with pytest.raises(RestoreConfigurationError):
        service.restore_backup(
            backup_path=fake_dump,
            target_config=DatabaseConfig.from_url("postgresql+psycopg://u:p@localhost:5432/jarvis"),
            target_dbname="",
        )


@pytest.mark.parametrize("protected_name", ["production", "prod", "jarvis_prod", "postgres"])
def test_restore_rejects_protected_targets_by_default(tmp_path: Path, protected_name: str):
    """Restoring over protected databases is rejected with ProtectedTargetError."""
    service = DatabaseRestoreService()
    fake_dump = tmp_path / "test.dump"
    fake_dump.write_bytes(b"data")

    with pytest.raises(ProtectedTargetError) as exc_info:
        service.restore_backup(
            backup_path=fake_dump,
            target_config=DatabaseConfig.from_url(f"postgresql+psycopg://u:p@localhost:5432/{protected_name}"),
            target_dbname=protected_name,
            allow_destructive=False,
        )

    assert "protected" in str(exc_info.value)


def test_restore_rejects_live_database_overwrite_without_confirmation(tmp_path: Path):
    """Restoring over the active source database requires allow_destructive and exact name confirmation."""
    service = DatabaseRestoreService()
    fake_dump = tmp_path / "test.dump"
    fake_dump.write_bytes(b"data")

    # Mismatched confirmation
    with pytest.raises(ProtectedTargetError) as exc_info:
        service.restore_backup(
            backup_path=fake_dump,
            target_config=DatabaseConfig.from_url("postgresql+psycopg://u:p@localhost:5432/jarvis"),
            target_dbname="jarvis",
            allow_destructive=True,
            confirm_target_name="different_name",
        )

    assert "Destructive restoration rejected" in str(exc_info.value)


def test_restore_rejects_incompatible_schema_missing_core_tables(tmp_path: Path):
    """Restoration validates schema compatibility and rejects dumps missing core tables."""
    fake_dump = tmp_path / "incompatible.dump"
    fake_dump.write_bytes(b"valid binary format but incomplete tables")

    mock_runner = MagicMock(spec=PgToolRunner)
    # TOC missing 'idempotency_records' and 'approvals'
    toc_output = (
        "; Table of Contents\n"
        "217; 1259 16389 TABLE public alembic_version jarvis\n"
        "220; 1259 40571 TABLE public tasks jarvis\n"
        "221; 1259 40572 TABLE public task_state_transitions jarvis\n"
        "222; 1259 40573 TABLE public incidents jarvis\n"
    )
    mock_runner.run_restore_list.return_value = (0, toc_output, "")

    service = DatabaseRestoreService(runner=mock_runner)
    config = DatabaseConfig.from_url("postgresql+psycopg://u:p@localhost:5432/source_db")

    with pytest.raises(IncompatibleSchemaError) as exc_info:
        service.restore_backup(
            backup_path=fake_dump,
            target_config=config,
            target_dbname="isolated_test_db",
            create_target_db=False,
        )

    assert "missing core required tables" in str(exc_info.value)
    assert "approvals" in str(exc_info.value) or "idempotency_records" in str(exc_info.value)


# ==============================================================================
# Suite 4: Credential Redaction & Security
# ==============================================================================


def test_sanitize_text_redacts_database_urls():
    """sanitize_text redacts passwords embedded in database URLs."""
    from jarvis.db.disaster_recovery import sanitize_text

    raw = "psql: error: connection to server at 'db.internal', port 5432 failed: FATAL: password authentication failed for user 'jarvis' via postgresql://jarvis:SuperSecretPass123!@db.internal:5432/jarvis"
    sanitized = sanitize_text(raw)

    assert "SuperSecretPass123!" not in sanitized
    assert "postgresql://jarvis:[REDACTED]@db.internal:5432/jarvis" in sanitized


def test_sanitize_text_preserves_clean_strings():
    """sanitize_text preserves normal log messages without modifications."""
    from jarvis.db.disaster_recovery import sanitize_text

    msg = "pg_dump: creating TABLE public.tasks"
    assert sanitize_text(msg) == msg


# ==============================================================================
# Suite 5: Operational Recovery Validation Logic (Mocks)
# ==============================================================================


def test_validator_detects_interrupted_workflow_safety_breach():
    """
    If an in-flight interrupted task is unexpectedly marked 'success' without reconciliation,
    the validator flags it and marks the recovery report as invalid.
    """
    from jarvis.db.disaster_recovery import OperationalRecoveryValidator

    validator = OperationalRecoveryValidator()

    mock_engine = MagicMock()
    mock_conn = MagicMock()
    mock_engine.connect.return_value.__enter__.return_value = mock_conn

    # 1. Alembic version query returns 'rev1'
    mock_conn.execute.return_value.fetchone.side_effect = [
        ("rev1",),  # alembic_version
    ]
    # 2. Table count queries return 10
    mock_conn.execute.return_value.scalar.return_value = 10

    # 3. Tenant A vs Tenant B queries return disjoint sets
    # 4. Interrupted tasks query returns a task that was marked 'success'
    def mock_execute(stmt, params=None):
        sql_str = str(stmt)
        result_mock = MagicMock()
        if "alembic_version" in sql_str:
            result_mock.fetchone.return_value = ("rev1",)
        elif "count(*)" in sql_str:
            result_mock.scalar.return_value = 5
        elif "tenant_id = :t" in sql_str:
            if params and params.get("t") == "tenant-alpha":
                result_mock.fetchall.return_value = [("task-1", "tenant-alpha")]
            else:
                result_mock.fetchall.return_value = [("task-2", "tenant-bravo")]
        elif "WHERE state IN ('executing'" in sql_str:
            # Simulated failure: task-1 was improperly marked 'success'
            result_mock.fetchall.return_value = [("task-1", "success")]
        elif "WHERE owner_id IS NOT NULL" in sql_str:
            result_mock.fetchall.return_value = [("key-1", "worker-1", 1)]
        else:
            result_mock.fetchall.return_value = []
            result_mock.fetchone.return_value = None
            result_mock.scalar.return_value = 1
        return result_mock

    mock_conn.execute.side_effect = mock_execute

    with patch("jarvis.db.disaster_recovery.create_engine", return_value=mock_engine):
        report = validator.validate_restored_state("postgresql+psycopg://u:p@localhost:5432/test_db")

    assert report.valid is False
    assert report.interrupted_workflow_safety_verified is False
    assert any("improperly advanced to 'success'" in issue for issue in report.issues)


def test_validator_detects_tenant_isolation_overlap():
    """
    If tasks are shared or leaked between tenants, the validator reports a tenant isolation breach.
    """
    from jarvis.db.disaster_recovery import OperationalRecoveryValidator

    validator = OperationalRecoveryValidator()
    mock_engine = MagicMock()
    mock_conn = MagicMock()
    mock_engine.connect.return_value.__enter__.return_value = mock_conn

    def mock_execute(stmt, params=None):
        sql_str = str(stmt)
        result_mock = MagicMock()
        if "alembic_version" in sql_str:
            result_mock.fetchone.return_value = ("rev1",)
        elif "count(*)" in sql_str:
            result_mock.scalar.return_value = 5
        elif "tenant_id = :t" in sql_str:
            # Overlap: task-leaked is returned for BOTH tenants!
            result_mock.fetchall.return_value = [("task-leaked", "shared")]
        elif "WHERE state IN ('executing'" in sql_str:
            result_mock.fetchall.return_value = [("task-in-flight", "executing")]
        elif "WHERE owner_id IS NOT NULL" in sql_str:
            result_mock.fetchall.return_value = []
        else:
            result_mock.fetchall.return_value = []
            result_mock.fetchone.return_value = None
            result_mock.scalar.return_value = 1
        return result_mock

    mock_conn.execute.side_effect = mock_execute

    with patch("jarvis.db.disaster_recovery.create_engine", return_value=mock_engine):
        report = validator.validate_restored_state("postgresql+psycopg://u:p@localhost:5432/test_db")

    assert report.valid is False
    assert report.tenant_isolation_verified is False
    assert any("Tenant isolation breach detected" in issue for issue in report.issues)


# ==============================================================================
# Suite 6: Tool Runner Security & Subprocess Isolation
# ==============================================================================


def test_pg_tool_runner_passes_password_via_environment_not_cli_args(tmp_path: Path):
    """PgToolRunner must never expose passwords on the command-line arguments."""
    runner = PgToolRunner(prefer_host_tools=True)
    config = DatabaseConfig.from_url("postgresql+psycopg://my_user:TopSecret123@localhost:5432/jarvis")
    dummy_out = tmp_path / "test.dump"

    with patch("shutil.which", return_value="/usr/bin/pg_dump"), \
         patch("subprocess.run") as mock_run:
        mock_run.return_value = MagicMock(returncode=0, stdout="", stderr="")
        runner.run_dump(config, dummy_out)

        assert mock_run.called
        call_args, call_kwargs = mock_run.call_args
        cmd = call_args[0]
        env = call_kwargs["env"]

        # Password must NOT be in cmd
        for arg in cmd:
            assert "TopSecret123" not in arg

        # Password must be in isolated env
        assert env.get("PGPASSWORD") == "TopSecret123"
        assert env.get("PGUSER") == "my_user"


# ==============================================================================
# Suite 7: Target Alias Bypass & Partial Failure Isolation
# ==============================================================================


@pytest.mark.parametrize(
    "alias_target",
    [
        "jarvis",                     # Active DB even when config points to postgres
        "jarvis?sslmode=disable",     # Query parameter decoration
        "\"production\"",             # Quoted production
        "/jarvis",                    # Leading slash
        "jarvis_prod",                # Suffix prod
        "template1",                  # System template
        "postgres",                   # Maintenance DB
        "PROD",                       # Uppercase prod
    ],
)
def test_restore_rejects_protected_targets_with_aliases_and_decorations(tmp_path: Path, alias_target: str):
    """Target identification cannot be bypassed using unexpected aliases or decorations."""
    fake_dump = tmp_path / "valid.dump"
    fake_dump.write_bytes(b"valid data")

    service = DatabaseRestoreService()
    # Configuration points to a different db 'maintenance_db', but target_dbname uses alias
    config = DatabaseConfig.from_url("postgresql+psycopg://jarvis:jarvis@localhost:5432/maintenance_db")

    with patch.dict(os.environ, {"JARVIS_DATABASE_URL": "postgresql+psycopg://jarvis:jarvis@localhost:5432/jarvis"}):
        with pytest.raises(ProtectedTargetError) as exc_info:
            service.restore_backup(
                backup_path=fake_dump,
                target_config=config,
                target_dbname=alias_target,
                allow_destructive=False,
            )
        assert "is protected or matches the active database" in str(exc_info.value)


def test_partial_failure_does_not_cleanup_preexisting_database(tmp_path: Path):
    """
    If pg_restore fails on a pre-existing target (create_target_db=False),
    the restore service must NEVER drop or cleanup the target database.
    """
    fake_dump = tmp_path / "valid.dump"
    fake_dump.write_bytes(b"data")

    mock_runner = MagicMock(spec=PgToolRunner)
    # Valid TOC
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
    # pg_restore fails with fatal error (exit code 2)
    mock_runner.run_restore.return_value = (2, "", "pg_restore: fatal error")

    service = DatabaseRestoreService(runner=mock_runner)
    config = DatabaseConfig.from_url("postgresql+psycopg://u:p@localhost:5432/source_db")

    from jarvis.db.disaster_recovery import RestoreExecutionError
    with pytest.raises(RestoreExecutionError):
        service.restore_backup(
            backup_path=fake_dump,
            target_config=config,
            target_dbname="my_existing_staging_db",
            create_target_db=False,      # Database was NOT created by this restore
            cleanup_target=True,         # Cleanup was requested, but must only apply if created
        )

    # run_sql_command must NOT have been called with DROP DATABASE
    for call in mock_runner.run_sql_command.call_args_list:
        args, _ = call
        assert "DROP DATABASE" not in args[1]
