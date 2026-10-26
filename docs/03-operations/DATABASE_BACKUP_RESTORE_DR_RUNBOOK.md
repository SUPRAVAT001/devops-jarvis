# PostgreSQL Backup, Restore, and Disaster-Recovery Operational Runbook

## Overview

This runbook documents the governed, verifiable database backup, restoration, and disaster-recovery procedure for DevOps Jarvis.

DevOps Jarvis uses PostgreSQL custom format archives (`pg_dump -Fc`) containing compressed data, table of contents (TOC), and schema metadata. The procedure enforces strict credential isolation, protected-target safeguards, schema compatibility verification, and post-restoration domain state validation.

---

## 1. Prerequisites and Required Configuration

### System Dependencies
- **PostgreSQL Client Utilities**: `pg_dump` and `pg_restore` (version 16 or 17 recommended) available on the host `PATH`, OR Docker runtime with the `jarvis-postgres` container running.
- **Python Runtime**: Python 3.11+ with project dependencies installed (`sqlalchemy`, `psycopg`).

### Environment Variables
- `JARVIS_DATABASE_URL`: Primary source database connection URL (e.g., `postgresql+psycopg://jarvis:***@localhost:5432/jarvis`).
- `JARVIS_PG_DOCKER_CONTAINER`: (Optional) Docker container name if using containerized PostgreSQL tools (default: `jarvis-postgres`).
- `PGPASSWORD`: Used internally by subprocess environment wrappers; **never passed via command-line arguments**.

---

## 2. Backup Creation and Integrity Verification

### Execution Command
To create a logical backup:
```bash
./.venv/bin/python scripts/backup_restore.py backup --dest /var/backups/jarvis --retention-count 7
```

### Safety & Integrity Invariants
1. **Zero Credential Leakage**: Database passwords are provided to `pg_dump` solely via isolated environment variables. Command logs, process lists, and terminal outputs redact passwords automatically.
2. **Table of Contents (TOC) Verification**: Immediately following dump creation, `pg_restore --list` is executed against the archive. The backup is rejected if the TOC cannot be parsed or contains zero tables.
3. **SHA-256 Manifest**: A companion `.manifest.json` file is written alongside the `.dump` artifact, containing file size, SHA-256 hash, timestamp, table inventory, and source metadata.
4. **Retention Guard**: Older backups are pruned **only** if `--retention-count` or `--retention-days` is explicitly specified with a positive integer. Unrelated files in the backup directory are never modified.

---

## 3. Safe Isolated Restoration Procedure

To prevent accidental data loss or disruption to running control plane instances, restoration **strictly prohibits** restoring over protected databases by default.

### Protected Database Names
Restoration to the following target names is rejected unless explicitly authorized:
- `production`, `prod`, `jarvis_prod`, `jarvis_production`, `postgres`, `template1`
- Any target database name matching the active live database.

### Authorized Destructive Override
If an operator intends to overwrite a protected database, both flags are mandatory:
```bash
--allow-destructive --confirm-target-name <target_db_name>
```
If `--confirm-target-name` does not match `<target_db_name>` character-for-character, the operation is blocked.

### Recommended: Isolated Restoration Drill
Operators should restore into a fresh, isolated target database:
```bash
./.venv/bin/python scripts/backup_restore.py restore \
    --backup /var/backups/jarvis/jarvis_backup_jarvis_20261026_113000.dump \
    --target-db jarvis_restore_test_20261026
```

---

## 4. Post-Restoration Operational Validation

Before routing traffic to a restored database, operators must validate operational state integrity:
```bash
./.venv/bin/python scripts/backup_restore.py validate \
    --db-url postgresql+psycopg://jarvis:***@localhost:5432/jarvis_restore_test_20261026
```

The validation procedure programmatically asserts:
1. **Schema Migration State**: Verifies `alembic_version` matches the expected deployment revision.
2. **Domain Entity Integrity**: Asserts non-empty or coherent record counts across `tasks`, `task_state_transitions`, `approvals`, `incidents`, and `idempotency_records`.
3. **Tenant Isolation**: Queries tenant-partitioned tables to confirm records remain strictly isolated between tenants with zero cross-tenant contamination.
4. **Interrupted Workflow Safety**:
   - In-flight tasks (`executing`, `simulating`, `checking_policy`, `awaiting_approval`) **must remain** in their in-flight state.
   - Restored tasks are **never** blindly marked `success`.
   - Authoritative postcondition reconciliation is required before any retried dispatch.
   - Idempotency leases preserve fencing tokens to prevent stale workers from executing actions.

---

## 5. Automated Disaster-Recovery Drill

An end-to-end automated drill can be executed on demand:
```bash
./.venv/bin/python scripts/backup_restore.py drill --dest /tmp/jarvis_drill
```
This command:
1. Generates a fresh backup archive.
2. Provisions a temporary test database (`jarvis_dr_drill_<timestamp>`).
3. Restores the archive.
4. Validates schema and domain state.
5. Cleanly drops the temporary test database upon completion.

---

## 6. Recovery Prerequisites and Known Limitations

1. **Recovery Point Objective (RPO) & Recovery Time Objective (RTO)**:
   - Logical backups represent a point-in-time snapshot. Uncommitted or post-backup transactions are not captured.
   - RPO is determined by backup scheduling frequency (e.g. hourly or daily).
   - RTO is determined by database size, archive decompression speed, and network throughput (typically ~1–5 seconds for development/staging datasets; benchmarked at < 5s for the standard test dataset).
   - Continuous Point-in-Time Recovery (PITR) requires PostgreSQL WAL archiving (e.g. `pgBackRest` or `wal-g`), which is outside the scope of logical `pg_dump` procedures.
2. **External System Actuation**:
   - Database restoration **does not** undo external infrastructure mutations already applied to Kubernetes clusters or remote host supervisors prior to backup.
   - Post-restore recovery flows must reconcile external infrastructure state against authoritative postconditions before resuming execution.
