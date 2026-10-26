#!/usr/bin/env python3
"""
DevOps Jarvis — Database Disaster-Recovery and Backup/Restore Utility (M10.11).

Usage:
    python scripts/backup_restore.py backup [--dest DIR] [--retention-count N]
    python scripts/backup_restore.py restore --backup PATH --target-db DB [--allow-destructive] [--confirm DB]
    python scripts/backup_restore.py validate --db-url URL
    python scripts/backup_restore.py drill [--dest DIR]
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from dataclasses import asdict
from pathlib import Path

# Add src to sys.path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from jarvis.db.disaster_recovery import (
    DatabaseBackupService,
    DatabaseConfig,
    DatabaseRestoreService,
    DisasterRecoveryError,
    OperationalRecoveryValidator,
    execute_recovery_drill,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("jarvis.dr_cli")


def handle_backup(args: argparse.Namespace) -> int:
    try:
        service = DatabaseBackupService(default_backup_dir=args.dest)
        src_url = args.source_url or os.getenv(
            "JARVIS_DATABASE_URL",
            "postgresql+psycopg://jarvis:jarvis@localhost:5432/jarvis",
        )
        manifest = service.create_backup(
            source_config=src_url,
            destination_dir=args.dest,
            backup_name=args.name,
            retention_count=args.retention_count,
            retention_days=args.retention_days,
        )
        print("\n=== Backup Succeeded ===")
        print(manifest.to_json())
        return 0
    except DisasterRecoveryError as exc:
        logger.error("Backup failed: %s", exc)
        return 1
    except Exception as exc:
        logger.exception("Unexpected error during backup: %s", exc)
        return 2


def handle_restore(args: argparse.Namespace) -> int:
    try:
        service = DatabaseRestoreService()
        target_url = args.target_url or os.getenv(
            "JARVIS_DATABASE_URL",
            "postgresql+psycopg://jarvis:jarvis@localhost:5432/jarvis",
        )
        result = service.restore_backup(
            backup_path=args.backup,
            target_config=target_url,
            target_dbname=args.target_db,
            allow_destructive=args.allow_destructive,
            confirm_target_name=args.confirm_target_name,
            create_target_db=not args.no_create_db,
        )
        print("\n=== Restore Succeeded ===")
        print(json.dumps(result.__dict__, indent=2))
        return 0
    except DisasterRecoveryError as exc:
        logger.error("Restore failed: %s", exc)
        return 1
    except Exception as exc:
        logger.exception("Unexpected error during restore: %s", exc)
        return 2


def handle_validate(args: argparse.Namespace) -> int:
    try:
        if args.backup:
            b_path = Path(args.backup)
            if not b_path.exists():
                logger.error("Backup file does not exist: %s", b_path)
                return 1
            from jarvis.db.disaster_recovery import PgToolRunner
            runner = PgToolRunner()
            ret, toc_out, toc_err = runner.run_restore_list(b_path)
            if ret != 0:
                logger.error("TOC validation failed: %s", toc_err or toc_out)
                return 1
            toc_lines = [l for l in toc_out.splitlines() if l.strip() and not l.startswith(";")]
            print("\n=== Backup Artifact Validated ===")
            print(f"Artifact: {b_path} ({b_path.stat().st_size} bytes)")
            print(f"TOC Entry Count: {len(toc_lines)}")
            manifest_file = b_path.with_suffix(".manifest.json")
            if manifest_file.exists():
                print(f"Companion Manifest: {manifest_file.name} (Valid)")

        if args.db_url:
            validator = OperationalRecoveryValidator()
            report = validator.validate_restored_state(args.db_url)
            print("\n=== Database Validation Report ===")
            print(json.dumps(asdict(report), indent=2))
            if not report.valid:
                return 1

        if not args.backup and not args.db_url:
            logger.error("Either --backup / --backup-path or --db-url must be specified for validation.")
            return 2

        return 0
    except DisasterRecoveryError as exc:
        logger.error("Validation failed: %s", exc)
        return 1
    except Exception as exc:
        logger.exception("Unexpected error during validation: %s", exc)
        return 2


def handle_drill(args: argparse.Namespace) -> int:
    try:
        manifest, restore_res, report = execute_recovery_drill(
            source_url=args.source_url,
            backup_dir=args.dest,
        )
        print("\n=== DR Drill Complete ===")
        print(f"Backup Artifact: {manifest.backup_path} ({manifest.file_size_bytes} bytes)")
        print(f"Restore Result: {restore_res.status} ({restore_res.table_count} tables)")
        print(f"Validation Result: {'VALID' if report.valid else 'INVALID'}")
        if not report.valid:
            print(f"Issues: {report.issues}")
            return 1
        return 0
    except DisasterRecoveryError as exc:
        logger.error("DR drill failed: %s", exc)
        return 1
    except Exception as exc:
        logger.exception("Unexpected error during DR drill: %s", exc)
        return 2


def main() -> int:
    parser = argparse.ArgumentParser(
        description="DevOps Jarvis Disaster Recovery & Backup/Restore Utility",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    # Backup command
    backup_parser = subparsers.add_parser("backup", help="Create a logical database backup")
    backup_parser.add_argument("--source-url", default=None, help="PostgreSQL connection URL")
    backup_parser.add_argument("--dest", "--destination", dest="dest", default=None, help="Destination directory")
    backup_parser.add_argument("--name", "--backup-name", dest="name", default=None, help="Explicit backup filename")
    backup_parser.add_argument("--retention-count", type=int, default=None, help="Max backup files to retain")
    backup_parser.add_argument("--retention-days", type=int, default=None, help="Max backup age in days")
    backup_parser.set_defaults(func=handle_backup)

    # Restore command
    restore_parser = subparsers.add_parser("restore", help="Restore database from backup artifact")
    restore_parser.add_argument("--backup", "--backup-path", dest="backup", required=True, help="Path to backup .dump artifact")
    restore_parser.add_argument("--target-db", "--target-dbname", dest="target_db", required=True, help="Target database name")
    restore_parser.add_argument("--target-url", default=None, help="Target database connection URL")
    restore_parser.add_argument("--allow-destructive", action="store_true", help="Opt-in to destructive restore")
    restore_parser.add_argument("--confirm-target-name", default=None, help="Confirmation matching target db name")
    restore_parser.add_argument("--no-create-db", action="store_true", help="Do not attempt CREATE DATABASE")
    restore_parser.set_defaults(func=handle_restore)

    # Validate command
    validate_parser = subparsers.add_parser("validate", help="Validate operational state of a restored database or backup artifact")
    validate_parser.add_argument("--backup", "--backup-path", dest="backup", default=None, help="Path to backup .dump artifact to validate")
    validate_parser.add_argument("--db-url", default=None, help="Restored database connection URL")
    validate_parser.set_defaults(func=handle_validate)

    # Drill command
    drill_parser = subparsers.add_parser("drill", help="Execute an automated end-to-end DR drill")
    drill_parser.add_argument("--source-url", default=None, help="Source database connection URL")
    drill_parser.add_argument("--dest", "--destination", dest="dest", default=None, help="Directory to store drill backup")
    drill_parser.set_defaults(func=handle_drill)

    args = parser.parse_args()
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
