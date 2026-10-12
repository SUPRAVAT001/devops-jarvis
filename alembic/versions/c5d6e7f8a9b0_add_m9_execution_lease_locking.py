"""add_m9_execution_lease_locking

M9 Phase 2 — PostgreSQL Distributed Lease Locking & Concurrent Execution Safety

Revision ID: c5d6e7f8a9b0
Revises: b4c5d6e7f8a9
Create Date: 2026-10-12

Extends idempotency_records with distributed lease locking fields:
- status            VARCHAR(32)  — Lifecycle state (IN_PROGRESS, COMPLETED, FAILED)
- owner_id          VARCHAR(255) — Unique worker/process lease owner
- fencing_token     INTEGER      — Monotonic version/epoch counter preventing stale writes
- lease_expires_at  TIMESTAMPTZ  — Hard expiry for crash recovery
- payload_hash      VARCHAR(64)  — SHA-256 hash of normalized action payload to detect conflicting reuse
- updated_at        TIMESTAMPTZ  — Last renewal/update timestamp
- result            JSON         — Made nullable so in-progress leases do not require an immediate result

Indexes:
- ix_idempotency_lease_expires on (tenant_id, status, lease_expires_at)
"""

from alembic import op
import sqlalchemy as sa


revision = "c5d6e7f8a9b0"
down_revision = "b4c5d6e7f8a9"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # 1. Add lease lifecycle and fencing columns
    op.add_column(
        "idempotency_records",
        sa.Column("status", sa.String(32), nullable=False, server_default="COMPLETED"),
    )
    op.add_column(
        "idempotency_records",
        sa.Column("owner_id", sa.String(255), nullable=True),
    )
    op.add_column(
        "idempotency_records",
        sa.Column("fencing_token", sa.Integer(), nullable=False, server_default="1"),
    )
    op.add_column(
        "idempotency_records",
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "idempotency_records",
        sa.Column("payload_hash", sa.String(64), nullable=True),
    )
    op.add_column(
        "idempotency_records",
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=True),
    )

    # 2. Allow result to be NULL for in-progress operations
    op.alter_column(
        "idempotency_records",
        "result",
        existing_type=sa.JSON(),
        nullable=True,
    )

    # 3. Create index for lease expiry queries
    op.create_index(
        "ix_idempotency_lease_expires",
        "idempotency_records",
        ["tenant_id", "status", "lease_expires_at"],
    )


def downgrade() -> None:
    op.drop_index("ix_idempotency_lease_expires", table_name="idempotency_records")

    op.alter_column(
        "idempotency_records",
        "result",
        existing_type=sa.JSON(),
        nullable=False,
    )

    op.drop_column("idempotency_records", "updated_at")
    op.drop_column("idempotency_records", "payload_hash")
    op.drop_column("idempotency_records", "lease_expires_at")
    op.drop_column("idempotency_records", "fencing_token")
    op.drop_column("idempotency_records", "owner_id")
    op.drop_column("idempotency_records", "status")
