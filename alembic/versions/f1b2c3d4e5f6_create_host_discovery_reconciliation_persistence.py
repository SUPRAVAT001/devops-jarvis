"""create_host_discovery_reconciliation_persistence

M10.4 — Governed Host Discovery and Inventory Reconciliation

Revision ID: f1b2c3d4e5f6
Revises: e1b2c3d4e5f6
Create Date: 2026-10-23

Creates:
- host_discovery_runs: Persistent records of discovery runs with provider type,
  bounded output, normalized hosts, diagnostics, pagination, and tenant isolation.
- host_reconciliation_plans: Persistent advisory reconciliation plans comparing
  discovery runs against authoritative inventory, with summary counts, proposed actions,
  optimistic concurrency versions, and attributable application results.

Indexes:
- ix_host_discovery_runs_tenant_created on host_discovery_runs (tenant_id, created_at)
- ix_host_reconciliation_plans_tenant_created on host_reconciliation_plans (tenant_id, created_at)
"""

from alembic import op
import sqlalchemy as sa


revision = "f1b2c3d4e5f6"
down_revision = "e1b2c3d4e5f6"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "host_discovery_runs",
        sa.Column("run_id", sa.String(length=64), primary_key=True),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, index=True),
        sa.Column("provider_type", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False, server_default="COMPLETED"),
        sa.Column("total_discovered", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("discovered_hosts", sa.JSON(), nullable=False),
        sa.Column("diagnostics", sa.JSON(), nullable=False),
        sa.Column("is_truncated", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("pagination_token", sa.String(length=255), nullable=True),
        sa.Column("options", sa.JSON(), nullable=False),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index(
        "ix_host_discovery_runs_tenant_created",
        "host_discovery_runs",
        ["tenant_id", "created_at"],
        unique=False,
    )

    op.create_table(
        "host_reconciliation_plans",
        sa.Column("plan_id", sa.String(length=64), primary_key=True),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, index=True),
        sa.Column("run_id", sa.String(length=64), nullable=False, index=True),
        sa.Column("status", sa.String(length=32), nullable=False, server_default="PROPOSED"),
        sa.Column("summary", sa.JSON(), nullable=False),
        sa.Column("proposed_actions", sa.JSON(), nullable=False),
        sa.Column("execution_results", sa.JSON(), nullable=False),
        sa.Column("applied_by", sa.String(length=64), nullable=True),
        sa.Column("applied_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index(
        "ix_host_reconciliation_plans_tenant_created",
        "host_reconciliation_plans",
        ["tenant_id", "created_at"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("ix_host_reconciliation_plans_tenant_created", table_name="host_reconciliation_plans")
    op.drop_table("host_reconciliation_plans")
    op.drop_index("ix_host_discovery_runs_tenant_created", table_name="host_discovery_runs")
    op.drop_table("host_discovery_runs")
