"""create cluster health snapshots and routing decisions tables for M3 Phase 3A

Revision ID: c3d4e5f6a7b8
Revises: b2c3d4e5f6a7
Create Date: 2026-10-02 13:00:00.000000

"""

from alembic import op
import sqlalchemy as sa


revision = "c3d4e5f6a7b8"
down_revision = "b2c3d4e5f6a7"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # 1. cluster_health_snapshots table
    op.create_table(
        "cluster_health_snapshots",
        sa.Column("snapshot_id", sa.String(length=36), primary_key=True),
        sa.Column("cluster_id", sa.String(length=36), nullable=False),
        sa.Column("tenant_id", sa.String(length=36), nullable=False),
        sa.Column("provider", sa.String(length=32), nullable=False),
        sa.Column("environment", sa.String(length=32), nullable=False),
        sa.Column("region", sa.String(length=32), nullable=False, server_default="local"),
        sa.Column("timestamp", sa.DateTime(timezone=True), nullable=False),
        sa.Column("health_status", sa.String(length=32), nullable=False, server_default="HEALTHY"),
        sa.Column("api_latency_ms", sa.Float(), nullable=False, server_default="0.0"),
        sa.Column("availability", sa.Float(), nullable=False, server_default="1.0"),
        sa.Column("capacity_summary", sa.JSON(), nullable=False, server_default="{}"),
        sa.Column("active_incident_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("active_critical_incident_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("recent_failure_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("recent_recovery_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("error_rate", sa.Float(), nullable=True),
        sa.Column("workload_health_summary", sa.JSON(), nullable=True),
        sa.Column("reason_codes", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("message", sa.Text(), nullable=True),
        sa.Column("metadata_json", sa.JSON(), nullable=False, server_default="{}"),
    )

    op.create_index(
        "ix_cluster_health_cluster_id",
        "cluster_health_snapshots",
        ["cluster_id"],
    )
    op.create_index(
        "ix_cluster_health_tenant_id",
        "cluster_health_snapshots",
        ["tenant_id"],
    )
    op.create_index(
        "ix_cluster_health_timestamp",
        "cluster_health_snapshots",
        ["timestamp"],
    )
    op.create_index(
        "ix_cluster_health_tenant_cluster_ts",
        "cluster_health_snapshots",
        ["tenant_id", "cluster_id", "timestamp"],
    )
    op.create_index(
        "ix_cluster_health_tenant_ts",
        "cluster_health_snapshots",
        ["tenant_id", "timestamp"],
    )

    # 2. cluster_routing_decisions table
    op.create_table(
        "cluster_routing_decisions",
        sa.Column("decision_id", sa.String(length=36), primary_key=True),
        sa.Column("tenant_id", sa.String(length=36), nullable=False),
        sa.Column("requested_environment", sa.String(length=32), nullable=False),
        sa.Column("selected_cluster_id", sa.String(length=36), nullable=True),
        sa.Column("status", sa.String(length=32), nullable=False, server_default="SELECTED"),
        sa.Column("candidate_cluster_ids", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("candidates", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("decision_reasons", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("decision_timestamp", sa.DateTime(timezone=True), nullable=False),
        sa.Column("policy_constraints", sa.JSON(), nullable=False, server_default="{}"),
        sa.Column("metadata_json", sa.JSON(), nullable=False, server_default="{}"),
    )

    op.create_index(
        "ix_routing_decisions_tenant_id",
        "cluster_routing_decisions",
        ["tenant_id"],
    )
    op.create_index(
        "ix_routing_decisions_tenant_ts",
        "cluster_routing_decisions",
        ["tenant_id", "decision_timestamp"],
    )
    op.create_index(
        "ix_routing_decisions_tenant_env_ts",
        "cluster_routing_decisions",
        ["tenant_id", "requested_environment", "decision_timestamp"],
    )


def downgrade() -> None:
    op.drop_table("cluster_routing_decisions")
    op.drop_table("cluster_health_snapshots")
