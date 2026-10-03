"""create workload failover proposals table for M3 Phase 3B

Revision ID: d4e5f6a7b8c9
Revises: c3d4e5f6a7b8
Create Date: 2026-10-02 14:00:00.000000

"""

from alembic import op
import sqlalchemy as sa


revision = "d4e5f6a7b8c9"
down_revision = "c3d4e5f6a7b8"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "workload_failover_proposals",
        sa.Column("proposal_id", sa.String(length=36), primary_key=True),
        sa.Column("tenant_id", sa.String(length=36), nullable=False),
        sa.Column("source_cluster_id", sa.String(length=36), nullable=False),
        sa.Column("target_cluster_id", sa.String(length=36), nullable=False),
        sa.Column("source_environment", sa.String(length=32), nullable=False),
        sa.Column("target_environment", sa.String(length=32), nullable=False),
        sa.Column("target_provider", sa.String(length=32), nullable=False, server_default="minikube"),
        sa.Column("namespace", sa.String(length=64), nullable=False),
        sa.Column("workload_name", sa.String(length=64), nullable=False),
        sa.Column("workload_kind", sa.String(length=32), nullable=False, server_default="Deployment"),
        sa.Column("workload_identity", sa.JSON(), nullable=False),
        sa.Column("reason_codes", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("triggering_incident_id", sa.String(length=36), nullable=True),
        sa.Column("routing_decision_id", sa.String(length=36), nullable=False),
        sa.Column("source_health_snapshot", sa.JSON(), nullable=True),
        sa.Column("target_health_snapshot", sa.JSON(), nullable=True),
        sa.Column("reversibility", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("requires_approval", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("status", sa.String(length=32), nullable=False, server_default="PROPOSED"),
        sa.Column("task_id", sa.String(length=36), nullable=True),
        sa.Column("rejection_reason", sa.Text(), nullable=True),
        sa.Column("metadata_json", sa.JSON(), nullable=False, server_default="{}"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )

    op.create_index(
        "ix_failover_tenant_id",
        "workload_failover_proposals",
        ["tenant_id"],
    )
    op.create_index(
        "ix_failover_source_cluster_id",
        "workload_failover_proposals",
        ["source_cluster_id"],
    )
    op.create_index(
        "ix_failover_target_cluster_id",
        "workload_failover_proposals",
        ["target_cluster_id"],
    )
    op.create_index(
        "ix_failover_routing_decision_id",
        "workload_failover_proposals",
        ["routing_decision_id"],
    )
    op.create_index(
        "ix_failover_triggering_incident_id",
        "workload_failover_proposals",
        ["triggering_incident_id"],
    )
    op.create_index(
        "ix_failover_status",
        "workload_failover_proposals",
        ["status"],
    )
    op.create_index(
        "ix_failover_task_id",
        "workload_failover_proposals",
        ["task_id"],
    )
    op.create_index(
        "ix_failover_created_at",
        "workload_failover_proposals",
        ["created_at"],
    )
    op.create_index(
        "ix_failover_tenant_created",
        "workload_failover_proposals",
        ["tenant_id", "created_at"],
    )
    op.create_index(
        "ix_failover_tenant_workload",
        "workload_failover_proposals",
        ["tenant_id", "namespace", "workload_name"],
    )


def downgrade() -> None:
    op.drop_table("workload_failover_proposals")
