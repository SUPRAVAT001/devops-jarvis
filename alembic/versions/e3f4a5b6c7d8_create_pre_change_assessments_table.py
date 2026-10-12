"""create pre_change_assessments table

Revision ID: e3f4a5b6c7d8
Revises: d2e3f4a5b6c7
Create Date: 2026-10-07

M5 Phase 5: Predictive Change Risk & Pre-Change Engineering Intelligence
Creates pre_change_assessments table with tenant-scoped indexes.
Reversible, non-destructive, zero credentials.
"""

from alembic import op
import sqlalchemy as sa


revision = "e3f4a5b6c7d8"
down_revision = "d2e3f4a5b6c7"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "pre_change_assessments",
        sa.Column("assessment_id", sa.String(64), primary_key=True, nullable=False),
        sa.Column("tenant_id", sa.String(36), nullable=False, index=True),
        sa.Column("task_id", sa.String(64), nullable=True),
        sa.Column("action_id", sa.String(64), nullable=True),
        sa.Column("workload_name", sa.String(128), nullable=False, index=True),
        sa.Column("target_environment", sa.String(64), nullable=False),
        sa.Column("status", sa.String(32), nullable=False, server_default="COMPLETED"),
        sa.Column("overall_concern", sa.String(32), nullable=True),
        sa.Column("provenance_tier", sa.String(64), nullable=True),
        sa.Column("blast_radius", sa.String(32), nullable=True),
        sa.Column("confidence", sa.Float(), nullable=True),
        sa.Column("payload", sa.JSON(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now(), index=True),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index(
        "ix_pca_tenant_workload",
        "pre_change_assessments",
        ["tenant_id", "workload_name"],
    )
    op.create_index(
        "ix_pca_tenant_created_at",
        "pre_change_assessments",
        ["tenant_id", "created_at"],
    )
    op.create_index(
        "ix_pca_tenant_task",
        "pre_change_assessments",
        ["tenant_id", "task_id"],
    )
    op.create_index(
        "ix_pca_tenant_action",
        "pre_change_assessments",
        ["tenant_id", "action_id"],
    )


def downgrade() -> None:
    op.drop_index("ix_pca_tenant_action", table_name="pre_change_assessments")
    op.drop_index("ix_pca_tenant_task", table_name="pre_change_assessments")
    op.drop_index("ix_pca_tenant_created_at", table_name="pre_change_assessments")
    op.drop_index("ix_pca_tenant_workload", table_name="pre_change_assessments")
    op.drop_table("pre_change_assessments")
