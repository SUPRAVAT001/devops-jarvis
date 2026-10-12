"""create m6 post change learning tables

Revision ID: f4a5b6c7d8e9
Revises: e3f4a5b6c7d8
Create Date: 2026-10-08

M6 Phase 1: Continuous Learning, Post-Change Telemetry Verification & Prediction Accuracy
Creates post_change_verifications and prediction_accuracy_records tables with tenant-scoped indexes.
Reversible, non-destructive, zero credentials.
"""

from alembic import op
import sqlalchemy as sa


revision = "f4a5b6c7d8e9"
down_revision = "e3f4a5b6c7d8"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "post_change_verifications",
        sa.Column("verification_id", sa.String(64), primary_key=True, nullable=False),
        sa.Column("tenant_id", sa.String(36), nullable=False, index=True),
        sa.Column(
            "assessment_id",
            sa.String(64),
            sa.ForeignKey("pre_change_assessments.assessment_id", ondelete="CASCADE"),
            nullable=False,
            index=True,
        ),
        sa.Column("action_id", sa.String(64), nullable=False),
        sa.Column("task_id", sa.String(64), nullable=False),
        sa.Column("workload_name", sa.String(128), nullable=False, index=True),
        sa.Column("target_environment", sa.String(64), nullable=False),
        sa.Column("horizon", sa.String(16), nullable=False),
        sa.Column("deployment_succeeded", sa.Boolean(), nullable=False),
        sa.Column("rollback_occurred", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("observed_blast_radius", sa.String(32), nullable=False),
        sa.Column("is_telemetry_complete", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("verification_json", sa.JSON(), nullable=False),
        sa.Column(
            "evaluated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )
    op.create_index(
        "ix_pcv_tenant_workload",
        "post_change_verifications",
        ["tenant_id", "workload_name"],
    )
    op.create_index(
        "ix_pcv_assessment_horizon",
        "post_change_verifications",
        ["assessment_id", "horizon"],
    )
    op.create_index(
        "ix_pcv_tenant_evaluated_at",
        "post_change_verifications",
        ["tenant_id", "evaluated_at"],
    )

    op.create_table(
        "prediction_accuracy_records",
        sa.Column("calibration_id", sa.String(64), primary_key=True, nullable=False),
        sa.Column("tenant_id", sa.String(36), nullable=False, index=True),
        sa.Column(
            "assessment_id",
            sa.String(64),
            sa.ForeignKey("pre_change_assessments.assessment_id", ondelete="CASCADE"),
            nullable=False,
            unique=True,
            index=True,
        ),
        sa.Column("workload_name", sa.String(128), nullable=False, index=True),
        sa.Column("environment", sa.String(64), nullable=False),
        sa.Column("overall_accuracy", sa.Float(), nullable=False),
        sa.Column("calibration_drift", sa.Float(), nullable=False),
        sa.Column("accuracy_tier", sa.String(32), nullable=False),
        sa.Column("accuracy_json", sa.JSON(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )
    op.create_index(
        "ix_par_tenant_workload",
        "prediction_accuracy_records",
        ["tenant_id", "workload_name"],
    )
    op.create_index(
        "ix_par_accuracy_tier",
        "prediction_accuracy_records",
        ["tenant_id", "accuracy_tier"],
    )


def downgrade() -> None:
    op.drop_index("ix_par_accuracy_tier", table_name="prediction_accuracy_records")
    op.drop_index("ix_par_tenant_workload", table_name="prediction_accuracy_records")
    op.drop_table("prediction_accuracy_records")

    op.drop_index("ix_pcv_tenant_evaluated_at", table_name="post_change_verifications")
    op.drop_index("ix_pcv_assessment_horizon", table_name="post_change_verifications")
    op.drop_index("ix_pcv_tenant_workload", table_name="post_change_verifications")
    op.drop_table("post_change_verifications")
