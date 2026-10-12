"""create m7 progressive rollout tables

Revision ID: b4c5d6e7f8a9
Revises: f4a5b6c7d8e9
Create Date: 2026-10-10

M7 Phase 1: Governed Progressive Delivery & SRE Canary Mission Control
Creates canary_rollouts, canary_state_transitions, and canary_stage_evaluations tables with tenant-scoped indexes.
Reversible, non-destructive, zero credentials.
"""

from alembic import op
import sqlalchemy as sa


revision = "b4c5d6e7f8a9"
down_revision = "f4a5b6c7d8e9"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "canary_rollouts",
        sa.Column("rollout_id", sa.String(64), primary_key=True, nullable=False),
        sa.Column("tenant_id", sa.String(36), nullable=False, index=True),
        sa.Column("workload_name", sa.String(128), nullable=False, index=True),
        sa.Column("namespace", sa.String(64), nullable=False),
        sa.Column("cluster", sa.String(64), nullable=False, server_default="minikube"),
        sa.Column("environment", sa.String(64), nullable=False),
        sa.Column("current_stage", sa.String(32), nullable=False),
        sa.Column("current_state", sa.String(48), nullable=False, index=True),
        sa.Column("target_image", sa.String(256), nullable=False),
        sa.Column("stable_image", sa.String(256), nullable=True),
        sa.Column("target_digest", sa.String(128), nullable=True),
        sa.Column("stable_digest", sa.String(128), nullable=True),
        sa.Column("canary_workload_name", sa.String(128), nullable=False),
        sa.Column("routing_capability", sa.String(48), nullable=False),
        sa.Column("requested_weight", sa.Float(), nullable=False, server_default="10.0"),
        sa.Column("verified_weight", sa.Float(), nullable=True),
        sa.Column("routing_status", sa.String(32), nullable=False, server_default="unverified"),
        sa.Column("routing_provider", sa.String(64), nullable=False, server_default=""),
        sa.Column("is_approximation", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("task_id", sa.String(64), nullable=False, index=True),
        sa.Column("assessment_id", sa.String(64), nullable=True, index=True),
        sa.Column("dwell_seconds", sa.Integer(), nullable=False, server_default="180"),
        sa.Column("stage_started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("dwell_completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("latest_decision", sa.String(32), nullable=True),
        sa.Column("is_stale", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("is_unknown", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("recovery_status", sa.String(32), nullable=True),
        sa.Column("intervention_required", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("intervention_reason", sa.Text(), nullable=True),
        sa.Column("rollout_json", sa.JSON(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )
    op.create_index(
        "ix_canary_rollouts_tenant_workload",
        "canary_rollouts",
        ["tenant_id", "workload_name"],
    )
    op.create_index(
        "ix_canary_rollouts_tenant_state",
        "canary_rollouts",
        ["tenant_id", "current_state"],
    )
    op.create_index(
        "ix_canary_rollouts_tenant_created",
        "canary_rollouts",
        ["tenant_id", "created_at"],
    )

    op.create_table(
        "canary_state_transitions",
        sa.Column("transition_id", sa.String(64), primary_key=True, nullable=False),
        sa.Column(
            "rollout_id",
            sa.String(64),
            sa.ForeignKey("canary_rollouts.rollout_id", ondelete="CASCADE"),
            nullable=False,
            index=True,
        ),
        sa.Column("tenant_id", sa.String(36), nullable=False, index=True),
        sa.Column("from_state", sa.String(48), nullable=False),
        sa.Column("to_state", sa.String(48), nullable=False),
        sa.Column("idempotency_key", sa.String(128), nullable=True, index=True),
        sa.Column("reason", sa.Text(), nullable=True),
        sa.Column("evidence_json", sa.JSON(), nullable=True),
        sa.Column("operator_id", sa.String(64), nullable=True),
        sa.Column(
            "transitioned_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )
    op.create_index(
        "ix_canary_transitions_tenant_rollout",
        "canary_state_transitions",
        ["tenant_id", "rollout_id"],
    )
    op.create_index(
        "ix_canary_transitions_idempotency",
        "canary_state_transitions",
        ["tenant_id", "idempotency_key"],
    )
    op.create_index(
        "ix_canary_transitions_tenant_date",
        "canary_state_transitions",
        ["tenant_id", "transitioned_at"],
    )

    op.create_table(
        "canary_stage_evaluations",
        sa.Column("evaluation_id", sa.String(64), primary_key=True, nullable=False),
        sa.Column(
            "rollout_id",
            sa.String(64),
            sa.ForeignKey("canary_rollouts.rollout_id", ondelete="CASCADE"),
            nullable=False,
            index=True,
        ),
        sa.Column("tenant_id", sa.String(36), nullable=False, index=True),
        sa.Column("stage", sa.String(32), nullable=False),
        sa.Column("stage_number", sa.Integer(), nullable=False),
        sa.Column("decision", sa.String(32), nullable=False),
        sa.Column("error_rate_delta_pp", sa.Float(), nullable=True),
        sa.Column("latency_p95_relative_increase", sa.Float(), nullable=True),
        sa.Column("baseline_error_rate", sa.Float(), nullable=True),
        sa.Column("canary_error_rate", sa.Float(), nullable=True),
        sa.Column("baseline_p95_latency", sa.Float(), nullable=True),
        sa.Column("canary_p95_latency", sa.Float(), nullable=True),
        sa.Column("canary_crashloops", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("canary_restarts", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("sample_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("min_samples_required", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("is_fresh", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("is_comparable", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("is_sufficient", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("is_unknown", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("evaluation_json", sa.JSON(), nullable=False),
        sa.Column(
            "evaluated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )
    op.create_index(
        "ix_canary_evaluations_tenant_rollout",
        "canary_stage_evaluations",
        ["tenant_id", "rollout_id"],
    )
    op.create_index(
        "ix_canary_evaluations_stage",
        "canary_stage_evaluations",
        ["rollout_id", "stage_number"],
    )


def downgrade() -> None:
    op.drop_table("canary_stage_evaluations")
    op.drop_table("canary_state_transitions")
    op.drop_table("canary_rollouts")
