"""create recovery observation persistence for M2 Phase 5 closed-loop self-healing

Revision ID: a1b2c3d4e5f6
Revises: f3a8b1c4e920
Create Date: 2026-10-02 05:55:00.000000

"""

from alembic import op
import sqlalchemy as sa


revision = "a1b2c3d4e5f6"
down_revision = "f3a8b1c4e920"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "recovery_observations",
        sa.Column("observation_id", sa.String(length=64), primary_key=True),
        sa.Column(
            "incident_id",
            sa.String(length=64),
            sa.ForeignKey("incidents.incident_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("tenant_id", sa.String(length=36), nullable=False),
        sa.Column("proposal_id", sa.String(length=64), nullable=False),
        sa.Column("task_id", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("attempt_number", sa.Integer(), nullable=False, server_default="1"),
        sa.Column("max_attempts", sa.Integer(), nullable=False, server_default="3"),
        sa.Column("observation_window_seconds", sa.Integer(), nullable=False, server_default="300"),
        sa.Column("cooldown_seconds", sa.Integer(), nullable=False, server_default="60"),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("deadline", sa.DateTime(timezone=True), nullable=False),
        sa.Column("cooldown_deadline", sa.DateTime(timezone=True), nullable=True),
        sa.Column("recurrence_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("expected_recovery_signals", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("baseline_evidence", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("post_remediation_evidence", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("last_evaluated_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("evaluation_summary", sa.Text(), nullable=True),
        sa.Column("escalation_reason", sa.Text(), nullable=True),
        sa.Column("metadata", sa.JSON(), nullable=False, server_default="{}"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )

    op.create_index(
        "ix_recovery_obs_incident_id",
        "recovery_observations",
        ["incident_id"],
    )
    op.create_index(
        "ix_recovery_obs_tenant_id",
        "recovery_observations",
        ["tenant_id"],
    )
    op.create_index(
        "ix_recovery_obs_status",
        "recovery_observations",
        ["status"],
    )
    op.create_index(
        "ix_recovery_obs_recurrence_fingerprint",
        "recovery_observations",
        ["recurrence_fingerprint"],
    )
    op.create_index(
        "ix_recovery_obs_tenant_incident",
        "recovery_observations",
        ["tenant_id", "incident_id"],
    )
    op.create_index(
        "ix_recovery_obs_tenant_fingerprint",
        "recovery_observations",
        ["tenant_id", "recurrence_fingerprint"],
    )


def downgrade() -> None:
    op.drop_table("recovery_observations")
