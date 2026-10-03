"""create_control_loop_events_table

M3 Phase 4 — Continuous Autonomous SRE Control Loop

Revision ID: e1f2a3b4c5d6
Revises: d4e5f6a7b8c9
Create Date: 2026-10-03

Creates the control_loop_events table which backs the PostgreSQL-based
OperationalWorkQueue.  This table is the primary durability mechanism for
the continuous SRE control loop — events are written here before processing
begins, and workers use SELECT FOR UPDATE SKIP LOCKED to claim them.
"""

from alembic import op
import sqlalchemy as sa

# revision identifiers, used by Alembic.
revision = "e1f2a3b4c5d6"
down_revision = "d4e5f6a7b8c9"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "control_loop_events",
        sa.Column("event_id", sa.String(36), primary_key=True, nullable=False),
        sa.Column("tenant_id", sa.String(36), nullable=False),
        sa.Column("event_type", sa.String(64), nullable=False),
        sa.Column("aggregate_id", sa.String(255), nullable=False),
        sa.Column("correlation_id", sa.String(36), nullable=False),
        sa.Column("causation_id", sa.String(36), nullable=True),
        sa.Column("timestamp", sa.DateTime(timezone=True), nullable=False),
        sa.Column("schema_version", sa.Integer, nullable=False, server_default="1"),
        sa.Column("payload", sa.JSON, nullable=False, server_default="{}"),
        sa.Column("status", sa.String(20), nullable=False, server_default="PENDING"),
        sa.Column("retry_count", sa.Integer, nullable=False, server_default="0"),
        sa.Column("worker_id", sa.String(255), nullable=True),
        sa.Column("claimed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("next_retry_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error", sa.Text, nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("tenant_id", "event_id", name="uq_control_loop_tenant_event"),
    )

    # Indexes for efficient worker polling and admin queries
    op.create_index("ix_cl_events_tenant_id", "control_loop_events", ["tenant_id"])
    op.create_index("ix_cl_events_event_type", "control_loop_events", ["event_type"])
    op.create_index("ix_cl_events_aggregate_id", "control_loop_events", ["aggregate_id"])
    op.create_index("ix_cl_events_correlation_id", "control_loop_events", ["correlation_id"])
    op.create_index("ix_cl_events_status_created", "control_loop_events", ["status", "created_at"])
    op.create_index("ix_cl_events_tenant_status", "control_loop_events", ["tenant_id", "status"])
    op.create_index("ix_cl_events_next_retry_at", "control_loop_events", ["next_retry_at"])
    op.create_index("ix_cl_events_timestamp", "control_loop_events", ["timestamp"])
    op.create_index("ix_cl_events_tenant_aggregate", "control_loop_events", ["tenant_id", "aggregate_id"])
    op.create_index("ix_cl_events_tenant_correlation", "control_loop_events", ["tenant_id", "correlation_id"])


def downgrade() -> None:
    op.drop_index("ix_cl_events_tenant_correlation", table_name="control_loop_events")
    op.drop_index("ix_cl_events_tenant_aggregate", table_name="control_loop_events")
    op.drop_index("ix_cl_events_timestamp", table_name="control_loop_events")
    op.drop_index("ix_cl_events_next_retry_at", table_name="control_loop_events")
    op.drop_index("ix_cl_events_tenant_status", table_name="control_loop_events")
    op.drop_index("ix_cl_events_status_created", table_name="control_loop_events")
    op.drop_index("ix_cl_events_correlation_id", table_name="control_loop_events")
    op.drop_index("ix_cl_events_aggregate_id", table_name="control_loop_events")
    op.drop_index("ix_cl_events_event_type", table_name="control_loop_events")
    op.drop_index("ix_cl_events_tenant_id", table_name="control_loop_events")
    op.drop_table("control_loop_events")
