"""add_m4_lease_heartbeat_slo_fields_to_control_loop_events

M4 Phase 1 — Control Plane Reliability

Revision ID: f2a3b4c5d6e7
Revises: e1f2a3b4c5d6
Create Date: 2026-10-03

Adds durable work lease, heartbeat, priority, SLO tracking, and dead-letter
hardening columns to control_loop_events.

New columns:
- lease_expires_at   TIMESTAMPTZ  — hard expiry for work ownership
- heartbeat_at       TIMESTAMPTZ  — last heartbeat from claiming worker
- processing_attempt INTEGER      — monotonic attempt counter per lease epoch
- priority           INTEGER      — scheduling priority (0=CRITICAL,1=HIGH,2=MEDIUM,3=LOW)
- dead_lettered_at   TIMESTAMPTZ  — when event was dead-lettered
- completed_at       TIMESTAMPTZ  — when event was successfully completed
- slo_breach_at      TIMESTAMPTZ  — when processing exceeded SLO threshold
- enqueued_at        TIMESTAMPTZ  — immutable ingestion timestamp for queue-wait SLO
"""

from alembic import op
import sqlalchemy as sa

revision = "f2a3b4c5d6e7"
down_revision = "e1f2a3b4c5d6"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Durable lease fields
    op.add_column("control_loop_events",
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column("control_loop_events",
        sa.Column("heartbeat_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column("control_loop_events",
        sa.Column("processing_attempt", sa.Integer, nullable=False, server_default="0"))

    # Scheduling priority
    op.add_column("control_loop_events",
        sa.Column("priority", sa.Integer, nullable=False, server_default="2"))

    # Dead-letter & completion timestamps
    op.add_column("control_loop_events",
        sa.Column("dead_lettered_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column("control_loop_events",
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True))

    # SLO tracking
    op.add_column("control_loop_events",
        sa.Column("slo_breach_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column("control_loop_events",
        sa.Column("enqueued_at", sa.DateTime(timezone=True), nullable=True))

    # Indexes for M4 queries
    op.create_index("ix_cl_events_lease_expires",
                    "control_loop_events", ["status", "lease_expires_at"])
    op.create_index("ix_cl_events_priority_created",
                    "control_loop_events", ["priority", "created_at"])
    op.create_index("ix_cl_events_dead_lettered_at",
                    "control_loop_events", ["tenant_id", "dead_lettered_at"])
    op.create_index("ix_cl_events_enqueued_at",
                    "control_loop_events", ["enqueued_at"])


def downgrade() -> None:
    op.drop_index("ix_cl_events_enqueued_at", table_name="control_loop_events")
    op.drop_index("ix_cl_events_dead_lettered_at", table_name="control_loop_events")
    op.drop_index("ix_cl_events_priority_created", table_name="control_loop_events")
    op.drop_index("ix_cl_events_lease_expires", table_name="control_loop_events")

    op.drop_column("control_loop_events", "enqueued_at")
    op.drop_column("control_loop_events", "slo_breach_at")
    op.drop_column("control_loop_events", "completed_at")
    op.drop_column("control_loop_events", "dead_lettered_at")
    op.drop_column("control_loop_events", "priority")
    op.drop_column("control_loop_events", "processing_attempt")
    op.drop_column("control_loop_events", "heartbeat_at")
    op.drop_column("control_loop_events", "lease_expires_at")
