"""create operational events table for M2 observability ingress

Revision ID: d8e37a1f59c2
Revises: b7c91e4a2f6d
"""

from alembic import op
import sqlalchemy as sa


revision = "d8e37a1f59c2"
down_revision = "b7c91e4a2f6d"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "operational_events",
        sa.Column("event_id", sa.String(length=64), primary_key=True),
        sa.Column("tenant_id", sa.String(length=36), nullable=False),
        sa.Column("timestamp", sa.DateTime(timezone=True), nullable=False),
        sa.Column("source", sa.String(length=50), nullable=False),
        sa.Column("event_type", sa.String(length=30), nullable=False),
        sa.Column("severity", sa.String(length=20), nullable=False),
        sa.Column("environment", sa.String(length=50), nullable=False, server_default="production"),
        sa.Column("cluster_id", sa.String(length=50), nullable=False, server_default="minikube"),
        sa.Column("namespace", sa.String(length=100), nullable=True),
        sa.Column("workload", sa.String(length=100), nullable=True),
        sa.Column("service", sa.String(length=100), nullable=True),
        sa.Column("pod", sa.String(length=100), nullable=True),
        sa.Column("message", sa.Text(), nullable=False),
        sa.Column("labels", sa.JSON(), nullable=False, server_default="{}"),
        sa.Column("attributes", sa.JSON(), nullable=False, server_default="{}"),
        sa.Column("trace_id", sa.String(length=64), nullable=True),
        sa.Column("span_id", sa.String(length=32), nullable=True),
        sa.Column("correlation_id", sa.String(length=64), nullable=True),
        sa.Column("source_event_id", sa.String(length=255), nullable=True),
        sa.Column("fingerprint", sa.String(length=64), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("tenant_id", "fingerprint", name="uq_tenant_event_fingerprint"),
    )

    op.create_index("ix_operational_events_tenant_id", "operational_events", ["tenant_id"])
    op.create_index("ix_operational_events_timestamp", "operational_events", ["timestamp"])
    op.create_index("ix_operational_events_source", "operational_events", ["source"])
    op.create_index("ix_operational_events_event_type", "operational_events", ["event_type"])
    op.create_index("ix_operational_events_severity", "operational_events", ["severity"])
    op.create_index("ix_operational_events_namespace", "operational_events", ["namespace"])
    op.create_index("ix_operational_events_workload", "operational_events", ["workload"])
    op.create_index("ix_operational_events_service", "operational_events", ["service"])
    op.create_index("ix_operational_events_trace_id", "operational_events", ["trace_id"])
    op.create_index("ix_operational_events_correlation_id", "operational_events", ["correlation_id"])
    op.create_index("ix_operational_events_fingerprint", "operational_events", ["fingerprint"])
    op.create_index("ix_operational_events_tenant_time", "operational_events", ["tenant_id", "timestamp"])


def downgrade() -> None:
    op.drop_index("ix_operational_events_tenant_time", table_name="operational_events")
    op.drop_index("ix_operational_events_fingerprint", table_name="operational_events")
    op.drop_index("ix_operational_events_correlation_id", table_name="operational_events")
    op.drop_index("ix_operational_events_trace_id", table_name="operational_events")
    op.drop_index("ix_operational_events_service", table_name="operational_events")
    op.drop_index("ix_operational_events_workload", table_name="operational_events")
    op.drop_index("ix_operational_events_namespace", table_name="operational_events")
    op.drop_index("ix_operational_events_severity", table_name="operational_events")
    op.drop_index("ix_operational_events_event_type", table_name="operational_events")
    op.drop_index("ix_operational_events_source", table_name="operational_events")
    op.drop_index("ix_operational_events_timestamp", table_name="operational_events")
    op.drop_index("ix_operational_events_tenant_id", table_name="operational_events")
    op.drop_table("operational_events")
