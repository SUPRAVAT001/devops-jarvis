"""create_incident_lifecycle_coordinator_persistence

M10.8 — End-to-End Incident Lifecycle and Governed SRE Decisioning

Revision ID: i1b2c3d4e5f6
Revises: h1b2c3d4e5f6
Create Date: 2026-10-25

Creates:
- incident_lifecycle_records: Persistent records for incident lifecycle states, decisions,
  transition history, optimistic concurrency versioning, and closure criteria.

Indexes:
- ix_incident_lifecycles_tenant_state on incident_lifecycle_records (tenant_id, state)
- ix_incident_lifecycles_tenant_host on incident_lifecycle_records (tenant_id, host_id)
"""

from alembic import op
import sqlalchemy as sa


revision = "i1b2c3d4e5f6"
down_revision = "h1b2c3d4e5f6"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "incident_lifecycle_records",
        sa.Column("incident_id", sa.String(length=64), primary_key=True),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, index=True),
        sa.Column("host_id", sa.String(length=128), nullable=True, index=True),
        sa.Column("environment", sa.String(length=50), nullable=False, server_default="production"),
        sa.Column("state", sa.String(length=64), nullable=False, index=True),
        sa.Column("version", sa.Integer(), nullable=False, server_default="1"),
        sa.Column("analysis_id", sa.String(length=64), nullable=True),
        sa.Column("plan_id", sa.String(length=64), nullable=True),
        sa.Column("approval_id", sa.String(length=64), nullable=True),
        sa.Column("task_id", sa.String(length=64), nullable=True),
        sa.Column("latest_decision", sa.JSON(), nullable=True),
        sa.Column("transition_history", sa.JSON(), nullable=False),
        sa.Column("blocking_conditions", sa.JSON(), nullable=False),
        sa.Column("closure_summary", sa.JSON(), nullable=True),
        sa.Column("metadata_json", sa.JSON(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index(
        "ix_incident_lifecycles_tenant_state",
        "incident_lifecycle_records",
        ["tenant_id", "state"],
    )
    op.create_index(
        "ix_incident_lifecycles_tenant_host",
        "incident_lifecycle_records",
        ["tenant_id", "host_id"],
    )


def downgrade() -> None:
    op.drop_index("ix_incident_lifecycles_tenant_host", table_name="incident_lifecycle_records")
    op.drop_index("ix_incident_lifecycles_tenant_state", table_name="incident_lifecycle_records")
    op.drop_table("incident_lifecycle_records")
