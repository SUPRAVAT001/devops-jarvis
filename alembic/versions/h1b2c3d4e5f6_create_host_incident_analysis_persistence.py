"""create_host_incident_analysis_persistence

M10.6 — Host Incident Correlation and Root-Cause Intelligence

Revision ID: h1b2c3d4e5f6
Revises: g1b2c3d4e5f6
Create Date: 2026-10-24

Creates:
- host_incident_analyses: Persistent records of host incident correlation, root-cause
  hypotheses, evidence references, timelines, dependency paths, and governed recommendations.

Indexes:
- ix_host_incident_analyses_tenant_host on host_incident_analyses (tenant_id, host_id, analyzed_at)
- ix_host_incident_analyses_tenant_incident on host_incident_analyses (tenant_id, incident_id)
- ix_host_incident_analyses_tenant_created on host_incident_analyses (tenant_id, analyzed_at)
"""

from alembic import op
import sqlalchemy as sa


revision = "h1b2c3d4e5f6"
down_revision = "g1b2c3d4e5f6"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "host_incident_analyses",
        sa.Column("analysis_id", sa.String(length=64), primary_key=True),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, index=True),
        sa.Column("host_id", sa.String(length=128), nullable=False, index=True),
        sa.Column("incident_id", sa.String(length=64), nullable=True, index=True),
        sa.Column("hostname", sa.String(length=255), nullable=False),
        sa.Column("environment", sa.String(length=50), nullable=False, server_default="PRODUCTION"),
        sa.Column("status", sa.String(length=50), nullable=False, index=True),
        sa.Column("primary_category", sa.String(length=50), nullable=False, index=True),
        sa.Column("confidence", sa.Float(), nullable=False, server_default="0.0"),
        sa.Column("severity", sa.String(length=20), nullable=False, server_default="medium"),
        sa.Column("summary", sa.Text(), nullable=False),
        sa.Column("confidence_rationale", sa.Text(), nullable=False, server_default=""),
        sa.Column("timeline", sa.JSON(), nullable=False),
        sa.Column("hypotheses", sa.JSON(), nullable=False),
        sa.Column("selected_hypothesis", sa.JSON(), nullable=True),
        sa.Column("affected_resources", sa.JSON(), nullable=False),
        sa.Column("dependency_paths", sa.JSON(), nullable=False),
        sa.Column("dependency_impact", sa.JSON(), nullable=True),
        sa.Column("observation_refs", sa.JSON(), nullable=False),
        sa.Column("health_assessment_ids", sa.JSON(), nullable=False),
        sa.Column("historical_incidents", sa.JSON(), nullable=False),
        sa.Column("recommended_actions", sa.JSON(), nullable=False),
        sa.Column("is_simulated", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("analyzed_at", sa.DateTime(timezone=True), nullable=False, index=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index(
        "ix_host_incident_analyses_tenant_host",
        "host_incident_analyses",
        ["tenant_id", "host_id", "analyzed_at"],
        unique=False,
    )
    op.create_index(
        "ix_host_incident_analyses_tenant_incident",
        "host_incident_analyses",
        ["tenant_id", "incident_id"],
        unique=False,
    )
    op.create_index(
        "ix_host_incident_analyses_tenant_created",
        "host_incident_analyses",
        ["tenant_id", "analyzed_at"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("ix_host_incident_analyses_tenant_created", table_name="host_incident_analyses")
    op.drop_index("ix_host_incident_analyses_tenant_incident", table_name="host_incident_analyses")
    op.drop_index("ix_host_incident_analyses_tenant_host", table_name="host_incident_analyses")
    op.drop_table("host_incident_analyses")
