"""create_host_health_assessment_persistence

M10.5 — Host Health Intelligence and Dependency-Aware Assessment

Revision ID: g1b2c3d4e5f6
Revises: f1b2c3d4e5f6
Create Date: 2026-10-23

Creates:
- host_health_assessments: Persistent records of host health assessments, signals,
  observation freshness, dependency impact, historical incidents, and recommendations.

Indexes:
- ix_host_health_assessments_tenant_host_created on host_health_assessments (tenant_id, host_id, assessed_at)
- ix_host_health_assessments_tenant_created on host_health_assessments (tenant_id, assessed_at)
"""

from alembic import op
import sqlalchemy as sa


revision = "g1b2c3d4e5f6"
down_revision = "f1b2c3d4e5f6"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "host_health_assessments",
        sa.Column("assessment_id", sa.String(length=64), primary_key=True),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, index=True),
        sa.Column("host_id", sa.String(length=128), nullable=False, index=True),
        sa.Column("hostname", sa.String(length=255), nullable=False),
        sa.Column("environment", sa.String(length=50), nullable=False, server_default="PRODUCTION"),
        sa.Column("classification", sa.String(length=50), nullable=False, index=True),
        sa.Column("inventory_version", sa.Integer(), nullable=False, server_default="1"),
        sa.Column("is_simulated", sa.Boolean(), nullable=False, server_default="true"),
        sa.Column("freshness_status", sa.String(length=50), nullable=False, server_default="FRESH"),
        sa.Column("confidence", sa.Float(), nullable=False, server_default="1.0"),
        sa.Column("health_signals", sa.JSON(), nullable=False),
        sa.Column("evidence", sa.JSON(), nullable=False),
        sa.Column("limitations", sa.JSON(), nullable=False),
        sa.Column("observation_provenance", sa.JSON(), nullable=False),
        sa.Column("dependency_impact", sa.JSON(), nullable=True),
        sa.Column("historical_incidents", sa.JSON(), nullable=False),
        sa.Column("recommendations", sa.JSON(), nullable=False),
        sa.Column("raw_metrics", sa.JSON(), nullable=False),
        sa.Column("assessed_at", sa.DateTime(timezone=True), nullable=False, index=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index(
        "ix_host_health_assessments_tenant_host_created",
        "host_health_assessments",
        ["tenant_id", "host_id", "assessed_at"],
        unique=False,
    )
    op.create_index(
        "ix_host_health_assessments_tenant_created",
        "host_health_assessments",
        ["tenant_id", "assessed_at"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("ix_host_health_assessments_tenant_created", table_name="host_health_assessments")
    op.drop_index("ix_host_health_assessments_tenant_host_created", table_name="host_health_assessments")
    op.drop_table("host_health_assessments")
