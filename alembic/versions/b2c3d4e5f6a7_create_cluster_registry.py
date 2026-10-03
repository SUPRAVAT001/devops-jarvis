"""create cluster registry table for M3 Phase 1 multi-cluster production hardening

Revision ID: b2c3d4e5f6a7
Revises: a1b2c3d4e5f6
Create Date: 2026-10-02 09:48:00.000000

"""

from alembic import op
import sqlalchemy as sa


revision = "b2c3d4e5f6a7"
down_revision = "a1b2c3d4e5f6"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "clusters",
        sa.Column("cluster_id", sa.String(length=36), primary_key=True),
        sa.Column("tenant_id", sa.String(length=36), nullable=False),
        sa.Column("name", sa.String(length=64), nullable=False),
        sa.Column("provider", sa.String(length=32), nullable=False, server_default="minikube"),
        sa.Column("environment", sa.String(length=32), nullable=False),
        sa.Column("region", sa.String(length=32), nullable=False, server_default="local"),
        sa.Column("endpoint_ref", sa.String(length=255), nullable=False),
        sa.Column("credential_ref", sa.String(length=255), nullable=False),
        sa.Column("namespace_policy", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("enabled", sa.Boolean(), nullable=False, server_default="true"),
        sa.Column("health_status", sa.String(length=32), nullable=False, server_default="HEALTHY"),
        sa.Column("is_default", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("tenant_id", "name", name="uq_clusters_tenant_name"),
    )

    op.create_index(
        "ix_clusters_tenant_id",
        "clusters",
        ["tenant_id"],
    )
    op.create_index(
        "ix_clusters_environment",
        "clusters",
        ["environment"],
    )
    op.create_index(
        "ix_clusters_enabled",
        "clusters",
        ["enabled"],
    )
    op.create_index(
        "ix_clusters_tenant_env",
        "clusters",
        ["tenant_id", "environment"],
    )
    op.create_index(
        "ix_clusters_tenant_enabled",
        "clusters",
        ["tenant_id", "enabled"],
    )


def downgrade() -> None:
    op.drop_index("ix_clusters_tenant_enabled", table_name="clusters")
    op.drop_index("ix_clusters_tenant_env", table_name="clusters")
    op.drop_index("ix_clusters_enabled", table_name="clusters")
    op.drop_index("ix_clusters_environment", table_name="clusters")
    op.drop_index("ix_clusters_tenant_id", table_name="clusters")
    op.drop_table("clusters")
