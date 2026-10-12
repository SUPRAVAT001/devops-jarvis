"""M5 Phase 1 — Engineering Context Graph Tables.

Revision ID: c1d2e3f4a5b6
Revises: b3c4d5e6f7a8
Create Date: 2026-10-04

Creates tables for:
  - context_nodes   : Structured infrastructure resource nodes
  - context_edges   : Directed relationships between context nodes
  - change_records  : Deterministic change records and observations

All tables enforce:
  - tenant_id column present (strict tenant isolation)
  - ON DELETE CASCADE for relationships
  - No raw credentials, kubeconfig, or secret fields
"""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

# revision identifiers
revision = "c1d2e3f4a5b6"
down_revision = "b3c4d5e6f7a8"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # ------------------------------------------------------------------
    # context_nodes
    # ------------------------------------------------------------------
    op.create_table(
        "context_nodes",
        sa.Column("node_id", sa.String(64), nullable=False, primary_key=True),
        sa.Column("tenant_id", sa.String(36), nullable=False, index=True),
        sa.Column("node_type", sa.String(64), nullable=False, index=True),
        sa.Column("external_id", sa.String(256), nullable=False, index=True),
        sa.Column("name", sa.String(256), nullable=False),
        sa.Column("namespace", sa.String(128), nullable=True, index=True),
        sa.Column("cluster_id", sa.String(64), nullable=True, index=True),
        sa.Column("environment", sa.String(64), nullable=True),
        sa.Column("labels", sa.JSON(), nullable=False, server_default="{}"),
        sa.Column("properties", sa.JSON(), nullable=False, server_default="{}"),
        sa.Column("observed_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default="true"),
    )
    op.create_index(
        "ix_ctx_node_tenant_type_ext",
        "context_nodes",
        ["tenant_id", "node_type", "external_id"],
        unique=True,
    )
    op.create_index(
        "ix_ctx_node_tenant_namespace",
        "context_nodes",
        ["tenant_id", "namespace"],
    )
    op.create_index(
        "ix_ctx_node_tenant_cluster",
        "context_nodes",
        ["tenant_id", "cluster_id"],
    )

    # ------------------------------------------------------------------
    # context_edges
    # ------------------------------------------------------------------
    op.create_table(
        "context_edges",
        sa.Column("edge_id", sa.String(64), nullable=False, primary_key=True),
        sa.Column("tenant_id", sa.String(36), nullable=False, index=True),
        sa.Column(
            "source_node_id",
            sa.String(64),
            sa.ForeignKey("context_nodes.node_id", ondelete="CASCADE"),
            nullable=False,
            index=True,
        ),
        sa.Column(
            "target_node_id",
            sa.String(64),
            sa.ForeignKey("context_nodes.node_id", ondelete="CASCADE"),
            nullable=False,
            index=True,
        ),
        sa.Column("edge_type", sa.String(64), nullable=False, index=True),
        sa.Column("confidence", sa.String(32), nullable=False, server_default="FACT"),
        sa.Column("rationale", sa.Text(), nullable=False, server_default=""),
        sa.Column("temporal_offset_seconds", sa.Float(), nullable=True),
        sa.Column("properties", sa.JSON(), nullable=False, server_default="{}"),
        sa.Column("observed_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
    )
    op.create_index(
        "ix_ctx_edge_tenant_source",
        "context_edges",
        ["tenant_id", "source_node_id"],
    )
    op.create_index(
        "ix_ctx_edge_tenant_target",
        "context_edges",
        ["tenant_id", "target_node_id"],
    )
    op.create_index(
        "ix_ctx_edge_tenant_type",
        "context_edges",
        ["tenant_id", "edge_type"],
    )
    op.create_index(
        "ix_ctx_edge_unique_rel",
        "context_edges",
        ["tenant_id", "source_node_id", "target_node_id", "edge_type"],
        unique=True,
    )

    # ------------------------------------------------------------------
    # change_records
    # ------------------------------------------------------------------
    op.create_table(
        "change_records",
        sa.Column("change_id", sa.String(64), nullable=False, primary_key=True),
        sa.Column("tenant_id", sa.String(36), nullable=False, index=True),
        sa.Column("change_kind", sa.String(64), nullable=False, index=True),
        sa.Column("source_type", sa.String(64), nullable=False),
        sa.Column("source_id", sa.String(256), nullable=False, index=True),
        sa.Column("target_resource_id", sa.String(64), nullable=True, index=True),
        sa.Column("cluster_id", sa.String(64), nullable=True),
        sa.Column("namespace", sa.String(128), nullable=True),
        sa.Column("workload_name", sa.String(128), nullable=True, index=True),
        sa.Column("environment", sa.String(64), nullable=True),
        sa.Column("description", sa.Text(), nullable=False),
        sa.Column("previous_value", sa.Text(), nullable=True),
        sa.Column("new_value", sa.Text(), nullable=True),
        sa.Column("changed_at", sa.DateTime(timezone=True), nullable=False, index=True),
        sa.Column("correlation_id", sa.String(64), nullable=True, index=True),
        sa.Column("causation_id", sa.String(64), nullable=True),
        sa.Column("metadata_json", sa.JSON(), nullable=False, server_default="{}"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
    )
    op.create_index(
        "ix_change_rec_tenant_workload",
        "change_records",
        ["tenant_id", "workload_name"],
    )
    op.create_index(
        "ix_change_rec_tenant_changed_at",
        "change_records",
        ["tenant_id", "changed_at"],
    )
    op.create_index(
        "ix_change_rec_tenant_kind",
        "change_records",
        ["tenant_id", "change_kind"],
    )


def downgrade() -> None:
    op.drop_table("change_records")
    op.drop_table("context_edges")
    op.drop_table("context_nodes")
