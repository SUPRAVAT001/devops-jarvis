"""create_host_inventory_persistence

M10.3 — Persistent, Tenant-Isolated Host Inventory

Revision ID: e1b2c3d4e5f6
Revises: c5d6e7f8a9b0
Create Date: 2026-10-23

Creates:
- hosts: Persistent tenant-isolated inventory records with composite PK (tenant_id, host_id),
  unique constraint on (tenant_id, hostname), platform, provenance, lifecycle, availability,
  capabilities, inventory_version for optimistic concurrency, and freshness timestamps.
- host_state_transitions: Audit log of lifecycle, availability, and administrative changes
  for traceability without losing history.

Indexes:
- ix_hosts_tenant_env on (tenant_id, environment)
- ix_hosts_tenant_enabled on (tenant_id, enabled)
- ix_hosts_tenant_hostname on (tenant_id, hostname)
- ix_host_state_transitions_tenant_host on (tenant_id, host_id)
"""

from alembic import op
import sqlalchemy as sa


revision = "e1b2c3d4e5f6"
down_revision = "c5d6e7f8a9b0"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "hosts",
        sa.Column("tenant_id", sa.String(length=64), nullable=False),
        sa.Column("host_id", sa.String(length=128), nullable=False),
        sa.Column("hostname", sa.String(length=255), nullable=False),
        sa.Column("fqdn", sa.String(length=255), nullable=True),
        sa.Column("ip_addresses", sa.JSON(), nullable=False),
        sa.Column("platform", sa.JSON(), nullable=False),
        sa.Column("environment", sa.String(length=64), nullable=False),
        sa.Column("environment_provenance", sa.JSON(), nullable=False),
        sa.Column("lifecycle_status", sa.String(length=32), nullable=False, server_default="ACTIVE"),
        sa.Column("availability_status", sa.String(length=32), nullable=False, server_default="ONLINE"),
        sa.Column("capabilities", sa.JSON(), nullable=False),
        sa.Column("enabled", sa.Boolean(), nullable=False, server_default="true"),
        sa.Column("inventory_version", sa.Integer(), nullable=False, server_default="1"),
        sa.Column("stale_threshold_seconds", sa.Integer(), nullable=False, server_default="86400"),
        sa.Column("registered_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("tenant_id", "host_id", name="pk_hosts"),
        sa.UniqueConstraint("tenant_id", "hostname", name="uq_hosts_tenant_hostname"),
    )
    op.create_index("ix_hosts_tenant_env", "hosts", ["tenant_id", "environment"], unique=False)
    op.create_index("ix_hosts_tenant_enabled", "hosts", ["tenant_id", "enabled"], unique=False)
    op.create_index("ix_hosts_tenant_hostname", "hosts", ["tenant_id", "hostname"], unique=False)

    op.create_table(
        "host_state_transitions",
        sa.Column("transition_id", sa.String(length=36), primary_key=True),
        sa.Column("tenant_id", sa.String(length=64), nullable=False),
        sa.Column("host_id", sa.String(length=128), nullable=False),
        sa.Column("transition_type", sa.String(length=50), nullable=False),
        sa.Column("from_state", sa.String(length=50), nullable=True),
        sa.Column("to_state", sa.String(length=50), nullable=True),
        sa.Column("actor_id", sa.String(length=64), nullable=True),
        sa.Column("details", sa.JSON(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index(
        "ix_host_state_transitions_tenant_host",
        "host_state_transitions",
        ["tenant_id", "host_id"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("ix_host_state_transitions_tenant_host", table_name="host_state_transitions")
    op.drop_table("host_state_transitions")
    op.drop_index("ix_hosts_tenant_hostname", table_name="hosts")
    op.drop_index("ix_hosts_tenant_enabled", table_name="hosts")
    op.drop_index("ix_hosts_tenant_env", table_name="hosts")
    op.drop_table("hosts")
