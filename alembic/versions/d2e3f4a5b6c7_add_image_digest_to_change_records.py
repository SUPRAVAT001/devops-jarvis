"""add image_digest to change_records

Revision ID: d2e3f4a5b6c7
Revises: c1d2e3f4a5b6
Create Date: 2026-10-07

M5.4 Hardening: GAP-4 Image Digest Provenance
Adds nullable image_digest column and tenant-scoped index to change_records.
Preserves backward compatibility for existing records (image_digest=None).
Reversible, non-destructive, zero credentials.
"""

from alembic import op
import sqlalchemy as sa


revision = "d2e3f4a5b6c7"
down_revision = "c1d2e3f4a5b6"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "change_records",
        sa.Column(
            "image_digest",
            sa.String(128),
            nullable=True,
        ),
    )
    op.create_index(
        "ix_change_rec_tenant_digest",
        "change_records",
        ["tenant_id", "image_digest"],
    )


def downgrade() -> None:
    op.drop_index("ix_change_rec_tenant_digest", table_name="change_records")
    op.drop_column("change_records", "image_digest")
