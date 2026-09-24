"""create idempotency persistence

Revision ID: 7c2f4e8a91b3
Revises: 1fa7cf07cc54
Create Date: 2026-09-24

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = "7c2f4e8a91b3"
down_revision: Union[str, Sequence[str], None] = "1fa7cf07cc54"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "idempotency_records",
        sa.Column(
            "idempotency_key",
            sa.String(length=255),
            nullable=False,
        ),
        sa.Column(
            "tenant_id",
            sa.String(length=36),
            nullable=False,
        ),
        sa.Column(
            "task_id",
            sa.String(length=36),
            nullable=False,
        ),
        sa.Column(
            "action_id",
            sa.String(length=36),
            nullable=False,
        ),
        sa.Column(
            "action_type",
            sa.String(length=100),
            nullable=False,
        ),
        sa.Column(
            "result",
            sa.JSON(),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("idempotency_key"),
    )

    op.create_index(
        op.f("ix_idempotency_records_tenant_id"),
        "idempotency_records",
        ["tenant_id"],
        unique=False,
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index(
        op.f("ix_idempotency_records_tenant_id"),
        table_name="idempotency_records",
    )
    op.drop_table("idempotency_records")