"""create rollback state persistence

Revision ID: 1fa7cf07cc54
Revises: c48f40857445
Create Date: 2026-09-24 07:30:48.044090

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '1fa7cf07cc54'
down_revision: Union[str, Sequence[str], None] = 'c48f40857445'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "rollback_states",
        sa.Column("state_ref", sa.String(length=255), nullable=False),
        sa.Column("tenant_id", sa.String(length=36), nullable=False),
        sa.Column("workload_existed", sa.Boolean(), nullable=False),
        sa.Column("deployment", sa.JSON(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("state_ref"),
    )
    op.create_index(
        op.f("ix_rollback_states_tenant_id"),
        "rollback_states",
        ["tenant_id"],
        unique=False,
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index(
        op.f("ix_rollback_states_tenant_id"),
        table_name="rollback_states",
    )
    op.drop_table("rollback_states")
