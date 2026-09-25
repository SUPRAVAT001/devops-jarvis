"""widen idempotency action id

Revision ID: 1eff4160b130
Revises: 335a8d172dfc
Create Date: 2026-09-25 12:47:04.569023

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '1eff4160b130'
down_revision: Union[str, Sequence[str], None] = '335a8d172dfc'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Widen persisted idempotency action IDs."""

    op.alter_column(
        "idempotency_records",
        "action_id",
        existing_type=sa.String(length=36),
        type_=sa.String(length=255),
        existing_nullable=False,
    )


def downgrade() -> None:
    """Restore the previous action ID width."""

    op.alter_column(
        "idempotency_records",
        "action_id",
        existing_type=sa.String(length=255),
        type_=sa.String(length=36),
        existing_nullable=False,
    )
