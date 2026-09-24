"""scope idempotency records by tenant

Revision ID: 335a8d172dfc
Revises: 7c2f4e8a91b3
Create Date: 2026-09-24 14:12:35.982937

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '335a8d172dfc'
down_revision: Union[str, Sequence[str], None] = '7c2f4e8a91b3'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Scope idempotency records by tenant."""

    op.drop_constraint(
        "idempotency_records_pkey",
        "idempotency_records",
        type_="primary",
    )

    op.create_primary_key(
        "idempotency_records_pkey",
        "idempotency_records",
        ["tenant_id", "idempotency_key"],
    )


def downgrade() -> None:
    """Restore the original idempotency key primary key."""

    op.drop_constraint(
        "idempotency_records_pkey",
        "idempotency_records",
        type_="primary",
    )

    op.create_primary_key(
        "idempotency_records_pkey",
        "idempotency_records",
        ["idempotency_key"],
    )
