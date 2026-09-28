"""add task execution context

Revision ID: b7c91e4a2f6d
Revises: c4f3369cfd64
"""

from alembic import op
import sqlalchemy as sa


revision = "b7c91e4a2f6d"
down_revision = "c4f3369cfd64"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "tasks",
        sa.Column(
            "execution_context",
            sa.JSON(),
            nullable=True,
        ),
    )


def downgrade() -> None:
    op.drop_column("tasks", "execution_context")