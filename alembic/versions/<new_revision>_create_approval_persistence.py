"""create approval persistence

Revision ID: <new_revision>
Revises: 1eff4160b130
"""

from alembic import op
import sqlalchemy as sa


revision = "<new_revision>"
down_revision = "1eff4160b130"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "approvals",
        sa.Column("approval_id", sa.String(length=255), nullable=False),
        sa.Column("task_id", sa.String(length=36), nullable=False),
        sa.Column("action_id", sa.String(length=255), nullable=False),
        sa.Column("tenant_id", sa.String(length=36), nullable=False),
        sa.Column("requester_id", sa.String(length=255), nullable=False),
        sa.Column("reason", sa.Text(), nullable=False),
        sa.Column("status", sa.String(length=20), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("decided_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("approver_id", sa.String(length=255), nullable=True),
        sa.Column("decision_comment", sa.Text(), nullable=True),
        sa.PrimaryKeyConstraint("approval_id"),
    )

    op.create_index(
        "ix_approvals_task_id",
        "approvals",
        ["task_id"],
    )

    op.create_index(
        "ix_approvals_tenant_id",
        "approvals",
        ["tenant_id"],
    )


def downgrade() -> None:
    op.drop_index("ix_approvals_tenant_id", table_name="approvals")
    op.drop_index("ix_approvals_task_id", table_name="approvals")
    op.drop_table("approvals")