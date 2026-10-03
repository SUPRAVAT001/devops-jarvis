"""create rca persistence tables for M2 AI root-cause analysis

Revision ID: f3a8b1c4e920
Revises: e9f48b2a3c71
Create Date: 2026-10-01 14:18:00.000000

"""

from alembic import op
import sqlalchemy as sa


revision = "f3a8b1c4e920"
down_revision = "e9f48b2a3c71"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "rca_analyses",
        sa.Column("analysis_id", sa.String(length=64), primary_key=True),
        sa.Column(
            "incident_id",
            sa.String(length=64),
            sa.ForeignKey("incidents.incident_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("tenant_id", sa.String(length=36), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False, server_default="1"),
        sa.Column("status", sa.String(length=50), nullable=False),
        sa.Column("primary_category", sa.String(length=50), nullable=False),
        sa.Column("confidence", sa.Float(), nullable=False),
        sa.Column("summary", sa.Text(), nullable=False),
        sa.Column("hypotheses_json", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("root_cause_proposal_json", sa.JSON(), nullable=True),
        sa.Column("remediation_proposal_json", sa.JSON(), nullable=True),
        sa.Column("deterministic_signals", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("evidence_snapshot", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("provider_metadata", sa.JSON(), nullable=False, server_default="{}"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )

    op.create_index(
        "ix_rca_analyses_incident_id",
        "rca_analyses",
        ["incident_id"],
    )
    op.create_index(
        "ix_rca_analyses_tenant_id",
        "rca_analyses",
        ["tenant_id"],
    )
    op.create_index(
        "ix_rca_analyses_tenant_incident",
        "rca_analyses",
        ["tenant_id", "incident_id"],
    )
    op.create_index(
        "ix_rca_analyses_incident_version",
        "rca_analyses",
        ["incident_id", "version"],
    )


def downgrade() -> None:
    op.drop_index("ix_rca_analyses_incident_version", table_name="rca_analyses")
    op.drop_index("ix_rca_analyses_tenant_incident", table_name="rca_analyses")
    op.drop_index("ix_rca_analyses_tenant_id", table_name="rca_analyses")
    op.drop_index("ix_rca_analyses_incident_id", table_name="rca_analyses")
    op.drop_table("rca_analyses")
