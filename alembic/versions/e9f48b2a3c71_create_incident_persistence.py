"""create incident persistence tables for M2 event correlation

Revision ID: e9f48b2a3c71
Revises: d8e37a1f59c2
"""

from alembic import op
import sqlalchemy as sa


revision = "e9f48b2a3c71"
down_revision = "d8e37a1f59c2"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # 1. Incidents table
    op.create_table(
        "incidents",
        sa.Column("incident_id", sa.String(length=64), primary_key=True),
        sa.Column("tenant_id", sa.String(length=36), nullable=False),
        sa.Column("status", sa.String(length=20), nullable=False),
        sa.Column("severity", sa.String(length=20), nullable=False),
        sa.Column("title", sa.String(length=255), nullable=False),
        sa.Column("summary", sa.Text(), nullable=False),
        sa.Column("environment", sa.String(length=50), nullable=False, server_default="production"),
        sa.Column("cluster_id", sa.String(length=50), nullable=False, server_default="minikube"),
        sa.Column("namespace", sa.String(length=100), nullable=True),
        sa.Column("service", sa.String(length=100), nullable=True),
        sa.Column("workload", sa.String(length=100), nullable=True),
        sa.Column("dedup_key", sa.String(length=64), nullable=False),
        sa.Column("root_cause_status", sa.String(length=50), nullable=False, server_default="pending"),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_observed_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("resolved_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("affected_resources", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("event_ids", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("correlation_ids", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("trace_ids", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("metadata_json", sa.JSON(), nullable=False, server_default="{}"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )

    op.create_index("ix_incidents_tenant_id", "incidents", ["tenant_id"])
    op.create_index("ix_incidents_status", "incidents", ["status"])
    op.create_index("ix_incidents_severity", "incidents", ["severity"])
    op.create_index("ix_incidents_started_at", "incidents", ["started_at"])
    op.create_index("ix_incidents_namespace", "incidents", ["namespace"])
    op.create_index("ix_incidents_service", "incidents", ["service"])
    op.create_index("ix_incidents_workload", "incidents", ["workload"])
    op.create_index("ix_incidents_dedup_key", "incidents", ["dedup_key"])
    op.create_index("ix_incidents_tenant_status", "incidents", ["tenant_id", "status"])
    op.create_index("ix_incidents_tenant_dedup", "incidents", ["tenant_id", "dedup_key"])

    # 2. Incident Evidence table
    op.create_table(
        "incident_evidence",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("incident_id", sa.String(length=64), sa.ForeignKey("incidents.incident_id"), nullable=False),
        sa.Column("tenant_id", sa.String(length=36), nullable=False),
        sa.Column("event_id", sa.String(length=64), nullable=False),
        sa.Column("role", sa.String(length=50), nullable=False, server_default="supporting"),
        sa.Column("evidence_data", sa.JSON(), nullable=False, server_default="{}"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )

    op.create_index("ix_incident_evidence_incident_id", "incident_evidence", ["incident_id"])
    op.create_index("ix_incident_evidence_tenant_id", "incident_evidence", ["tenant_id"])
    op.create_index("ix_incident_evidence_event_id", "incident_evidence", ["event_id"])

    # 3. Incident Relationships table
    op.create_table(
        "incident_relationships",
        sa.Column("relationship_id", sa.String(length=64), primary_key=True),
        sa.Column("incident_id", sa.String(length=64), sa.ForeignKey("incidents.incident_id"), nullable=False),
        sa.Column("tenant_id", sa.String(length=36), nullable=False),
        sa.Column("source_event_id", sa.String(length=64), nullable=False),
        sa.Column("target_event_id", sa.String(length=64), nullable=False),
        sa.Column("reasons", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("confidence_score", sa.Float(), nullable=False),
        sa.Column("details", sa.Text(), nullable=False, server_default=""),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )

    op.create_index("ix_incident_relationships_incident_id", "incident_relationships", ["incident_id"])
    op.create_index("ix_incident_relationships_tenant_id", "incident_relationships", ["tenant_id"])


def downgrade() -> None:
    op.drop_index("ix_incident_relationships_tenant_id", table_name="incident_relationships")
    op.drop_index("ix_incident_relationships_incident_id", table_name="incident_relationships")
    op.drop_table("incident_relationships")

    op.drop_index("ix_incident_evidence_event_id", table_name="incident_evidence")
    op.drop_index("ix_incident_evidence_tenant_id", table_name="incident_evidence")
    op.drop_index("ix_incident_evidence_incident_id", table_name="incident_evidence")
    op.drop_table("incident_evidence")

    op.drop_index("ix_incidents_tenant_dedup", table_name="incidents")
    op.drop_index("ix_incidents_tenant_status", table_name="incidents")
    op.drop_index("ix_incidents_dedup_key", table_name="incidents")
    op.drop_index("ix_incidents_workload", table_name="incidents")
    op.drop_index("ix_incidents_service", table_name="incidents")
    op.drop_index("ix_incidents_namespace", table_name="incidents")
    op.drop_index("ix_incidents_started_at", table_name="incidents")
    op.drop_index("ix_incidents_severity", table_name="incidents")
    op.drop_index("ix_incidents_status", table_name="incidents")
    op.drop_index("ix_incidents_tenant_id", table_name="incidents")
    op.drop_table("incidents")
