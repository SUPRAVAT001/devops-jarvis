"""create_m4_incident_memory_and_timeline_tables

M4 Phase 2 — Production Incident Management & Post-Incident Learning / Memory

Revision ID: a7b8c9d0e1f2
Revises: f2a3b4c5d6e7
Create Date: 2026-10-03

Creates:
- incident_timeline_events
- remediation_outcomes
- post_incident_learning_records
- incident_operator_feedback
- incident_evidence_snapshots
Widens:
- incidents.status from String(20) to String(50)
"""

from alembic import op
import sqlalchemy as sa

revision = "a7b8c9d0e1f2"
down_revision = "f2a3b4c5d6e7"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # 1. Widen incidents.status column to accommodate extended lifecycle states
    op.alter_column(
        "incidents",
        "status",
        existing_type=sa.String(20),
        type_=sa.String(50),
        existing_nullable=False,
    )

    # 2. incident_timeline_events
    op.create_table(
        "incident_timeline_events",
        sa.Column("timeline_id", sa.String(64), primary_key=True),
        sa.Column("incident_id", sa.String(64), sa.ForeignKey("incidents.incident_id", ondelete="CASCADE"), nullable=False),
        sa.Column("tenant_id", sa.String(36), nullable=False),
        sa.Column("event_type", sa.String(64), nullable=False),
        sa.Column("source", sa.String(64), nullable=False, server_default="control_plane"),
        sa.Column("timestamp", sa.DateTime(timezone=True), nullable=False),
        sa.Column("correlation_id", sa.String(64), nullable=True),
        sa.Column("causation_id", sa.String(64), nullable=True),
        sa.Column("task_id", sa.String(64), nullable=True),
        sa.Column("proposal_id", sa.String(64), nullable=True),
        sa.Column("rca_analysis_id", sa.String(64), nullable=True),
        sa.Column("payload", sa.JSON(), nullable=False, server_default="{}"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index(
        "ix_timeline_tenant_incident_ts",
        "incident_timeline_events",
        ["tenant_id", "incident_id", "timestamp"],
    )
    op.create_index(
        "ix_timeline_tenant_event_type",
        "incident_timeline_events",
        ["tenant_id", "event_type"],
    )

    # 3. remediation_outcomes
    op.create_table(
        "remediation_outcomes",
        sa.Column("outcome_id", sa.String(64), primary_key=True),
        sa.Column("tenant_id", sa.String(36), nullable=False),
        sa.Column("incident_id", sa.String(64), sa.ForeignKey("incidents.incident_id", ondelete="CASCADE"), nullable=False),
        sa.Column("proposal_id", sa.String(64), nullable=False),
        sa.Column("rca_analysis_id", sa.String(64), nullable=True),
        sa.Column("action_type", sa.String(50), nullable=False),
        sa.Column("target_service", sa.String(100), nullable=False),
        sa.Column("target_workload", sa.String(100), nullable=True),
        sa.Column("target_environment", sa.String(50), nullable=False, server_default="production"),
        sa.Column("target_namespace", sa.String(100), nullable=True),
        sa.Column("target_cluster_id", sa.String(50), nullable=True),
        sa.Column("proposed_intent", sa.JSON(), nullable=True),
        sa.Column("risk_level", sa.String(50), nullable=True),
        sa.Column("risk_assessment", sa.JSON(), nullable=True),
        sa.Column("policy_status", sa.String(50), nullable=True),
        sa.Column("policy_evaluation", sa.JSON(), nullable=True),
        sa.Column("requires_approval", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("approval_status", sa.String(50), nullable=True),
        sa.Column("simulation_passed", sa.Boolean(), nullable=True),
        sa.Column("simulation_result", sa.JSON(), nullable=True),
        sa.Column("task_id", sa.String(64), nullable=True),
        sa.Column("execution_status", sa.String(50), nullable=True),
        sa.Column("execution_result", sa.JSON(), nullable=True),
        sa.Column("verification_status", sa.String(50), nullable=True),
        sa.Column("verification_result", sa.JSON(), nullable=True),
        sa.Column("rollback_occurred", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("rollback_result", sa.JSON(), nullable=True),
        sa.Column("final_outcome", sa.String(50), nullable=False, server_default="PROPOSED"),
        sa.Column("recovery_duration_seconds", sa.Float(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index(
        "ix_rem_outcomes_tenant_incident",
        "remediation_outcomes",
        ["tenant_id", "incident_id"],
    )
    op.create_index(
        "ix_rem_outcomes_tenant_proposal",
        "remediation_outcomes",
        ["tenant_id", "proposal_id"],
    )
    op.create_index(
        "ix_rem_outcomes_tenant_outcome",
        "remediation_outcomes",
        ["tenant_id", "final_outcome"],
    )

    # 4. post_incident_learning_records
    op.create_table(
        "post_incident_learning_records",
        sa.Column("learning_id", sa.String(64), primary_key=True),
        sa.Column("tenant_id", sa.String(36), nullable=False),
        sa.Column("incident_id", sa.String(64), sa.ForeignKey("incidents.incident_id", ondelete="CASCADE"), nullable=False, unique=True),
        sa.Column("incident_signature", sa.String(64), nullable=False),
        sa.Column("signature_summary", sa.String(255), nullable=False),
        sa.Column("environment", sa.String(50), nullable=False, server_default="production"),
        sa.Column("cluster_id", sa.String(50), nullable=False, server_default="minikube"),
        sa.Column("namespace", sa.String(100), nullable=True),
        sa.Column("service", sa.String(100), nullable=True),
        sa.Column("workload", sa.String(100), nullable=True),
        sa.Column("fault_category", sa.String(50), nullable=True),
        sa.Column("symptoms", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("evidence_summary", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("root_cause_summary", sa.Text(), nullable=True),
        sa.Column("contributing_factors", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("successful_remediations", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("unsuccessful_remediations", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("final_remediation_outcome", sa.String(30), nullable=True),
        sa.Column("verification_result", sa.String(50), nullable=True),
        sa.Column("rollback_required", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("recovery_duration_seconds", sa.Float(), nullable=True),
        sa.Column("operator_interventions", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("lessons_learned", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("prevention_recommendations", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("is_recurrence", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("recurrence_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index(
        "ix_pil_tenant_sig",
        "post_incident_learning_records",
        ["tenant_id", "incident_signature"],
    )
    op.create_index(
        "ix_pil_tenant_svc_fault",
        "post_incident_learning_records",
        ["tenant_id", "service", "fault_category"],
    )
    op.create_index(
        "ix_pil_tenant_workload",
        "post_incident_learning_records",
        ["tenant_id", "workload"],
    )

    # 5. incident_operator_feedback
    op.create_table(
        "incident_operator_feedback",
        sa.Column("feedback_id", sa.String(64), primary_key=True),
        sa.Column("tenant_id", sa.String(36), nullable=False),
        sa.Column("incident_id", sa.String(64), sa.ForeignKey("incidents.incident_id", ondelete="CASCADE"), nullable=False),
        sa.Column("user_id", sa.String(64), nullable=False),
        sa.Column("feedback_type", sa.String(50), nullable=False),
        sa.Column("root_cause_accurate", sa.Boolean(), nullable=True),
        sa.Column("remediation_effective", sa.Boolean(), nullable=True),
        sa.Column("corrected_root_cause", sa.String(255), nullable=True),
        sa.Column("corrected_fault_category", sa.String(50), nullable=True),
        sa.Column("lesson", sa.Text(), nullable=True),
        sa.Column("comments", sa.Text(), nullable=True),
        sa.Column("metadata_json", sa.JSON(), nullable=False, server_default="{}"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index(
        "ix_op_fb_tenant_incident",
        "incident_operator_feedback",
        ["tenant_id", "incident_id"],
    )
    op.create_index(
        "ix_op_fb_tenant_type",
        "incident_operator_feedback",
        ["tenant_id", "feedback_type"],
    )

    # 6. incident_evidence_snapshots
    op.create_table(
        "incident_evidence_snapshots",
        sa.Column("snapshot_id", sa.String(64), primary_key=True),
        sa.Column("tenant_id", sa.String(36), nullable=False),
        sa.Column("incident_id", sa.String(64), sa.ForeignKey("incidents.incident_id", ondelete="CASCADE"), nullable=False),
        sa.Column("fingerprint", sa.String(64), nullable=False),
        sa.Column("item_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("evidence_items", sa.JSON(), nullable=False, server_default="[]"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index(
        "ix_ev_snap_tenant_incident",
        "incident_evidence_snapshots",
        ["tenant_id", "incident_id"],
    )


def downgrade() -> None:
    op.drop_table("incident_evidence_snapshots")
    op.drop_table("incident_operator_feedback")
    op.drop_table("post_incident_learning_records")
    op.drop_table("remediation_outcomes")
    op.drop_table("incident_timeline_events")
    op.alter_column(
        "incidents",
        "status",
        existing_type=sa.String(50),
        type_=sa.String(20),
        existing_nullable=False,
    )
