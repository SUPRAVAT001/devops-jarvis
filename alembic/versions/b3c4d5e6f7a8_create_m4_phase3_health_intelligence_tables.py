"""M4 Phase 3 — Health Intelligence Tables.

Revision ID: b3c4d5e6f7a8
Revises: a7b8c9d0e1f2
Create Date: 2026-10-03

Creates tables for:
  - health_scan_results        : Scan metadata header
  - workload_health_scores     : Per-workload composite health score
  - health_findings            : Anomaly/crash/resource-pressure findings
  - drift_findings             : Desired-vs-observed drift findings
  - resource_pressures         : Node/namespace resource saturation observations
  - capacity_headroom          : Cluster capacity margin snapshots

All tables enforce:
  - tenant_id column present (strict tenant isolation)
  - ON DELETE CASCADE where applicable
  - No raw credentials, kubeconfig, or secret fields
"""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

# revision identifiers
revision = "b3c4d5e6f7a8"
down_revision = "a7b8c9d0e1f2"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # ------------------------------------------------------------------
    # health_scan_results — one row per scan cycle
    # ------------------------------------------------------------------
    op.create_table(
        "health_scan_results",
        sa.Column("scan_id", sa.Text(), nullable=False, primary_key=True),
        sa.Column("tenant_id", sa.Text(), nullable=False, index=True),
        sa.Column("cluster_id", sa.Text(), nullable=False, index=True),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("scanned_at", sa.DateTime(timezone=True), nullable=False, index=True),
        sa.Column("duration_seconds", sa.Float(), nullable=False, server_default="0"),
        sa.Column("total_findings", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("critical_findings", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("metadata", JSONB(), nullable=False, server_default="{}"),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("NOW()"),
        ),
    )
    op.create_index(
        "ix_health_scan_results_tenant_cluster",
        "health_scan_results",
        ["tenant_id", "cluster_id"],
    )

    # ------------------------------------------------------------------
    # workload_health_scores — per-workload composite score snapshot
    # ------------------------------------------------------------------
    op.create_table(
        "workload_health_scores",
        sa.Column("score_id", sa.Text(), nullable=False, primary_key=True),
        sa.Column("scan_id", sa.Text(), nullable=False, index=True),
        sa.Column("tenant_id", sa.Text(), nullable=False, index=True),
        sa.Column("cluster_id", sa.Text(), nullable=False, index=True),
        sa.Column("namespace", sa.Text(), nullable=False),
        sa.Column("workload_name", sa.Text(), nullable=False),
        sa.Column("workload_kind", sa.Text(), nullable=False, server_default="Deployment"),
        sa.Column("score", sa.Float(), nullable=False),
        sa.Column("desired_replicas", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("ready_replicas", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("available_replicas", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("crash_loop_pods", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("oom_killed_pods", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("pending_pods", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("total_restarts", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("contributing_factors", JSONB(), nullable=False, server_default="[]"),
        sa.Column("observed_at", sa.DateTime(timezone=True), nullable=False, index=True),
        sa.Column("metadata", JSONB(), nullable=False, server_default="{}"),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("NOW()"),
        ),
    )
    op.create_index(
        "ix_workload_health_scores_tenant_ns_workload",
        "workload_health_scores",
        ["tenant_id", "namespace", "workload_name"],
    )

    # ------------------------------------------------------------------
    # health_findings — anomaly / crash / resource-pressure findings
    # ------------------------------------------------------------------
    op.create_table(
        "health_findings",
        sa.Column("finding_id", sa.Text(), nullable=False, primary_key=True),
        sa.Column("scan_id", sa.Text(), nullable=False, index=True),
        sa.Column("tenant_id", sa.Text(), nullable=False, index=True),
        sa.Column("cluster_id", sa.Text(), nullable=False, index=True),
        sa.Column("namespace", sa.Text(), nullable=True),
        sa.Column("workload_name", sa.Text(), nullable=True),
        sa.Column("workload_kind", sa.Text(), nullable=True),
        sa.Column("node_name", sa.Text(), nullable=True),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("severity", sa.Text(), nullable=False, index=True),
        sa.Column("title", sa.Text(), nullable=False),
        sa.Column("description", sa.Text(), nullable=False),
        sa.Column("observed_value", sa.Float(), nullable=True),
        sa.Column("threshold_value", sa.Float(), nullable=True),
        sa.Column("evidence", JSONB(), nullable=False, server_default="{}"),
        sa.Column("fingerprint", sa.Text(), nullable=False, index=True),
        sa.Column("promoted_to_incident_id", sa.Text(), nullable=True),
        sa.Column("observed_at", sa.DateTime(timezone=True), nullable=False, index=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("NOW()"),
        ),
    )
    op.create_index(
        "ix_health_findings_tenant_severity",
        "health_findings",
        ["tenant_id", "severity"],
    )

    # ------------------------------------------------------------------
    # drift_findings — desired-vs-observed state divergence findings
    # ------------------------------------------------------------------
    op.create_table(
        "drift_findings",
        sa.Column("drift_id", sa.Text(), nullable=False, primary_key=True),
        sa.Column("scan_id", sa.Text(), nullable=False, index=True),
        sa.Column("tenant_id", sa.Text(), nullable=False, index=True),
        sa.Column("cluster_id", sa.Text(), nullable=False, index=True),
        sa.Column("namespace", sa.Text(), nullable=False),
        sa.Column("workload_name", sa.Text(), nullable=False),
        sa.Column("workload_kind", sa.Text(), nullable=False, server_default="Deployment"),
        sa.Column("drift_kind", sa.Text(), nullable=False),
        sa.Column("severity", sa.Text(), nullable=False, index=True),
        sa.Column("field_path", sa.Text(), nullable=False),
        sa.Column("desired_value", sa.Text(), nullable=False),
        sa.Column("observed_value", sa.Text(), nullable=False),
        sa.Column("drift_magnitude", sa.Float(), nullable=True),
        sa.Column("explanation", sa.Text(), nullable=False, server_default=""),
        sa.Column("fingerprint", sa.Text(), nullable=False, index=True),
        sa.Column("promoted_to_incident_id", sa.Text(), nullable=True),
        sa.Column("detected_at", sa.DateTime(timezone=True), nullable=False, index=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("NOW()"),
        ),
    )
    op.create_index(
        "ix_drift_findings_tenant_severity",
        "drift_findings",
        ["tenant_id", "severity"],
    )
    op.create_index(
        "ix_drift_findings_tenant_workload",
        "drift_findings",
        ["tenant_id", "namespace", "workload_name"],
    )

    # ------------------------------------------------------------------
    # resource_pressures — node/namespace resource saturation
    # ------------------------------------------------------------------
    op.create_table(
        "resource_pressures",
        sa.Column("pressure_id", sa.Text(), nullable=False, primary_key=True),
        sa.Column("scan_id", sa.Text(), nullable=False, index=True),
        sa.Column("tenant_id", sa.Text(), nullable=False, index=True),
        sa.Column("cluster_id", sa.Text(), nullable=False, index=True),
        sa.Column("scope", sa.Text(), nullable=False),           # 'node' | 'namespace'
        sa.Column("scope_name", sa.Text(), nullable=False),
        sa.Column("cpu_utilisation_pct", sa.Float(), nullable=True),
        sa.Column("memory_utilisation_pct", sa.Float(), nullable=True),
        sa.Column("disk_utilisation_pct", sa.Float(), nullable=True),
        sa.Column("pressure_threshold_pct", sa.Float(), nullable=False, server_default="80"),
        sa.Column("is_under_pressure", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("node_conditions", JSONB(), nullable=False, server_default="[]"),
        sa.Column("observed_at", sa.DateTime(timezone=True), nullable=False, index=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("NOW()"),
        ),
    )

    # ------------------------------------------------------------------
    # capacity_headroom — cluster/namespace capacity margin snapshots
    # ------------------------------------------------------------------
    op.create_table(
        "capacity_headroom",
        sa.Column("headroom_id", sa.Text(), nullable=False, primary_key=True),
        sa.Column("scan_id", sa.Text(), nullable=False, index=True),
        sa.Column("tenant_id", sa.Text(), nullable=False, index=True),
        sa.Column("cluster_id", sa.Text(), nullable=False, index=True),
        sa.Column("namespace", sa.Text(), nullable=True),
        sa.Column("schedulable_cpu_cores", sa.Float(), nullable=True),
        sa.Column("schedulable_memory_bytes", sa.BigInteger(), nullable=True),
        sa.Column("total_cpu_cores", sa.Float(), nullable=True),
        sa.Column("total_memory_bytes", sa.BigInteger(), nullable=True),
        sa.Column("cpu_headroom_pct", sa.Float(), nullable=True),
        sa.Column("memory_headroom_pct", sa.Float(), nullable=True),
        sa.Column("ready_node_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("total_node_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("is_low_headroom", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("low_headroom_threshold_pct", sa.Float(), nullable=False, server_default="20"),
        sa.Column("observed_at", sa.DateTime(timezone=True), nullable=False, index=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("NOW()"),
        ),
    )


def downgrade() -> None:
    op.drop_table("capacity_headroom")
    op.drop_table("resource_pressures")
    op.drop_table("drift_findings")
    op.drop_table("health_findings")
    op.drop_table("workload_health_scores")
    op.drop_table("health_scan_results")
