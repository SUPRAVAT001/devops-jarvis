"""
M4 Phase 3 — Health Intelligence Repository.

PostgreSQL persistence for:
- WorkloadHealthScore
- HealthFinding
- DriftFinding
- ResourcePressure
- CapacityHeadroom
- HealthScanResult (scan metadata header)

All queries are strictly tenant-scoped (tenant_id predicate on every query).
No raw credentials, no kubeconfig, no dynamic SQL construction.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import text

from jarvis.db.session import get_session
from jarvis.domain.health import (
    CapacityHeadroom,
    DriftFinding,
    DriftSeverity,
    HealthFinding,
    HealthFindingKind,
    HealthScanResult,
    HealthScanStatus,
    ResourcePressure,
    WorkloadHealthScore,
)

logger = logging.getLogger("jarvis.health.repository")


def _utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


class HealthIntelligenceRepository:
    """
    PostgreSQL persistence for all M4 Phase 3 health intelligence entities.

    Security invariants:
    - Every query includes tenant_id predicate
    - No dynamic table/column name construction
    - No raw credentials stored or returned
    """

    # ------------------------------------------------------------------
    # HealthScan metadata
    # ------------------------------------------------------------------

    def save_scan_result(self, result: HealthScanResult) -> HealthScanResult:
        """Persist a health scan header record (not the individual findings — call save_* separately)."""
        with get_session() as session:
            session.execute(
                text(
                    """
                    INSERT INTO health_scan_results
                        (scan_id, tenant_id, cluster_id, status, scanned_at,
                         duration_seconds, total_findings, critical_findings,
                         error_message, metadata)
                    VALUES
                        (:scan_id, :tenant_id, :cluster_id, :status, :scanned_at,
                         :duration_seconds, :total_findings, :critical_findings,
                         :error_message, CAST(:metadata AS JSONB))
                    ON CONFLICT (scan_id) DO UPDATE SET
                        status = EXCLUDED.status,
                        duration_seconds = EXCLUDED.duration_seconds,
                        total_findings = EXCLUDED.total_findings,
                        critical_findings = EXCLUDED.critical_findings,
                        error_message = EXCLUDED.error_message,
                        metadata = EXCLUDED.metadata
                    """
                ),
                {
                    "scan_id": result.scan_id,
                    "tenant_id": result.tenant_id,
                    "cluster_id": result.cluster_id,
                    "status": result.status.value if hasattr(result.status, "value") else str(result.status),
                    "scanned_at": result.scanned_at,
                    "duration_seconds": result.duration_seconds,
                    "total_findings": result.total_findings,
                    "critical_findings": result.critical_finding_count,
                    "error_message": result.error_message,
                    "metadata": json.dumps(result.metadata),
                },
            )
            session.commit()
        return result

    def get_recent_scans(
        self,
        tenant_id: str,
        cluster_id: str | None = None,
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        """Return recent scan metadata rows for a tenant."""
        with get_session() as session:
            params: dict[str, Any] = {"tenant_id": tenant_id, "limit": limit}
            cluster_filter = ""
            if cluster_id:
                cluster_filter = "AND cluster_id = :cluster_id"
                params["cluster_id"] = cluster_id
            rows = session.execute(
                text(
                    f"""
                    SELECT scan_id, tenant_id, cluster_id, status, scanned_at,
                           duration_seconds, total_findings, critical_findings,
                           error_message
                    FROM health_scan_results
                    WHERE tenant_id = :tenant_id {cluster_filter}
                    ORDER BY scanned_at DESC
                    LIMIT :limit
                    """
                ),
                params,
            ).fetchall()
        return [dict(r._mapping) for r in rows]

    # ------------------------------------------------------------------
    # WorkloadHealthScore
    # ------------------------------------------------------------------

    def save_workload_score(self, score: WorkloadHealthScore) -> WorkloadHealthScore:
        """Persist a workload health score snapshot."""
        with get_session() as session:
            session.execute(
                text(
                    """
                    INSERT INTO workload_health_scores
                        (score_id, scan_id, tenant_id, cluster_id, namespace,
                         workload_name, workload_kind, score, desired_replicas,
                         ready_replicas, available_replicas, crash_loop_pods,
                         oom_killed_pods, pending_pods, total_restarts,
                         contributing_factors, observed_at, metadata)
                    VALUES
                        (:score_id, :scan_id, :tenant_id, :cluster_id, :namespace,
                         :workload_name, :workload_kind, :score, :desired_replicas,
                         :ready_replicas, :available_replicas, :crash_loop_pods,
                         :oom_killed_pods, :pending_pods, :total_restarts,
                         CAST(:contributing_factors AS JSONB), :observed_at, CAST(:metadata AS JSONB))
                    ON CONFLICT (score_id) DO NOTHING
                    """
                ),
                {
                    "score_id": score.score_id,
                    "scan_id": score.scan_id or score.score_id,
                    "tenant_id": score.tenant_id,
                    "cluster_id": score.cluster_id,
                    "namespace": score.namespace,
                    "workload_name": score.workload_name,
                    "workload_kind": score.workload_kind,
                    "score": score.score,
                    "desired_replicas": score.desired_replicas,
                    "ready_replicas": score.ready_replicas,
                    "available_replicas": score.available_replicas,
                    "crash_loop_pods": score.crash_loop_pods,
                    "oom_killed_pods": score.oom_killed_pods,
                    "pending_pods": score.pending_pods,
                    "total_restarts": score.total_restarts,
                    "contributing_factors": json.dumps(score.contributing_factors),
                    "observed_at": score.observed_at,
                    "metadata": json.dumps(score.metadata),
                },
            )
            session.commit()
        return score

    def get_workload_scores(
        self,
        tenant_id: str,
        *,
        cluster_id: str | None = None,
        namespace: str | None = None,
        workload_name: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        """Query workload health scores for a tenant with optional filters."""
        with get_session() as session:
            params: dict[str, Any] = {"tenant_id": tenant_id, "limit": limit}
            filters = ["tenant_id = :tenant_id"]
            if cluster_id:
                filters.append("cluster_id = :cluster_id")
                params["cluster_id"] = cluster_id
            if namespace:
                filters.append("namespace = :namespace")
                params["namespace"] = namespace
            if workload_name:
                filters.append("workload_name = :workload_name")
                params["workload_name"] = workload_name
            where = " AND ".join(filters)
            rows = session.execute(
                text(
                    f"""
                    SELECT score_id, scan_id, tenant_id, cluster_id, namespace, workload_name,
                           workload_kind, score, desired_replicas, ready_replicas,
                           available_replicas, crash_loop_pods, oom_killed_pods,
                           pending_pods, total_restarts, contributing_factors, observed_at
                    FROM workload_health_scores
                    WHERE {where}
                    ORDER BY observed_at DESC
                    LIMIT :limit
                    """
                ),
                params,
            ).fetchall()
        return [dict(r._mapping) for r in rows]

    # ------------------------------------------------------------------
    # HealthFinding
    # ------------------------------------------------------------------

    def save_health_finding(self, finding: HealthFinding) -> HealthFinding:
        """Persist a health finding."""
        with get_session() as session:
            session.execute(
                text(
                    """
                    INSERT INTO health_findings
                        (finding_id, scan_id, tenant_id, cluster_id, namespace,
                         workload_name, workload_kind, node_name, kind, severity,
                         title, description, observed_value, threshold_value,
                         evidence, fingerprint, promoted_to_incident_id,
                         observed_at, created_at)
                    VALUES
                        (:finding_id, :scan_id, :tenant_id, :cluster_id, :namespace,
                         :workload_name, :workload_kind, :node_name, :kind, :severity,
                         :title, :description, :observed_value, :threshold_value,
                         CAST(:evidence AS JSONB), :fingerprint, :promoted_to_incident_id,
                         :observed_at, :created_at)
                    ON CONFLICT (finding_id) DO UPDATE SET
                        promoted_to_incident_id = EXCLUDED.promoted_to_incident_id
                    """
                ),
                {
                    "finding_id": finding.finding_id,
                    "scan_id": finding.scan_id,
                    "tenant_id": finding.tenant_id,
                    "cluster_id": finding.cluster_id,
                    "namespace": finding.namespace,
                    "workload_name": finding.workload_name,
                    "workload_kind": finding.workload_kind,
                    "node_name": finding.node_name,
                    "kind": str(finding.kind),
                    "severity": finding.severity,
                    "title": finding.title,
                    "description": finding.description,
                    "observed_value": finding.observed_value,
                    "threshold_value": finding.threshold_value,
                    "evidence": json.dumps(finding.evidence),
                    "fingerprint": finding.fingerprint,
                    "promoted_to_incident_id": finding.promoted_to_incident_id,
                    "observed_at": finding.observed_at,
                    "created_at": finding.created_at,
                },
            )
            session.commit()
        return finding

    def get_health_findings(
        self,
        tenant_id: str,
        *,
        cluster_id: str | None = None,
        namespace: str | None = None,
        severity: str | None = None,
        kind: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Query health findings for a tenant."""
        with get_session() as session:
            params: dict[str, Any] = {"tenant_id": tenant_id, "limit": limit}
            filters = ["tenant_id = :tenant_id"]
            if cluster_id:
                filters.append("cluster_id = :cluster_id")
                params["cluster_id"] = cluster_id
            if namespace:
                filters.append("namespace = :namespace")
                params["namespace"] = namespace
            if severity:
                filters.append("severity = :severity")
                params["severity"] = severity
            if kind:
                filters.append("kind = :kind")
                params["kind"] = kind
            where = " AND ".join(filters)
            rows = session.execute(
                text(
                    f"""
                    SELECT finding_id, scan_id, tenant_id, cluster_id, namespace, workload_name,
                           workload_kind, node_name, kind, severity, title, description,
                           observed_value, threshold_value, evidence, fingerprint,
                           promoted_to_incident_id, observed_at, created_at
                    FROM health_findings
                    WHERE {where}
                    ORDER BY observed_at DESC
                    LIMIT :limit
                    """
                ),
                params,
            ).fetchall()
        return [dict(r._mapping) for r in rows]

    # ------------------------------------------------------------------
    # DriftFinding
    # ------------------------------------------------------------------

    def save_drift_finding(self, finding: DriftFinding) -> DriftFinding:
        """Persist a drift finding."""
        severity_val = finding.severity.value if hasattr(finding.severity, "value") else str(finding.severity)
        drift_kind_val = str(finding.drift_kind)
        with get_session() as session:
            session.execute(
                text(
                    """
                    INSERT INTO drift_findings
                        (drift_id, scan_id, tenant_id, cluster_id, namespace,
                         workload_name, workload_kind, drift_kind, severity,
                         field_path, desired_value, observed_value, drift_magnitude,
                         explanation, fingerprint, promoted_to_incident_id,
                         detected_at, created_at)
                    VALUES
                        (:drift_id, :scan_id, :tenant_id, :cluster_id, :namespace,
                         :workload_name, :workload_kind, :drift_kind, :severity,
                         :field_path, :desired_value, :observed_value, :drift_magnitude,
                         :explanation, :fingerprint, :promoted_to_incident_id,
                         :detected_at, :created_at)
                    ON CONFLICT (drift_id) DO UPDATE SET
                        promoted_to_incident_id = EXCLUDED.promoted_to_incident_id
                    """
                ),
                {
                    "drift_id": finding.drift_id,
                    "scan_id": finding.scan_id,
                    "tenant_id": finding.tenant_id,
                    "cluster_id": finding.cluster_id,
                    "namespace": finding.namespace,
                    "workload_name": finding.workload_name,
                    "workload_kind": finding.workload_kind,
                    "drift_kind": drift_kind_val,
                    "severity": severity_val,
                    "field_path": finding.field_path,
                    "desired_value": finding.desired_value,
                    "observed_value": finding.observed_value,
                    "drift_magnitude": finding.drift_magnitude,
                    "explanation": finding.explanation,
                    "fingerprint": finding.fingerprint,
                    "promoted_to_incident_id": finding.promoted_to_incident_id,
                    "detected_at": finding.detected_at,
                    "created_at": finding.created_at,
                },
            )
            session.commit()
        return finding

    def get_drift_findings(
        self,
        tenant_id: str,
        *,
        cluster_id: str | None = None,
        namespace: str | None = None,
        severity: str | None = None,
        drift_kind: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Query drift findings for a tenant."""
        with get_session() as session:
            params: dict[str, Any] = {"tenant_id": tenant_id, "limit": limit}
            filters = ["tenant_id = :tenant_id"]
            if cluster_id:
                filters.append("cluster_id = :cluster_id")
                params["cluster_id"] = cluster_id
            if namespace:
                filters.append("namespace = :namespace")
                params["namespace"] = namespace
            if severity:
                filters.append("severity = :severity")
                params["severity"] = severity
            if drift_kind:
                filters.append("drift_kind = :drift_kind")
                params["drift_kind"] = drift_kind
            where = " AND ".join(filters)
            rows = session.execute(
                text(
                    f"""
                    SELECT drift_id, scan_id, tenant_id, cluster_id, namespace, workload_name,
                           workload_kind, drift_kind, severity, field_path,
                           desired_value, observed_value, drift_magnitude, explanation,
                           fingerprint, promoted_to_incident_id, detected_at, created_at
                    FROM drift_findings
                    WHERE {where}
                    ORDER BY detected_at DESC
                    LIMIT :limit
                    """
                ),
                params,
            ).fetchall()
        return [dict(r._mapping) for r in rows]

    # ------------------------------------------------------------------
    # ResourcePressure
    # ------------------------------------------------------------------

    def save_resource_pressure(self, pressure: ResourcePressure) -> ResourcePressure:
        """Persist a resource pressure observation."""
        with get_session() as session:
            session.execute(
                text(
                    """
                    INSERT INTO resource_pressures
                        (pressure_id, scan_id, tenant_id, cluster_id, scope,
                         scope_name, cpu_utilisation_pct, memory_utilisation_pct,
                         disk_utilisation_pct, pressure_threshold_pct,
                         is_under_pressure, node_conditions, observed_at)
                    VALUES
                        (:pressure_id, :scan_id, :tenant_id, :cluster_id, :scope,
                         :scope_name, :cpu_utilisation_pct, :memory_utilisation_pct,
                         :disk_utilisation_pct, :pressure_threshold_pct,
                         :is_under_pressure, CAST(:node_conditions AS JSONB), :observed_at)
                    ON CONFLICT (pressure_id) DO NOTHING
                    """
                ),
                {
                    "pressure_id": pressure.pressure_id,
                    "scan_id": pressure.scan_id,
                    "tenant_id": pressure.tenant_id,
                    "cluster_id": pressure.cluster_id,
                    "scope": pressure.scope,
                    "scope_name": pressure.scope_name,
                    "cpu_utilisation_pct": pressure.cpu_utilisation_pct,
                    "memory_utilisation_pct": pressure.memory_utilisation_pct,
                    "disk_utilisation_pct": pressure.disk_utilisation_pct,
                    "pressure_threshold_pct": pressure.pressure_threshold_pct,
                    "is_under_pressure": pressure.is_under_pressure,
                    "node_conditions": json.dumps(pressure.node_conditions),
                    "observed_at": pressure.observed_at,
                },
            )
            session.commit()
        return pressure

    # ------------------------------------------------------------------
    # CapacityHeadroom
    # ------------------------------------------------------------------

    def save_capacity_headroom(self, headroom: CapacityHeadroom) -> CapacityHeadroom:
        """Persist a capacity headroom snapshot."""
        with get_session() as session:
            session.execute(
                text(
                    """
                    INSERT INTO capacity_headroom
                        (headroom_id, scan_id, tenant_id, cluster_id, namespace,
                         schedulable_cpu_cores, schedulable_memory_bytes,
                         total_cpu_cores, total_memory_bytes,
                         cpu_headroom_pct, memory_headroom_pct,
                         ready_node_count, total_node_count,
                         is_low_headroom, low_headroom_threshold_pct, observed_at)
                    VALUES
                        (:headroom_id, :scan_id, :tenant_id, :cluster_id, :namespace,
                         :schedulable_cpu_cores, :schedulable_memory_bytes,
                         :total_cpu_cores, :total_memory_bytes,
                         :cpu_headroom_pct, :memory_headroom_pct,
                         :ready_node_count, :total_node_count,
                         :is_low_headroom, :low_headroom_threshold_pct, :observed_at)
                    ON CONFLICT (headroom_id) DO NOTHING
                    """
                ),
                {
                    "headroom_id": headroom.headroom_id,
                    "scan_id": headroom.scan_id,
                    "tenant_id": headroom.tenant_id,
                    "cluster_id": headroom.cluster_id,
                    "namespace": headroom.namespace,
                    "schedulable_cpu_cores": headroom.schedulable_cpu_cores,
                    "schedulable_memory_bytes": headroom.schedulable_memory_bytes,
                    "total_cpu_cores": headroom.total_cpu_cores,
                    "total_memory_bytes": headroom.total_memory_bytes,
                    "cpu_headroom_pct": headroom.cpu_headroom_pct,
                    "memory_headroom_pct": headroom.memory_headroom_pct,
                    "ready_node_count": headroom.ready_node_count,
                    "total_node_count": headroom.total_node_count,
                    "is_low_headroom": headroom.is_low_headroom,
                    "low_headroom_threshold_pct": headroom.low_headroom_threshold_pct,
                    "observed_at": headroom.observed_at,
                },
            )
            session.commit()
        return headroom

    def get_capacity_headroom(
        self,
        tenant_id: str,
        *,
        cluster_id: str | None = None,
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        """Query capacity headroom snapshots for a tenant."""
        with get_session() as session:
            params: dict[str, Any] = {"tenant_id": tenant_id, "limit": limit}
            filters = ["tenant_id = :tenant_id"]
            if cluster_id:
                filters.append("cluster_id = :cluster_id")
                params["cluster_id"] = cluster_id
            where = " AND ".join(filters)
            rows = session.execute(
                text(
                    f"""
                    SELECT headroom_id, scan_id, tenant_id, cluster_id, namespace,
                           schedulable_cpu_cores, schedulable_memory_bytes,
                           cpu_headroom_pct, memory_headroom_pct,
                           ready_node_count, total_node_count,
                           is_low_headroom, observed_at
                    FROM capacity_headroom
                    WHERE {where}
                    ORDER BY observed_at DESC
                    LIMIT :limit
                    """
                ),
                params,
            ).fetchall()
        return [dict(r._mapping) for r in rows]
