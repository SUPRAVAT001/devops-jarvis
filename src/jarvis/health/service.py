"""
M4 Phase 3 — Health Intelligence Service.

Orchestrates the full health intelligence cycle:

1. Scan workloads via trusted K8s adapter (read-only, no exec/shell)
2. Score each workload deterministically (WorkloadHealthScorer)
3. Detect desired-vs-observed drift (DriftDetector)
4. Analyse resource pressure (nodes/namespaces)
5. Compute capacity headroom
6. Persist all findings
7. Emit ControlLoopEvents for critical findings → existing incident pipeline

INVARIANTS:
- Service is OBSERVATION ONLY. No mutations, no direct CLI exec, no shell.
- Critical findings enter the existing Incident → RCA → Remediation pipeline.
- All persistence is tenant-scoped.
- No LLM in the observation path.
"""

from __future__ import annotations

import logging
import time
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from jarvis.domain.health import (
    CapacityHeadroom,
    DriftFinding,
    HealthFinding,
    HealthFindingKind,
    HealthScanResult,
    HealthScanStatus,
    HeadroomClassification,
    ResourcePressure,
    WorkloadHealthScore,
)
from jarvis.health.drift import DriftDetector
from jarvis.health.headroom import classify_headroom
from jarvis.health.memory_advisory import HistoricalMemoryAdvisoryService
from jarvis.health.prioritizer import HealthFindingPrioritizer
from jarvis.health.repository import HealthIntelligenceRepository
from jarvis.health.scorer import WorkloadHealthScorer
from jarvis.health.trends import AnomalyDetector, TrendDetector

logger = logging.getLogger("jarvis.health.service")

# Threshold: workload scores below this trigger a health finding promotion
_SCORE_CRITICAL_THRESHOLD = 0.5
_SCORE_WARNING_THRESHOLD = 0.8

# Resource pressure thresholds (percentage)
_PRESSURE_THRESHOLD_PCT = 80.0
_LOW_HEADROOM_THRESHOLD_PCT = 20.0


class WorkloadSnapshot:
    """
    Trusted state snapshot for a single workload.

    This is the data contract between the K8s adapter layer and the
    health intelligence service. No raw K8s API objects are passed here.
    All fields are pre-normalised by the caller (adapter or test stub).
    """

    def __init__(
        self,
        *,
        namespace: str,
        workload_name: str,
        workload_kind: str = "Deployment",
        desired_replicas: int = 0,
        ready_replicas: int = 0,
        available_replicas: int = 0,
        crash_loop_pods: int = 0,
        oom_killed_pods: int = 0,
        pending_pods: int = 0,
        total_restarts: int = 0,
        # Drift inputs
        desired_image: str | None = None,
        observed_image: str | None = None,
        container_name: str = "app",
        desired_labels: dict[str, str] | None = None,
        observed_labels: dict[str, str] | None = None,
        restart_history: list[tuple[datetime, float]] | None = None,
        baseline_restarts: list[float] | None = None,
        extra_metadata: dict[str, Any] | None = None,
    ) -> None:
        self.namespace = namespace
        self.workload_name = workload_name
        self.workload_kind = workload_kind
        self.desired_replicas = desired_replicas
        self.ready_replicas = ready_replicas
        self.available_replicas = available_replicas
        self.crash_loop_pods = crash_loop_pods
        self.oom_killed_pods = oom_killed_pods
        self.pending_pods = pending_pods
        self.total_restarts = total_restarts
        self.desired_image = desired_image
        self.observed_image = observed_image
        self.container_name = container_name
        self.desired_labels = desired_labels or {}
        self.observed_labels = observed_labels or {}
        self.restart_history = restart_history
        self.baseline_restarts = baseline_restarts
        self.extra_metadata = extra_metadata or {}


class NodeSnapshot:
    """Trusted node state snapshot."""

    def __init__(
        self,
        *,
        node_name: str,
        is_ready: bool = True,
        cpu_utilisation_pct: float | None = None,
        memory_utilisation_pct: float | None = None,
        disk_utilisation_pct: float | None = None,
        conditions: list[str] | None = None,
        allocatable_cpu_cores: float = 0.0,
        allocatable_memory_bytes: int = 0,
    ) -> None:
        self.node_name = node_name
        self.is_ready = is_ready
        self.cpu_utilisation_pct = cpu_utilisation_pct
        self.memory_utilisation_pct = memory_utilisation_pct
        self.disk_utilisation_pct = disk_utilisation_pct
        self.conditions = conditions or []
        self.allocatable_cpu_cores = allocatable_cpu_cores
        self.allocatable_memory_bytes = allocatable_memory_bytes


class HealthIntelligenceService:
    """
    Main orchestrator for the M4 Phase 3 health intelligence cycle.

    Accepts pre-normalised snapshots from adapters or tests.
    Produces a HealthScanResult with all findings, scores, and pressures.
    Optionally enqueues ControlLoopEvents for critical findings.
    """

    def __init__(
        self,
        repository: HealthIntelligenceRepository | None = None,
        scorer: WorkloadHealthScorer | None = None,
        drift_detector: DriftDetector | None = None,
        queue: Any | None = None,  # PostgresOperationalWorkQueue (optional for test)
        prioritizer: HealthFindingPrioritizer | None = None,
        memory_advisory: HistoricalMemoryAdvisoryService | None = None,
        trend_detector: TrendDetector | None = None,
        anomaly_detector: AnomalyDetector | None = None,
    ) -> None:
        self._repo = repository or HealthIntelligenceRepository()
        self._scorer = scorer or WorkloadHealthScorer()
        self._drift = drift_detector or DriftDetector()
        self._queue = queue  # May be None; events only emitted when queue is provided
        self._prioritizer = prioritizer or HealthFindingPrioritizer()
        self._memory_advisory = memory_advisory or HistoricalMemoryAdvisoryService()
        self._trend_detector = trend_detector or TrendDetector()
        self._anomaly_detector = anomaly_detector or AnomalyDetector()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def run_scan(
        self,
        *,
        tenant_id: str,
        cluster_id: str,
        workload_snapshots: list[WorkloadSnapshot],
        node_snapshots: list[NodeSnapshot] | None = None,
        persist: bool = True,
        emit_events: bool = True,
    ) -> HealthScanResult:
        """
        Execute a full health intelligence scan.

        Steps:
          1. Score each workload
          2. Detect drift for each workload
          3. Analyse resource pressure (nodes)
          4. Compute capacity headroom
          5. Persist all findings (if persist=True)
          6. Emit control-loop events for critical findings (if emit_events=True and queue set)

        Returns a HealthScanResult with all findings.
        """
        scan_id = str(uuid4())
        t_start = time.monotonic()
        node_snapshots = node_snapshots or []

        all_scores: list[WorkloadHealthScore] = []
        all_health_findings: list[HealthFinding] = []
        all_drift_findings: list[DriftFinding] = []
        all_pressures: list[ResourcePressure] = []
        all_headroom: list[CapacityHeadroom] = []

        try:
            # ----------------------------------------------------------
            # 1. Score workloads + detect drift
            # ----------------------------------------------------------
            for ws in workload_snapshots:
                score, findings = self._scorer.score(
                    scan_id=scan_id,
                    tenant_id=tenant_id,
                    cluster_id=cluster_id,
                    namespace=ws.namespace,
                    workload_name=ws.workload_name,
                    workload_kind=ws.workload_kind,
                    desired_replicas=ws.desired_replicas,
                    ready_replicas=ws.ready_replicas,
                    available_replicas=ws.available_replicas,
                    crash_loop_pods=ws.crash_loop_pods,
                    oom_killed_pods=ws.oom_killed_pods,
                    pending_pods=ws.pending_pods,
                    total_restarts=ws.total_restarts,
                    extra_metadata=ws.extra_metadata,
                )
                all_scores.append(score)
                all_health_findings.extend(findings)

                # Replica drift
                if ws.desired_replicas is not None and ws.ready_replicas is not None:
                    replica_drift = self._drift.detect_replica_drift(
                        scan_id=scan_id,
                        tenant_id=tenant_id,
                        cluster_id=cluster_id,
                        namespace=ws.namespace,
                        workload_name=ws.workload_name,
                        workload_kind=ws.workload_kind,
                        desired_replicas=ws.desired_replicas,
                        observed_replicas=ws.ready_replicas,
                    )
                    if replica_drift:
                        all_drift_findings.append(replica_drift)

                # Image drift
                if ws.desired_image and ws.observed_image:
                    image_drift = self._drift.detect_image_drift(
                        scan_id=scan_id,
                        tenant_id=tenant_id,
                        cluster_id=cluster_id,
                        namespace=ws.namespace,
                        workload_name=ws.workload_name,
                        workload_kind=ws.workload_kind,
                        container_name=ws.container_name,
                        desired_image=ws.desired_image,
                        observed_image=ws.observed_image,
                    )
                    if image_drift:
                        all_drift_findings.append(image_drift)

                # Label config drift
                if ws.desired_labels:
                    label_drifts = self._drift.detect_label_config_drift(
                        scan_id=scan_id,
                        tenant_id=tenant_id,
                        cluster_id=cluster_id,
                        namespace=ws.namespace,
                        workload_name=ws.workload_name,
                        workload_kind=ws.workload_kind,
                        desired_labels=ws.desired_labels,
                        observed_labels=ws.observed_labels,
                    )
                    all_drift_findings.extend(label_drifts)

                # Trend analysis (e.g. restart rate trend)
                if ws.restart_history:
                    trend = self._trend_detector.analyze_trend(
                        tenant_id=tenant_id,
                        cluster_id=cluster_id,
                        namespace=ws.namespace,
                        workload_name=ws.workload_name,
                        metric_name="restart_rate",
                        observations=ws.restart_history,
                    )
                    if trend and trend.direction == "increasing":
                        all_health_findings.append(
                            HealthFinding(
                                scan_id=scan_id,
                                tenant_id=tenant_id,
                                cluster_id=cluster_id,
                                namespace=ws.namespace,
                                workload_name=ws.workload_name,
                                workload_kind=ws.workload_kind,
                                kind=HealthFindingKind.TREND_DEGRADATION,
                                severity="warning",
                                title=f"Steadily increasing restart rate for {ws.workload_name}",
                                description=trend.explanation,
                                evidence=trend.model_dump(mode="json"),
                                fingerprint=self._node_fingerprint(
                                    tenant_id, cluster_id, ws.workload_name, "trend_restarts"
                                ),
                            )
                        )

                # Anomaly detection (e.g. baseline vs current restarts)
                if ws.baseline_restarts:
                    anomaly = self._anomaly_detector.detect_anomaly(
                        tenant_id=tenant_id,
                        cluster_id=cluster_id,
                        namespace=ws.namespace,
                        workload_name=ws.workload_name,
                        metric_name="pod_restarts",
                        baseline_values=ws.baseline_restarts,
                        current_observation=float(ws.total_restarts),
                    )
                    if anomaly:
                        all_health_findings.append(
                            HealthFinding(
                                scan_id=scan_id,
                                tenant_id=tenant_id,
                                cluster_id=cluster_id,
                                namespace=ws.namespace,
                                workload_name=ws.workload_name,
                                workload_kind=ws.workload_kind,
                                kind=HealthFindingKind.ANOMALY_DETECTED,
                                severity="warning",
                                title=f"Sudden restart spike for {ws.workload_name}",
                                description=anomaly.explanation,
                                evidence=anomaly.evidence,
                                fingerprint=self._node_fingerprint(
                                    tenant_id, cluster_id, ws.workload_name, "anomaly_restarts"
                                ),
                            )
                        )

            # ----------------------------------------------------------
            # 2. Resource pressure analysis
            # ----------------------------------------------------------
            total_cpu = 0.0
            total_mem = 0
            not_ready_nodes = 0
            for ns in node_snapshots:
                conditions_not_ok = [c for c in ns.conditions if c not in {"Ready", ""}]
                is_pressure = False
                if (
                    (ns.cpu_utilisation_pct is not None and ns.cpu_utilisation_pct > _PRESSURE_THRESHOLD_PCT)
                    or (ns.memory_utilisation_pct is not None and ns.memory_utilisation_pct > _PRESSURE_THRESHOLD_PCT)
                    or (ns.disk_utilisation_pct is not None and ns.disk_utilisation_pct > _PRESSURE_THRESHOLD_PCT)
                    or not ns.is_ready
                    or conditions_not_ok
                ):
                    is_pressure = True

                pressure = ResourcePressure(
                    scan_id=scan_id,
                    tenant_id=tenant_id,
                    cluster_id=cluster_id,
                    scope="node",
                    scope_name=ns.node_name,
                    cpu_utilisation_pct=ns.cpu_utilisation_pct,
                    memory_utilisation_pct=ns.memory_utilisation_pct,
                    disk_utilisation_pct=ns.disk_utilisation_pct,
                    pressure_threshold_pct=_PRESSURE_THRESHOLD_PCT,
                    is_under_pressure=is_pressure,
                    node_conditions=conditions_not_ok,
                )
                all_pressures.append(pressure)

                # Accumulate for headroom
                total_cpu += ns.allocatable_cpu_cores
                total_mem += ns.allocatable_memory_bytes
                if not ns.is_ready:
                    not_ready_nodes += 1

                # Emit a HealthFinding for node not ready
                if not ns.is_ready:
                    all_health_findings.append(
                        HealthFinding(
                            scan_id=scan_id,
                            tenant_id=tenant_id,
                            cluster_id=cluster_id,
                            node_name=ns.node_name,
                            kind=HealthFindingKind.NODE_NOT_READY,
                            severity="error",
                            title=f"Node {ns.node_name} is NotReady",
                            description=(
                                f"Node {ns.node_name} in cluster {cluster_id} is not in Ready state. "
                                f"Conditions: {conditions_not_ok or ['NotReady']}."
                            ),
                            evidence={
                                "node_name": ns.node_name,
                                "conditions": conditions_not_ok,
                                "is_ready": ns.is_ready,
                            },
                            fingerprint=self._node_fingerprint(
                                tenant_id, cluster_id, ns.node_name, "not_ready"
                            ),
                        )
                    )

            # ----------------------------------------------------------
            # 3. Capacity headroom
            # ----------------------------------------------------------
            if node_snapshots:
                ready_nodes = len(node_snapshots) - not_ready_nodes

                consumed_cpu_estimate = sum(
                    ws.desired_replicas * 0.1
                    for ws in workload_snapshots
                )
                consumed_mem_estimate = sum(
                    ws.desired_replicas * 128 * 1024 * 1024
                    for ws in workload_snapshots
                )

                schedulable_cpu = max(0.0, total_cpu - consumed_cpu_estimate)
                schedulable_mem = max(0, total_mem - consumed_mem_estimate)

                cpu_headroom_pct = (schedulable_cpu / total_cpu * 100) if total_cpu > 0 else 100.0
                mem_headroom_pct = (schedulable_mem / total_mem * 100) if total_mem > 0 else 100.0
                is_low = (
                    cpu_headroom_pct < _LOW_HEADROOM_THRESHOLD_PCT
                    or mem_headroom_pct < _LOW_HEADROOM_THRESHOLD_PCT
                )

                classification = classify_headroom(
                    cpu_headroom_pct=cpu_headroom_pct,
                    memory_headroom_pct=mem_headroom_pct,
                    ready_node_count=ready_nodes,
                    total_node_count=len(node_snapshots),
                )

                headroom = CapacityHeadroom(
                    scan_id=scan_id,
                    tenant_id=tenant_id,
                    cluster_id=cluster_id,
                    schedulable_cpu_cores=round(schedulable_cpu, 4),
                    schedulable_memory_bytes=int(schedulable_mem),
                    total_cpu_cores=round(total_cpu, 4),
                    total_memory_bytes=int(total_mem),
                    cpu_headroom_pct=round(cpu_headroom_pct, 2),
                    memory_headroom_pct=round(mem_headroom_pct, 2),
                    ready_node_count=ready_nodes,
                    total_node_count=len(node_snapshots),
                    is_low_headroom=is_low,
                    low_headroom_threshold_pct=_LOW_HEADROOM_THRESHOLD_PCT,
                    classification=classification,
                )
                all_headroom.append(headroom)

                if classification == HeadroomClassification.CRITICAL_HEADROOM:
                    all_health_findings.append(
                        HealthFinding(
                            scan_id=scan_id,
                            tenant_id=tenant_id,
                            cluster_id=cluster_id,
                            kind=HealthFindingKind.LOW_CAPACITY_HEADROOM,
                            severity="critical",
                            title=f"Critical capacity headroom in cluster {cluster_id}",
                            description=(
                                f"Critical capacity headroom! CPU: {cpu_headroom_pct:.1f}%, "
                                f"Memory: {mem_headroom_pct:.1f}%, Ready nodes: {ready_nodes}/{len(node_snapshots)}."
                            ),
                            observed_value=min(cpu_headroom_pct, mem_headroom_pct),
                            threshold_value=10.0,
                            evidence={
                                "classification": str(classification),
                                "cpu_headroom_pct": cpu_headroom_pct,
                                "memory_headroom_pct": mem_headroom_pct,
                                "ready_nodes": ready_nodes,
                                "total_nodes": len(node_snapshots),
                            },
                            fingerprint=self._node_fingerprint(
                                tenant_id, cluster_id, "cluster", "critical_headroom"
                            ),
                        )
                    )
                elif is_low:
                    all_health_findings.append(
                        HealthFinding(
                            scan_id=scan_id,
                            tenant_id=tenant_id,
                            cluster_id=cluster_id,
                            kind=HealthFindingKind.LOW_CAPACITY_HEADROOM,
                            severity="warning",
                            title=f"Low capacity headroom in cluster {cluster_id}",
                            description=(
                                f"CPU headroom: {cpu_headroom_pct:.1f}%, "
                                f"Memory headroom: {mem_headroom_pct:.1f}%. "
                                f"Threshold: {_LOW_HEADROOM_THRESHOLD_PCT:.0f}%."
                            ),
                            observed_value=min(cpu_headroom_pct, mem_headroom_pct),
                            threshold_value=_LOW_HEADROOM_THRESHOLD_PCT,
                            evidence={
                                "classification": str(classification),
                                "cpu_headroom_pct": cpu_headroom_pct,
                                "memory_headroom_pct": mem_headroom_pct,
                                "ready_nodes": ready_nodes,
                                "total_nodes": len(node_snapshots),
                            },
                            fingerprint=self._node_fingerprint(
                                tenant_id, cluster_id, "cluster", "low_headroom"
                            ),
                        )
                    )
            else:
                headroom = CapacityHeadroom(
                    scan_id=scan_id,
                    tenant_id=tenant_id,
                    cluster_id=cluster_id,
                    classification=HeadroomClassification.UNKNOWN,
                )
                all_headroom.append(headroom)

            # Prioritize findings and query historical memory advisory
            for finding in all_health_findings:
                ws_score = next(
                    (s.score for s in all_scores if s.workload_name == finding.workload_name and s.namespace == finding.namespace),
                    None,
                )
                p_score, p_reasons, is_cand, cand_reason = self._prioritizer.evaluate(
                    finding,
                    workload_health_score=ws_score,
                    is_cluster_wide=(finding.workload_name is None),
                )
                finding.priority_score = p_score
                finding.priority_reasons = p_reasons
                finding.incident_candidate = is_cand
                finding.candidate_reason = cand_reason

                # Advisory historical memory pattern
                hist = self._memory_advisory.query_advisory_pattern(
                    tenant_id=tenant_id,
                    workload_name=finding.workload_name,
                    namespace=finding.namespace,
                )
                finding.historical_pattern = hist

                # Ensure evidence dictionary includes these for DB serialization
                finding.evidence["priority_score"] = p_score
                finding.evidence["priority_reasons"] = p_reasons
                finding.evidence["incident_candidate"] = is_cand
                if cand_reason:
                    finding.evidence["candidate_reason"] = cand_reason
                if hist:
                    finding.evidence["historical_pattern"] = hist

            # ----------------------------------------------------------
            # 4. Assemble result
            # ----------------------------------------------------------
            duration = time.monotonic() - t_start
            status = (
                HealthScanStatus.FINDINGS_PRODUCED
                if all_health_findings or all_drift_findings
                else HealthScanStatus.CLEAN
            )
            result = HealthScanResult(
                scan_id=scan_id,
                tenant_id=tenant_id,
                cluster_id=cluster_id,
                status=status,
                duration_seconds=round(duration, 3),
                workload_scores=all_scores,
                health_findings=all_health_findings,
                drift_findings=all_drift_findings,
                resource_pressures=all_pressures,
                capacity_headroom=all_headroom,
            )

        except Exception as exc:
            duration = time.monotonic() - t_start
            logger.error("Health scan failed for tenant=%s cluster=%s: %s", tenant_id, cluster_id, exc)
            result = HealthScanResult(
                scan_id=scan_id,
                tenant_id=tenant_id,
                cluster_id=cluster_id,
                status=HealthScanStatus.SCAN_FAILED,
                duration_seconds=round(duration, 3),
                error_message=str(exc)[:500],
            )

        # ----------------------------------------------------------
        # 5. Persist
        # ----------------------------------------------------------
        if persist:
            try:
                self._persist_result(result)
            except Exception as pe:
                logger.error("Failed to persist health scan results: %s", pe)

        # ----------------------------------------------------------
        # 6. Emit control-loop events for critical findings
        # ----------------------------------------------------------
        if emit_events and self._queue is not None:
            try:
                self._emit_events(result)
            except Exception as ee:
                logger.warning("Failed to emit health scan events: %s", ee)

        logger.info(
            "Health scan complete: scan_id=%s tenant=%s cluster=%s status=%s "
            "findings=%d drift=%d duration=%.2fs",
            scan_id,
            tenant_id,
            cluster_id,
            result.status,
            len(result.health_findings),
            len(result.drift_findings),
            result.duration_seconds,
        )
        return result

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------

    def _persist_result(self, result: HealthScanResult) -> None:
        """Persist all findings from a scan result."""
        try:
            self._repo.save_scan_result(result)
        except Exception as e:
            logger.warning("Could not persist scan header: %s", e)

        for score in result.workload_scores:
            try:
                self._repo.save_workload_score(score)
            except Exception as e:
                logger.warning("Could not persist workload score %s: %s", score.score_id, e)

        for finding in result.health_findings:
            try:
                self._repo.save_health_finding(finding)
            except Exception as e:
                logger.warning("Could not persist health finding %s: %s", finding.finding_id, e)

        for drift in result.drift_findings:
            try:
                self._repo.save_drift_finding(drift)
            except Exception as e:
                logger.warning("Could not persist drift finding %s: %s", drift.drift_id, e)

        for pressure in result.resource_pressures:
            try:
                self._repo.save_resource_pressure(pressure)
            except Exception as e:
                logger.warning("Could not persist resource pressure %s: %s", pressure.pressure_id, e)

        for headroom in result.capacity_headroom:
            try:
                self._repo.save_capacity_headroom(headroom)
            except Exception as e:
                logger.warning("Could not persist capacity headroom %s: %s", headroom.headroom_id, e)

    # ------------------------------------------------------------------
    # Event emission — critical findings → control loop
    # ------------------------------------------------------------------

    def _emit_events(self, result: HealthScanResult) -> None:
        """
        Emit HEALTH_FINDING_DETECTED events for critical/error severity findings.

        These enter the existing ControlLoopEvent queue and are processed
        by the worker's health scan handler → can escalate to INCIDENT_CREATED.

        Priority: only critical/error health findings are emitted to avoid
        noise in the incident pipeline from informational health data.
        """
        from jarvis.control_loop.events import ControlLoopEvent, ControlLoopEventType

        for finding in result.health_findings:
            if finding.severity not in {"critical", "error"} and not finding.incident_candidate:
                continue
            try:
                event = ControlLoopEvent(
                    tenant_id=result.tenant_id,
                    event_type=ControlLoopEventType.HEALTH_FINDING_DETECTED,
                    aggregate_id=finding.finding_id,
                    payload={
                        "scan_id": result.scan_id,
                        "finding_id": finding.finding_id,
                        "kind": str(finding.kind),
                        "severity": finding.severity,
                        "cluster_id": result.cluster_id,
                        "namespace": finding.namespace,
                        "workload_name": finding.workload_name,
                        "title": finding.title[:200],
                        "fingerprint": finding.fingerprint,
                        "incident_candidate": finding.incident_candidate,
                        "candidate_reason": finding.candidate_reason,
                        "priority_score": finding.priority_score,
                    },
                )
                self._queue.enqueue(event)
            except Exception as ee:
                logger.warning("Failed to enqueue HEALTH_FINDING_DETECTED: %s", ee)

        for drift in result.drift_findings:
            from jarvis.domain.health import DriftSeverity
            if drift.severity not in {DriftSeverity.CRITICAL, DriftSeverity.HIGH}:
                continue
            try:
                event = ControlLoopEvent(
                    tenant_id=result.tenant_id,
                    event_type=ControlLoopEventType.DRIFT_FINDING_DETECTED,
                    aggregate_id=drift.drift_id,
                    payload={
                        "scan_id": result.scan_id,
                        "drift_id": drift.drift_id,
                        "drift_kind": str(drift.drift_kind),
                        "severity": str(drift.severity),
                        "cluster_id": result.cluster_id,
                        "namespace": drift.namespace,
                        "workload_name": drift.workload_name,
                        "field_path": drift.field_path,
                        "desired_value": drift.desired_value[:100],
                        "observed_value": drift.observed_value[:100],
                        "fingerprint": drift.fingerprint,
                    },
                )
                self._queue.enqueue(event)
            except Exception as ee:
                logger.warning("Failed to enqueue DRIFT_FINDING_DETECTED: %s", ee)

    # ------------------------------------------------------------------
    # Query passthrough
    # ------------------------------------------------------------------

    def get_recent_scans(
        self, tenant_id: str, *, cluster_id: str | None = None, limit: int = 20
    ) -> list[dict[str, Any]]:
        return self._repo.get_recent_scans(tenant_id, cluster_id=cluster_id, limit=limit)

    def get_workload_scores(
        self,
        tenant_id: str,
        *,
        cluster_id: str | None = None,
        namespace: str | None = None,
        workload_name: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        return self._repo.get_workload_scores(
            tenant_id, cluster_id=cluster_id, namespace=namespace,
            workload_name=workload_name, limit=limit,
        )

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
        return self._repo.get_health_findings(
            tenant_id, cluster_id=cluster_id, namespace=namespace,
            severity=severity, kind=kind, limit=limit,
        )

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
        return self._repo.get_drift_findings(
            tenant_id, cluster_id=cluster_id, namespace=namespace,
            severity=severity, drift_kind=drift_kind, limit=limit,
        )

    def get_capacity_headroom(
        self,
        tenant_id: str,
        *,
        cluster_id: str | None = None,
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        return self._repo.get_capacity_headroom(tenant_id, cluster_id=cluster_id, limit=limit)

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _node_fingerprint(tenant_id: str, cluster_id: str, scope: str, kind: str) -> str:
        import hashlib
        import json
        raw = json.dumps(
            {"t": tenant_id, "c": cluster_id, "s": scope, "k": kind},
            sort_keys=True,
        )
        return hashlib.sha256(raw.encode()).hexdigest()[:16]
