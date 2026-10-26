"""
Host Incident Correlation and Root-Cause Intelligence Service and Engine (M10.6).

Correlates:
- Host health assessments and telemetry observations.
- Engineering context graph dependency topology (confirmed vs inferred blast radius).
- Organizational incident memory (strictly tenant-isolated, non-causal).
- Deterministic temporal correlation across bounded time windows.
- Competing root-cause hypotheses with supporting, contradicting, and missing evidence.
- Governed advisory investigation and remediation recommendations.

CRITICAL ARCHITECTURAL INVARIANTS:
1. Diagnosis is NOT execution authorization.
2. No direct infrastructure actuation (no host restarts, shell execution, or Kubernetes mutation).
3. Both live-actuation safety gates remain disabled.
4. Temporal proximity does not imply causation.
5. Historical matches never independently establish root cause.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import inspect
import logging
from typing import Any, Sequence
from uuid import uuid4

from sqlalchemy import and_, or_, select

from jarvis.db.models import IncidentModel
from jarvis.db.session import SessionLocal
from jarvis.domain.graph import ContextNode, NodeType
from jarvis.domain.host import (
    Host,
    HostAvailabilityStatus,
    HostLifecycleStatus,
    HostNotFoundError,
    HostUnauthorizedError,
    HostUnavailableError,
)
from jarvis.domain.host_health import (
    HostDependencyImpact,
    HostHealthAssessment,
    HostHealthClassification,
    HostHistoricalIncidentRef,
    HostHealthSignal,
    SignalStatus,
)
from jarvis.domain.host_incident import (
    HostIncidentAnalysis,
    HostIncidentAnalysisStatus,
    HostIncidentEvidenceRef,
    HostIncidentHypothesis,
    HostIncidentHypothesisStatus,
    HostIncidentInvestigationStep,
    HostIncidentTimelineEvent,
)
from jarvis.domain.host_observation import (
    HostObservation,
    HostReachability,
    ObservationStatus,
)
from jarvis.domain.rca import FaultCategory, RootCauseStatus
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.graph.topology import TopologyTraversal
from jarvis.host.health_service import HostHealthAssessmentService
from jarvis.host.incident_repository import (
    HostIncidentAnalysisRepository,
    HostIncidentStorageUnavailableError,
    PostgresHostIncidentAnalysisRepository,
)
from jarvis.host.observation import HostObservationService
from jarvis.host.repository import HostRepository
from jarvis.memory.repository import PostgresIncidentMemoryRepository
from jarvis.rca.patterns import DeterministicPatternDetector

logger = logging.getLogger("jarvis.host.incident_service")


async def _invoke_safe(func: Any, *args: Any, **kwargs: Any) -> Any:
    """Helper to call functions that may be synchronous or asynchronous."""
    res = func(*args, **kwargs)
    if inspect.isawaitable(res):
        return await res
    return res


def _normalize_timestamp(dt: Any) -> datetime:
    """Ensure timestamp is a timezone-aware UTC datetime."""
    if isinstance(dt, datetime):
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    if isinstance(dt, str):
        try:
            parsed = datetime.fromisoformat(dt)
            if parsed.tzinfo is None:
                return parsed.replace(tzinfo=timezone.utc)
            return parsed.astimezone(timezone.utc)
        except Exception:
            pass
    return datetime.now(timezone.utc)


def _extract_metrics(obs: Any) -> tuple[float | None, float | None, float | None, bool]:
    if obs is None:
        return None, None, None, False
    hi = getattr(obs, "health_indicators", None) or getattr(obs, "host_info", None)
    if hi is None:
        return None, None, None, False
    mem = (
        getattr(hi, "memory_utilization_percent", None)
        if getattr(hi, "memory_utilization_percent", None) is not None
        else getattr(hi, "memory_percent", None)
    )
    cpu = (
        getattr(hi, "cpu_utilization_percent", None)
        if getattr(hi, "cpu_utilization_percent", None) is not None
        else getattr(hi, "cpu_percent", None)
    )
    disk = (
        getattr(hi, "disk_utilization_percent", None)
        if getattr(hi, "disk_utilization_percent", None) is not None
        else getattr(hi, "disk_percent", None)
    )
    resp = getattr(hi, "supervisor_responsive", True)
    return (
        float(mem) if mem is not None else None,
        float(cpu) if cpu is not None else None,
        float(disk) if disk is not None else None,
        bool(resp),
    )


def _extract_services(obs: Any) -> dict[str, str]:
    if obs is None:
        return {}
    res: dict[str, str] = {}
    svcs = getattr(obs, "services", None) or getattr(obs, "service_states", None) or {}
    for k, v in svcs.items():
        if hasattr(v, "state"):
            s_val = v.state.value if hasattr(v.state, "value") else str(v.state)
        elif hasattr(v, "value"):
            s_val = v.value
        else:
            s_val = str(v)
        res[k] = s_val.upper()
    return res


def _get_obs_time(obs: Any) -> datetime:
    if obs is None:
        return datetime.now(timezone.utc)
    ts = getattr(obs, "collected_at", None) or getattr(obs, "observed_at", None)
    return _normalize_timestamp(ts)


class HostIncidentCorrelationEngine:
    """
    Deterministic correlation engine that formulates competing root-cause hypotheses
    and governed recommendations from host health assessments, telemetry, topology,
    and historical incident memory.
    """

    def __init__(self, pattern_detector: DeterministicPatternDetector | None = None) -> None:
        self._pattern_detector = pattern_detector or DeterministicPatternDetector()

    def build_timeline(
        self,
        *,
        host: Host,
        observation: HostObservation | None,
        health_assessment: HostHealthAssessment | None,
        incidents: list[IncidentModel] | None = None,
        window_start: datetime,
        window_end: datetime,
    ) -> list[HostIncidentTimelineEvent]:
        """
        Assemble a chronological timeline of observed events within the bounded window.
        Respects event time and observation time without inferring causation from proximity alone.
        """
        raw_events: list[HostIncidentTimelineEvent] = []

        # 1. Observation events
        if observation is not None:
            obs_time = _get_obs_time(observation)
            mem_pct, cpu_pct, disk_pct, sup_resp = _extract_metrics(observation)
            svc_map = _extract_services(observation)
            if window_start <= obs_time <= window_end:
                # Reachability
                raw_events.append(
                    HostIncidentTimelineEvent(
                        event_id=f"evt-obs-reach-{obs_time.strftime('%Y%m%d%H%M%S')}",
                        source_timestamp=obs_time,
                        event_type="OBSERVATION_PROBE",
                        resource_id=host.host_id,
                        description=f"Host reachability evaluated as {observation.reachability.value if hasattr(observation.reachability, 'value') else observation.reachability}.",
                        severity="high" if observation.reachability == HostReachability.UNREACHABLE else "low",
                        source="host_observation",
                    )
                )

                # Metrics anomalies
                if mem_pct is not None and mem_pct >= 90.0:
                    raw_events.append(
                        HostIncidentTimelineEvent(
                            event_id=f"evt-obs-mem-{obs_time.strftime('%Y%m%d%H%M%S')}",
                            source_timestamp=obs_time,
                            event_type="RESOURCE_ANOMALY",
                            resource_id=host.host_id,
                            description=f"Memory utilization critical: {mem_pct:.1f}%",
                            severity="high" if mem_pct >= 95.0 else "medium",
                            source="host_telemetry",
                        )
                    )
                if cpu_pct is not None and cpu_pct >= 90.0:
                    raw_events.append(
                        HostIncidentTimelineEvent(
                            event_id=f"evt-obs-cpu-{obs_time.strftime('%Y%m%d%H%M%S')}",
                            source_timestamp=obs_time,
                            event_type="RESOURCE_ANOMALY",
                            resource_id=host.host_id,
                            description=f"CPU utilization high: {cpu_pct:.1f}%",
                            severity="high" if cpu_pct >= 95.0 else "medium",
                            source="host_telemetry",
                        )
                    )
                if disk_pct is not None and disk_pct >= 90.0:
                    raw_events.append(
                        HostIncidentTimelineEvent(
                            event_id=f"evt-obs-disk-{obs_time.strftime('%Y%m%d%H%M%S')}",
                            source_timestamp=obs_time,
                            event_type="RESOURCE_ANOMALY",
                            resource_id=host.host_id,
                            description=f"Disk space pressure critical: {disk_pct:.1f}%",
                            severity="high" if disk_pct >= 95.0 else "medium",
                            source="host_telemetry",
                        )
                    )

                # Service states
                for s_name, s_str in svc_map.items():
                    if s_str in ("FAILED", "DEAD", "INACTIVE", "DEGRADED"):
                        raw_events.append(
                            HostIncidentTimelineEvent(
                                event_id=f"evt-obs-svc-{s_name}-{obs_time.strftime('%Y%m%d%H%M%S')}",
                                source_timestamp=obs_time,
                                event_type="SERVICE_STATE_CHANGE",
                                resource_id=f"{host.host_id}:{s_name}",
                                description=f"Service '{s_name}' observed in non-healthy state: {s_str}",
                                severity="high" if s_str in ("FAILED", "DEAD") else "medium",
                                source="host_observation",
                            )
                        )

        # 2. Host Health Assessment transitions
        if health_assessment is not None:
            ass_time = _normalize_timestamp(health_assessment.assessed_at)
            if window_start <= ass_time <= window_end:
                class_str = (
                    health_assessment.classification.value
                    if hasattr(health_assessment.classification, "value")
                    else str(health_assessment.classification)
                )
                raw_events.append(
                    HostIncidentTimelineEvent(
                        event_id=f"evt-hha-{health_assessment.assessment_id}",
                        source_timestamp=ass_time,
                        event_type="HEALTH_ASSESSMENT_TRANSITION",
                        resource_id=host.host_id,
                        description=f"Host health classification assessed as {class_str} (freshness={health_assessment.freshness_status}).",
                        severity="critical" if class_str == "UNHEALTHY" else ("medium" if class_str == "DEGRADED" else "low"),
                        source="health_assessment",
                    )
                )

        # 3. Existing incident records in window
        if incidents:
            for inc in incidents:
                inc_time = _normalize_timestamp(inc.started_at)
                if window_start <= inc_time <= window_end:
                    raw_events.append(
                        HostIncidentTimelineEvent(
                            event_id=f"evt-inc-{inc.incident_id}",
                            source_timestamp=inc_time,
                            event_type="INCIDENT_RECORDED",
                            resource_id=inc.incident_id,
                            description=f"Tenant incident recorded: {inc.title} (severity={inc.severity}, status={inc.status})",
                            severity=str(inc.severity).lower(),
                            source="incident_memory",
                        )
                    )

        # Sort chronologically by source_timestamp
        raw_events.sort(key=lambda e: e.source_timestamp)
        return raw_events

    def formulate_hypotheses(
        self,
        *,
        host: Host,
        observation: HostObservation | None,
        health_assessment: HostHealthAssessment | None,
        dependency_impact: HostDependencyImpact | None,
        timeline: list[HostIncidentTimelineEvent],
        historical_incidents: list[HostHistoricalIncidentRef] | None,
    ) -> list[HostIncidentHypothesis]:
        """
        Formulate competing root-cause hypotheses deterministically.
        Identifies supporting, contradicting, and missing evidence for each hypothesis.
        Distinguishes UNVERIFIED, SUPPORTED, REJECTED, and CONFIRMED without arbitrary confidence.
        """
        hypotheses: list[HostIncidentHypothesis] = []
        obs_time = _get_obs_time(observation) if observation else datetime.now(timezone.utc)
        mem_pct, cpu_pct, disk_pct, sup_resp = _extract_metrics(observation)
        svc_map = _extract_services(observation)
        obs_age = (
            (datetime.now(timezone.utc) - obs_time).total_seconds()
            if observation
            else 999999.0
        )
        is_stale = obs_age > 300.0

        # Collect text signals from evidence and timeline for pattern detector
        signal_corpus: list[str] = []
        if observation:
            if getattr(observation, "error_message", None):
                signal_corpus.append(str(observation.error_message).lower())
            for s_name, s_state in svc_map.items():
                signal_corpus.append(f"service {s_name} {s_state}".lower())
        if health_assessment:
            for ev in health_assessment.evidence:
                signal_corpus.append(ev.lower())

        # -------------------------------------------------------------------
        # Hypothesis 1: OOM / Memory Exhaustion
        # -------------------------------------------------------------------
        mem_sup_evidence: list[HostIncidentEvidenceRef] = []
        mem_contra_evidence: list[str] = []
        mem_missing_evidence: list[str] = []
        mem_status = HostIncidentHypothesisStatus.UNVERIFIED
        mem_confidence = 0.2

        if mem_pct is not None:
            if mem_pct >= 90.0:
                mem_sup_evidence.append(
                    HostIncidentEvidenceRef(
                        evidence_id="ev-mem-high",
                        source="host_telemetry",
                        resource_id=host.host_id,
                        summary=f"Host memory utilization is {mem_pct:.1f}% (threshold 90%).",
                        timestamp=obs_time,
                        is_direct=True,
                    )
                )
                if mem_pct >= 95.0:
                    mem_confidence = 0.85
                    mem_status = HostIncidentHypothesisStatus.SUPPORTED
                else:
                    mem_confidence = 0.65
                    mem_status = HostIncidentHypothesisStatus.SUPPORTED
            else:
                mem_contra_evidence.append(
                    f"Memory utilization is normal ({mem_pct:.1f}%), contradicting memory exhaustion."
                )
                mem_status = HostIncidentHypothesisStatus.REJECTED
                mem_confidence = 0.05
        else:
            mem_missing_evidence.append("Fresh host memory telemetry is unavailable.")

        # Check for OOM exit codes or kernel messages
        oom_signals = any(any(ind in text for ind in self._pattern_detector.OOM_INDICATORS) for text in signal_corpus)
        if oom_signals:
            mem_sup_evidence.append(
                HostIncidentEvidenceRef(
                    evidence_id="ev-mem-oom-signal",
                    source="host_observation",
                    resource_id=host.host_id,
                    summary="OOM signature detected in supervisor or service status indicators.",
                    timestamp=datetime.now(timezone.utc),
                    is_direct=True,
                )
            )
            if mem_pct is not None and mem_pct >= 90.0:
                mem_status = HostIncidentHypothesisStatus.CONFIRMED
                mem_confidence = 0.95
            else:
                mem_status = HostIncidentHypothesisStatus.SUPPORTED
                mem_confidence = max(mem_confidence, 0.75)

        hypotheses.append(
            HostIncidentHypothesis(
                hypothesis_id="hyp-oom",
                category=FaultCategory.OOM,
                title="Memory Exhaustion / OOM Pressure",
                explanation=f"Host '{host.hostname}' is experiencing critical memory pressure or process termination due to OOM.",
                status=mem_status,
                confidence=mem_confidence,
                confidence_rationale="Evaluated against memory threshold (90/95%), OOM pattern signatures, and telemetry freshness.",
                supporting_evidence=mem_sup_evidence,
                contradicting_evidence=mem_contra_evidence,
                missing_evidence=mem_missing_evidence,
                dependency_paths=[],
                recommended_verification_steps=[
                    f"Inspect top memory-consuming processes on '{host.hostname}'.",
                    "Verify cgroup memory limits and system swap allocation.",
                ],
            )
        )

        # -------------------------------------------------------------------
        # Hypothesis 2: Disk Pressure / Storage Exhaustion
        # -------------------------------------------------------------------
        disk_sup_evidence: list[HostIncidentEvidenceRef] = []
        disk_contra_evidence: list[str] = []
        disk_missing_evidence: list[str] = []
        disk_status = HostIncidentHypothesisStatus.UNVERIFIED
        disk_confidence = 0.2

        if disk_pct is not None:
            if disk_pct >= 90.0:
                disk_sup_evidence.append(
                    HostIncidentEvidenceRef(
                        evidence_id="ev-disk-high",
                        source="host_telemetry",
                        resource_id=host.host_id,
                        summary=f"Disk utilization is {disk_pct:.1f}% (threshold 90%).",
                        timestamp=obs_time,
                        is_direct=True,
                    )
                )
                if disk_pct >= 95.0:
                    disk_confidence = 0.85
                    disk_status = HostIncidentHypothesisStatus.SUPPORTED
                else:
                    disk_confidence = 0.65
                    disk_status = HostIncidentHypothesisStatus.SUPPORTED
            else:
                disk_contra_evidence.append(
                    f"Disk utilization is normal ({disk_pct:.1f}%), contradicting storage exhaustion."
                )
                disk_status = HostIncidentHypothesisStatus.REJECTED
                disk_confidence = 0.05
        else:
            disk_missing_evidence.append("Fresh host disk telemetry is unavailable.")

        disk_signals = any(any(ind in text for ind in self._pattern_detector.DISK_INDICATORS) for text in signal_corpus)
        if disk_signals:
            disk_sup_evidence.append(
                HostIncidentEvidenceRef(
                    evidence_id="ev-disk-signal",
                    source="host_observation",
                    resource_id=host.host_id,
                    summary="Disk pressure or full filesystem indicator matched in telemetry diagnostics.",
                    timestamp=datetime.now(timezone.utc),
                    is_direct=True,
                )
            )
            if disk_pct is not None and disk_pct >= 90.0:
                disk_status = HostIncidentHypothesisStatus.CONFIRMED
                disk_confidence = 0.95
            else:
                disk_status = HostIncidentHypothesisStatus.SUPPORTED
                disk_confidence = max(disk_confidence, 0.75)

        hypotheses.append(
            HostIncidentHypothesis(
                hypothesis_id="hyp-disk",
                category=FaultCategory.DISK_PRESSURE,
                title="Filesystem Full / Disk Pressure",
                explanation=f"Host '{host.hostname}' local filesystem has exhausted capacity or hit write failure thresholds.",
                status=disk_status,
                confidence=disk_confidence,
                confidence_rationale="Evaluated against disk threshold (90/95%) and storage pressure pattern indicators.",
                supporting_evidence=disk_sup_evidence,
                contradicting_evidence=disk_contra_evidence,
                missing_evidence=disk_missing_evidence,
                dependency_paths=[],
                recommended_verification_steps=[
                    f"Inspect root and data mount utilization on '{host.hostname}'.",
                    "Verify log rotation and disk inode exhaustion.",
                ],
            )
        )

        # -------------------------------------------------------------------
        # Hypothesis 3: Network Partition / Reachability Loss
        # -------------------------------------------------------------------
        net_sup_evidence: list[HostIncidentEvidenceRef] = []
        net_contra_evidence: list[str] = []
        net_missing_evidence: list[str] = []
        net_status = HostIncidentHypothesisStatus.UNVERIFIED
        net_confidence = 0.2

        if observation is not None:
            if observation.reachability == HostReachability.UNREACHABLE:
                net_sup_evidence.append(
                    HostIncidentEvidenceRef(
                        evidence_id="ev-net-unreachable",
                        source="host_observation",
                        resource_id=host.host_id,
                        summary=f"Host reachability probe failed: target '{host.hostname}' is UNREACHABLE.",
                        timestamp=obs_time,
                        is_direct=True,
                    )
                )
                net_status = HostIncidentHypothesisStatus.SUPPORTED
                net_confidence = 0.90
            elif observation.reachability == HostReachability.REACHABLE:
                net_contra_evidence.append(
                    f"Target host '{host.hostname}' responded to network reachability probes."
                )
                net_status = HostIncidentHypothesisStatus.REJECTED
                net_confidence = 0.05
        else:
            net_missing_evidence.append("Host network reachability probe could not be performed.")

        net_signals = any(any(ind in text for ind in self._pattern_detector.NETWORK_INDICATORS) for text in signal_corpus)
        if net_signals:
            net_sup_evidence.append(
                HostIncidentEvidenceRef(
                    evidence_id="ev-net-signal",
                    source="host_observation",
                    resource_id=host.host_id,
                    summary="Network transport timeout or connection refusal signature detected.",
                    timestamp=datetime.now(timezone.utc),
                    is_direct=True,
                )
            )
            net_confidence = min(0.95, net_confidence + 0.15)
            if net_status != HostIncidentHypothesisStatus.REJECTED:
                net_status = HostIncidentHypothesisStatus.SUPPORTED

        hypotheses.append(
            HostIncidentHypothesis(
                hypothesis_id="hyp-network",
                category=FaultCategory.NETWORK_PARTITION,
                title="Network Reachability Loss / Transport Partition",
                explanation=f"Communication with host '{host.hostname}' is severed or experiencing transport timeouts.",
                status=net_status,
                confidence=net_confidence,
                confidence_rationale="Evaluated against active reachability probe and transport failure pattern indicators.",
                supporting_evidence=net_sup_evidence,
                contradicting_evidence=net_contra_evidence,
                missing_evidence=net_missing_evidence,
                dependency_paths=[],
                recommended_verification_steps=[
                    f"Check intermediate network routing and security group rules to '{host.hostname}'.",
                    "Verify SSH/agent port responsiveness and hypervisor vNIC status.",
                ],
            )
        )

        # -------------------------------------------------------------------
        # Hypothesis 4: Application / Workload Service Crash
        # -------------------------------------------------------------------
        crash_sup_evidence: list[HostIncidentEvidenceRef] = []
        crash_contra_evidence: list[str] = []
        crash_missing_evidence: list[str] = []
        crash_status = HostIncidentHypothesisStatus.UNVERIFIED
        crash_confidence = 0.2

        failed_svcs = [s_name for s_name, s_state in svc_map.items() if s_state in ("FAILED", "DEAD")]
        if observation is not None:
            if failed_svcs:
                crash_sup_evidence.append(
                    HostIncidentEvidenceRef(
                        evidence_id="ev-svc-failed",
                        source="host_observation",
                        resource_id=host.host_id,
                        summary=f"Observed service failure on host: {', '.join(failed_svcs)}",
                        timestamp=obs_time,
                        is_direct=True,
                    )
                )
                crash_status = HostIncidentHypothesisStatus.SUPPORTED
                crash_confidence = 0.85
            else:
                if svc_map:
                    crash_contra_evidence.append("All observed host services are running or active.")
                    crash_status = HostIncidentHypothesisStatus.REJECTED
                    crash_confidence = 0.1
                else:
                    crash_missing_evidence.append("No service states were reported in observation.")
        else:
            crash_missing_evidence.append("Host service observation is unavailable.")

        crash_signals = any(any(ind in text for ind in self._pattern_detector.CRASH_INDICATORS) for text in signal_corpus)

        if crash_signals:
            crash_sup_evidence.append(
                HostIncidentEvidenceRef(
                    evidence_id="ev-crash-signal",
                    source="host_observation",
                    resource_id=host.host_id,
                    summary="Application crash, panic, or core dump pattern detected in diagnostics.",
                    timestamp=datetime.now(timezone.utc),
                    is_direct=True,
                )
            )
            crash_confidence = min(0.95, crash_confidence + 0.15)
            if crash_status != HostIncidentHypothesisStatus.REJECTED:
                crash_status = HostIncidentHypothesisStatus.SUPPORTED

        hypotheses.append(
            HostIncidentHypothesis(
                hypothesis_id="hyp-crash",
                category=FaultCategory.APPLICATION_CRASH,
                title="Host Service / Workload Crash",
                explanation=f"One or more critical services on '{host.hostname}' terminated unexpectedly.",
                status=crash_status,
                confidence=crash_confidence,
                confidence_rationale="Evaluated against probed service lifecycle states and crash signatures.",
                supporting_evidence=crash_sup_evidence,
                contradicting_evidence=crash_contra_evidence,
                missing_evidence=crash_missing_evidence,
                dependency_paths=[],
                recommended_verification_steps=[
                    f"Inspect journalctl / systemd unit logs for failed services: {', '.join(failed_svcs) if failed_svcs else 'all services'}.",
                    "Verify process exit codes, coredumps, and restart backoffs.",
                ],
            )
        )

        # -------------------------------------------------------------------
        # Hypothesis 5: Upstream Dependency Failure
        # -------------------------------------------------------------------
        dep_sup_evidence: list[HostIncidentEvidenceRef] = []
        dep_contra_evidence: list[str] = []
        dep_missing_evidence: list[str] = []
        dep_status = HostIncidentHypothesisStatus.UNVERIFIED
        dep_confidence = 0.2
        dep_paths: list[list[str]] = []

        if dependency_impact is not None:
            if not dependency_impact.has_dependencies or not dependency_impact.topology_complete:
                dep_missing_evidence.append("Engineering context graph topology is partial or incomplete for this host.")

            if dependency_impact.dependency_paths:
                dep_paths = dependency_impact.dependency_paths

            # If downstream workloads are confirmed impacted or upstream nodes failed
            if dependency_impact.confirmed_impacts:
                dep_sup_evidence.append(
                    HostIncidentEvidenceRef(
                        evidence_id="ev-dep-impact",
                        source="context_graph",
                        resource_id=host.host_id,
                        summary=f"Confirmed blast-radius impact to downstream services: {', '.join(dependency_impact.confirmed_impacts[:3])}",
                        timestamp=datetime.now(timezone.utc),
                        is_direct=False,
                    )
                )
                dep_status = HostIncidentHypothesisStatus.SUPPORTED
                dep_confidence = 0.70
            elif not dependency_impact.has_dependencies:
                dep_contra_evidence.append("Host has no registered upstream dependencies in topology graph.")
                dep_status = HostIncidentHypothesisStatus.REJECTED
                dep_confidence = 0.05
        else:
            dep_missing_evidence.append("Context graph dependency topology traversal was not performed.")

        hypotheses.append(
            HostIncidentHypothesis(
                hypothesis_id="hyp-dependency",
                category=FaultCategory.DEPENDENCY_FAILURE,
                title="Upstream Dependency Failure or Cascading Blast Radius",
                explanation=f"Operational anomaly on '{host.hostname}' originates from or propagates to related topology nodes.",
                status=dep_status,
                confidence=dep_confidence,
                confidence_rationale="Evaluated against engineering context graph paths without inventing unmapped links.",
                supporting_evidence=dep_sup_evidence,
                contradicting_evidence=dep_contra_evidence,
                missing_evidence=dep_missing_evidence,
                dependency_paths=dep_paths,
                recommended_verification_steps=[
                    "Inspect health of upstream dependencies in engineering context graph.",
                    "Verify downstream service error budgets and circuit breaker statuses.",
                ],
            )
        )

        # Penalize confidence if observation snapshot is stale
        if is_stale:
            for h in hypotheses:
                if h.status in (HostIncidentHypothesisStatus.SUPPORTED, HostIncidentHypothesisStatus.CONFIRMED):
                    h.missing_evidence.append(f"Observation snapshot is stale ({round(obs_age, 1)}s old > 300s threshold).")
                    h.confidence = max(0.2, h.confidence - 0.20)
                    if h.status == HostIncidentHypothesisStatus.CONFIRMED:
                        h.status = HostIncidentHypothesisStatus.SUPPORTED

        return hypotheses

    def generate_recommendations(
        self,
        *,
        host: Host,
        hypotheses: list[HostIncidentHypothesis],
        dependency_impact: HostDependencyImpact | None,
        is_stale: bool,
        historical_incidents: list[HostHistoricalIncidentRef] | None,
    ) -> list[HostIncidentInvestigationStep]:
        """
        Generate governed advisory investigation and remediation steps.
        Includes required role, approval flag, and simulation flag.
        Never actuates direct infrastructure mutation.
        """
        recs: list[HostIncidentInvestigationStep] = []
        affected_deps = (
            dependency_impact.confirmed_impacts + dependency_impact.inferred_impacts
            if dependency_impact
            else []
        )

        # 1. Missing or Stale Telemetry Step
        if is_stale:
            recs.append(
                HostIncidentInvestigationStep(
                    step_id="rec-fresh-telemetry",
                    action_type="COLLECT_FRESH_TELEMETRY",
                    title=f"Collect fresh telemetry for host '{host.hostname}'",
                    description="Observation snapshot is stale (> 300s). Probe telemetry collector to establish current steady-state.",
                    triggering_evidence=["Telemetry snapshot exceeded maximum allowable staleness window."],
                    uncertainties=["Actual current CPU/memory/reachability state is unverified until probed."],
                    affected_resources=[host.host_id] + affected_deps[:3],
                    required_role="operator",
                    requires_approval=False,
                    requires_simulation=False,
                    is_governed_action=True,
                    governance_note="Read-only diagnostic telemetry collection.",
                )
            )

        # 2. Hypothesis-specific verification steps
        for hyp in hypotheses:
            if hyp.status in (HostIncidentHypothesisStatus.SUPPORTED, HostIncidentHypothesisStatus.CONFIRMED):
                recs.append(
                    HostIncidentInvestigationStep(
                        step_id=f"rec-verify-{hyp.hypothesis_id}",
                        action_type=f"VERIFY_{hyp.category.value if hasattr(hyp.category, 'value') else hyp.category}",
                        title=f"Investigate {hyp.title}",
                        description=f"Validate hypothesis: {hyp.explanation}",
                        triggering_evidence=[e.summary for e in hyp.supporting_evidence],
                        uncertainties=hyp.missing_evidence or ["Confirm root cause prior to remediation."],
                        affected_resources=[host.host_id],
                        required_role="operator",
                        requires_approval=True,
                        requires_simulation=True,
                        is_governed_action=True,
                        governance_note="Investigation is advisory. Any remediation requires separate approval and simulation.",
                    )
                )

        # 3. Dependency inspection step
        if dependency_impact and dependency_impact.has_dependencies and dependency_impact.confirmed_impacts:
            recs.append(
                HostIncidentInvestigationStep(
                    step_id="rec-inspect-deps",
                    action_type="INSPECT_DEPENDENCY_GRAPH",
                    title="Inspect downstream dependent workloads",
                    description=f"Verify health of confirmed downstream services: {', '.join(dependency_impact.confirmed_impacts[:3])}.",
                    triggering_evidence=[f"Context graph confirms {len(dependency_impact.confirmed_impacts)} downstream dependent workloads."],
                    uncertainties=["Transitive impact may be broader if topology is incomplete."],
                    affected_resources=dependency_impact.confirmed_impacts,
                    required_role="operator",
                    requires_approval=False,
                    requires_simulation=False,
                    is_governed_action=True,
                    governance_note="Read-only context graph dependency inspection.",
                )
            )

        # 4. Historical comparison step
        if historical_incidents:
            top_inc = historical_incidents[0]
            recs.append(
                HostIncidentInvestigationStep(
                    step_id="rec-compare-memory",
                    action_type="COMPARE_HISTORICAL_INCIDENT",
                    title=f"Compare with past tenant incident '{top_inc.incident_id}'",
                    description=f"Review post-incident learnings from past incident '{top_inc.title}' (similarity={top_inc.similarity_score:.2f}).",
                    triggering_evidence=[f"Tenant incident memory matched prior incident '{top_inc.incident_id}'."],
                    uncertainties=["Historical match is strictly non-causal advisory context and does not prove current root cause."],
                    affected_resources=[host.host_id],
                    required_role="viewer",
                    requires_approval=False,
                    requires_simulation=False,
                    is_governed_action=False,
                    governance_note="Informational organizational memory review.",
                )
            )

        # 5. Governed Remediation Planning (if hypothesis supported)
        supported_hyps = [h for h in hypotheses if h.status in (HostIncidentHypothesisStatus.SUPPORTED, HostIncidentHypothesisStatus.CONFIRMED)]
        if supported_hyps:
            top_h = max(supported_hyps, key=lambda h: h.confidence)
            recs.append(
                HostIncidentInvestigationStep(
                    step_id="rec-plan-remediation",
                    action_type="PREPARE_REMEDIATION_PLAN",
                    title=f"Prepare remediation plan for {top_h.title}",
                    description=f"Synthesize structured remediation intent for '{host.hostname}' and submit to RiskEngine and ApprovalService.",
                    triggering_evidence=[e.summary for e in top_h.supporting_evidence],
                    uncertainties=top_h.missing_evidence or ["Remediation plan requires formal simulation and multi-party approval before execution."],
                    affected_resources=[host.host_id] + affected_deps[:3],
                    required_role="operator",
                    requires_approval=True,
                    requires_simulation=True,
                    is_governed_action=True,
                    governance_note="Diagnosis is NOT execution authorization. Direct mutation without ApprovalService and SimulationService is forbidden.",
                )
            )

        return recs


class HostIncidentAnalysisService:
    """
    Coordinates tenant-isolated host incident correlation, root-cause hypothesis generation,
    and governed recommendations.
    """

    def __init__(
        self,
        *,
        host_repository: HostRepository,
        observation_service: HostObservationService,
        health_service: HostHealthAssessmentService,
        analysis_repository: HostIncidentAnalysisRepository,
        graph_repository: PostgresContextGraphRepository | None = None,
        memory_repository: PostgresIncidentMemoryRepository | None = None,
        engine: HostIncidentCorrelationEngine | None = None,
    ) -> None:
        self._host_repository = host_repository
        self._observation_service = observation_service
        self._health_service = health_service
        self._analysis_repository = analysis_repository
        self._graph_repository = graph_repository or PostgresContextGraphRepository()
        self._memory_repository = memory_repository or PostgresIncidentMemoryRepository()
        self._traversal = TopologyTraversal(self._graph_repository)
        self._engine = engine or HostIncidentCorrelationEngine()

    def _check_caller_role(self, caller_role: str, required_roles: Sequence[str] = ("viewer", "operator", "admin")) -> None:
        normalized = caller_role.lower().strip()
        if normalized not in required_roles:
            raise HostUnauthorizedError(f"Caller role '{caller_role}' is not authorized. Required: {required_roles}")

    # -----------------------------------------------------------------------
    # Correlation & Analysis Execution
    # -----------------------------------------------------------------------

    async def correlate_host_incident(
        self,
        *,
        tenant_id: str,
        host_id: str,
        caller_role: str = "operator",
        caller_id: str = "system",
        incident_id: str | None = None,
        force_refresh: bool = False,
        window_seconds: int = 3600,
        correlation_id: str | None = None,
    ) -> HostIncidentAnalysis:
        """
        Execute deterministic incident correlation for a host within tenant boundary.
        Idempotent: repeatedly observing the same evidence returns consistent analysis.
        """
        self._check_caller_role(caller_role, required_roles=("operator", "admin"))

        # 1. Authoritative tenant-scoped host lookup
        host = await _invoke_safe(self._host_repository.get, host_id, tenant_id=tenant_id)
        if host is None:
            raise HostNotFoundError(f"Host '{host_id}' not found for tenant '{tenant_id}'.")

        # 2. Retrieve or Probe Observation
        observation: HostObservation | None = None
        if not force_refresh:
            try:
                observation = self._observation_service.get_latest_observation(
                    tenant_id=tenant_id,
                    host_id=host_id,
                    caller_role=caller_role,
                )
            except Exception as e:
                logger.debug("Could not retrieve cached observation for %s: %s", host_id, e)

        if observation is None or force_refresh:
            try:
                observation = await self._observation_service.observe_host(
                    tenant_id=tenant_id,
                    host_id=host_id,
                    caller_role=caller_role,
                    caller_id=caller_id,
                    correlation_id=correlation_id,
                )
            except Exception as exc:
                logger.warning("Observation probe failed during correlation for %s: %s", host_id, exc)

        # 3. Retrieve or Execute Host Health Assessment
        health_assessment: HostHealthAssessment | None = None
        try:
            health_assessment = await self._health_service.get_latest_assessment(
                tenant_id=tenant_id,
                host_id=host_id,
                caller_role=caller_role,
            )
        except Exception as e:
            logger.debug("No previous assessment for %s: %s", host_id, e)

        if health_assessment is None or force_refresh:
            try:
                health_assessment = await self._health_service.assess_host_health(
                    tenant_id=tenant_id,
                    host_id=host_id,
                    caller_role=caller_role,
                    caller_id=caller_id,
                    force_refresh=force_refresh,
                    correlation_id=correlation_id,
                )
            except Exception as exc:
                logger.warning("Health assessment failed during correlation for %s: %s", host_id, exc)

        # 4. Context Graph Dependency Traversal
        dependency_impact = self._analyze_dependency_impact(tenant_id=tenant_id, host_id=host_id)

        # 5. Tenant-Scoped Historical Incident Memory Correlation (strictly non-causal)
        historical_incidents, active_incidents = self._correlate_incident_memory(
            tenant_id=tenant_id,
            host_id=host_id,
            hostname=host.hostname,
            window_seconds=window_seconds,
        )

        # 6. Build Timeline
        now = datetime.now(timezone.utc)
        window_start = now - timedelta(seconds=window_seconds)
        timeline = self._engine.build_timeline(
            host=host,
            observation=observation,
            health_assessment=health_assessment,
            incidents=active_incidents,
            window_start=window_start,
            window_end=now,
        )

        # 7. Formulate Competing Hypotheses
        hypotheses = self._engine.formulate_hypotheses(
            host=host,
            observation=observation,
            health_assessment=health_assessment,
            dependency_impact=dependency_impact,
            timeline=timeline,
            historical_incidents=historical_incidents,
        )

        # 8. Select Leading Hypothesis & Determine Overall Status
        supported_hyps = [
            h for h in hypotheses
            if h.status in (HostIncidentHypothesisStatus.SUPPORTED, HostIncidentHypothesisStatus.CONFIRMED)
        ]
        selected_hyp: HostIncidentHypothesis | None = None
        if supported_hyps:
            # Sort by confidence descending
            supported_hyps.sort(key=lambda h: h.confidence, reverse=True)
            selected_hyp = supported_hyps[0]

        if selected_hyp is not None:
            if selected_hyp.status == HostIncidentHypothesisStatus.CONFIRMED:
                status = HostIncidentAnalysisStatus.ROOT_CAUSE_IDENTIFIED
            else:
                status = HostIncidentAnalysisStatus.HYPOTHESIS_FORMULATED
            primary_category = selected_hyp.category
            confidence = selected_hyp.confidence
            confidence_rationale = selected_hyp.confidence_rationale
            summary = f"Identified primary hypothesis '{selected_hyp.title}' with confidence {confidence:.2f}: {selected_hyp.explanation}"
            severity = "high" if confidence >= 0.8 else "medium"
        else:
            status = HostIncidentAnalysisStatus.INCONCLUSIVE
            primary_category = FaultCategory.UNKNOWN
            confidence = 0.2
            confidence_rationale = "Available telemetry and topology evidence did not conclusively support any single fault category."
            summary = f"Incident analysis for host '{host.hostname}' is inconclusive; further telemetry observations are recommended."
            severity = "low"

        # 9. Governed Recommendations
        obs_age = (
            (now - _normalize_timestamp(observation.observed_at)).total_seconds()
            if observation
            else 999999.0
        )
        is_stale = obs_age > 300.0
        recommendations = self._engine.generate_recommendations(
            host=host,
            hypotheses=hypotheses,
            dependency_impact=dependency_impact,
            is_stale=is_stale,
            historical_incidents=historical_incidents,
        )

        # 10. Assemble Evidence References
        obs_refs: list[HostIncidentEvidenceRef] = []
        if observation is not None:
            obs_refs.append(
                HostIncidentEvidenceRef(
                    evidence_id=f"obs-ref-{host.host_id}",
                    source="host_observation",
                    resource_id=host.host_id,
                    summary=f"Observation probe reachability={observation.reachability}, status={observation.overall_status}",
                    timestamp=_normalize_timestamp(observation.observed_at),
                    is_direct=True,
                )
            )

        health_ids = [health_assessment.assessment_id] if health_assessment else []

        # 11. Affected Resources & Paths
        affected_resources = [host.host_id]
        dep_paths: list[list[str]] = []
        if dependency_impact:
            affected_resources.extend(dependency_impact.confirmed_impacts)
            dep_paths = dependency_impact.dependency_paths

        # Deterministic Analysis ID based on host, tenant, and recent evidence hash (idempotent deduplication)
        evidence_fingerprint = f"{tenant_id}:{host_id}:{status.value}:{primary_category.value}:{len(timeline)}"
        hash_suffix = hashlib.sha256(evidence_fingerprint.encode()).hexdigest()[:8]
        analysis_id = f"hia-{host_id[:8]}-{hash_suffix}"

        analysis = HostIncidentAnalysis(
            analysis_id=analysis_id,
            tenant_id=tenant_id,
            host_id=host_id,
            incident_id=incident_id,
            hostname=host.hostname,
            environment=host.environment,
            status=status,
            primary_category=primary_category,
            confidence=confidence,
            severity=severity,
            summary=summary,
            confidence_rationale=confidence_rationale,
            timeline=timeline,
            hypotheses=hypotheses,
            selected_hypothesis=selected_hyp,
            affected_resources=list(dict.fromkeys(affected_resources)),
            dependency_paths=dep_paths,
            dependency_impact=dependency_impact,
            observation_refs=obs_refs,
            health_assessment_ids=health_ids,
            historical_incidents=historical_incidents or [],
            recommended_actions=recommendations,
            is_simulated=getattr(host, "is_simulated", False) or (observation.is_simulated if observation else False),
            analyzed_at=now,
            created_at=now,
            updated_at=now,
        )

        # 12. Persist Analysis Record
        await self._analysis_repository.save_analysis(analysis)
        return analysis

    # -----------------------------------------------------------------------
    # Query Endpoints
    # -----------------------------------------------------------------------

    async def get_analysis(
        self,
        tenant_id: str,
        analysis_id: str,
        *,
        caller_role: str = "viewer",
    ) -> HostIncidentAnalysis | None:
        """Retrieve an analysis by ID strictly scoped to tenant."""
        self._check_caller_role(caller_role)
        return await self._analysis_repository.get_analysis(tenant_id, analysis_id)

    async def get_latest_analysis_for_host(
        self,
        tenant_id: str,
        host_id: str,
        *,
        caller_role: str = "viewer",
    ) -> HostIncidentAnalysis | None:
        """Retrieve the latest analysis for a host strictly scoped to tenant."""
        self._check_caller_role(caller_role)
        host = await _invoke_safe(self._host_repository.get, host_id, tenant_id=tenant_id)
        if host is None:
            raise HostNotFoundError(f"Host '{host_id}' not found for tenant '{tenant_id}'.")
        return await self._analysis_repository.get_latest_analysis_for_host(tenant_id, host_id)

    get_latest_analysis = get_latest_analysis_for_host

    async def list_analyses(
        self,
        tenant_id: str,
        *,
        host_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
        caller_role: str = "viewer",
    ) -> Sequence[HostIncidentAnalysis]:
        """List analyses for tenant in reverse chronological order."""
        self._check_caller_role(caller_role)
        return await self._analysis_repository.list_analyses(
            tenant_id,
            host_id=host_id,
            status=status,
            limit=limit,
        )

    # -----------------------------------------------------------------------
    # Internal Helpers
    # -----------------------------------------------------------------------

    def _analyze_dependency_impact(self, tenant_id: str, host_id: str) -> HostDependencyImpact:
        """Deterministic graph traversal to compute downstream dependent workloads."""
        try:
            host_node = self._graph_repository.get_node(tenant_id, host_id)
            if not host_node:
                host_node = self._graph_repository.get_node_by_external_id(
                    tenant_id, NodeType.INFRASTRUCTURE_RESOURCE, host_id
                )

            if not host_node:
                return HostDependencyImpact(
                    target_host_id=host_id,
                    has_dependencies=False,
                    topology_complete=False,
                    direct_dependents=[],
                    transitive_dependents=[],
                    dependency_paths=[],
                    confirmed_impacts=[],
                    inferred_impacts=[],
                    notes=f"Host '{host_id}' not found in topology graph; no dependencies inferred.",
                )

            downstream = self._traversal.get_downstream_dependents(
                tenant_id=tenant_id,
                node_id=host_node.node_id,
                max_depth=5,
            )

            direct: list[str] = []
            transitive: list[str] = []
            paths: list[list[str]] = []
            confirmed: list[str] = []
            inferred: list[str] = []

            for node, depth, rel in downstream:
                name = node.name or node.node_id
                if depth == 1:
                    direct.append(name)
                    confirmed.append(name)
                    paths.append([host_id, name])
                else:
                    transitive.append(name)
                    inferred.append(name)
                    paths.append([host_id, "...", name])

            return HostDependencyImpact(
                target_host_id=host_id,
                has_dependencies=bool(direct or transitive),
                topology_complete=True,
                direct_dependents=direct,
                transitive_dependents=transitive,
                dependency_paths=paths,
                confirmed_impacts=confirmed,
                inferred_impacts=inferred,
                notes=f"Found {len(direct)} direct and {len(transitive)} transitive dependent workloads.",
            )
        except Exception as e:
            logger.warning("Graph traversal error for host %s: %s", host_id, e)
            return HostDependencyImpact(
                target_host_id=host_id,
                has_dependencies=False,
                topology_complete=False,
                direct_dependents=[],
                transitive_dependents=[],
                dependency_paths=[],
                confirmed_impacts=[],
                inferred_impacts=[],
                notes="Graph traversal failed; topology considered incomplete.",
            )

    def _correlate_incident_memory(
        self,
        tenant_id: str,
        host_id: str,
        hostname: str,
        window_seconds: int = 3600,
    ) -> tuple[list[HostHistoricalIncidentRef], list[IncidentModel]]:
        """
        Query incident memory strictly within tenant boundary.
        Distinguishes active incidents within window from historical incidents.
        Historical matches NEVER establish root cause independently.
        """
        try:
            session = SessionLocal()
            try:
                # Active incidents within tenant boundary
                now = datetime.now(timezone.utc)
                window_start = now - timedelta(seconds=window_seconds)

                stmt = select(IncidentModel).where(
                    IncidentModel.tenant_id == tenant_id
                ).order_by(IncidentModel.started_at.desc()).limit(20)

                all_incidents = session.scalars(stmt).all()

                active_window_incidents: list[IncidentModel] = []
                historical_refs: list[HostHistoricalIncidentRef] = []

                for inc in all_incidents:
                    inc_start = _normalize_timestamp(inc.started_at)
                    if inc_start >= window_start:
                        active_window_incidents.append(inc)

                    # Compute non-causal relevance
                    relevance_score = 0.0
                    reasons: list[str] = []

                    title_lower = (inc.title or "").lower()
                    summary_lower = (inc.summary or "").lower()

                    if host_id.lower() in title_lower or host_id.lower() in summary_lower:
                        relevance_score += 0.5
                        reasons.append("Host ID mentioned in incident record")
                    if hostname.lower() in title_lower or hostname.lower() in summary_lower:
                        relevance_score += 0.3
                        reasons.append("Hostname mentioned in incident record")

                    if relevance_score > 0.0:
                        historical_refs.append(
                            HostHistoricalIncidentRef(
                                incident_id=inc.incident_id,
                                title=inc.title or "Untitled Incident",
                                similarity_score=min(1.0, relevance_score),
                                relevance_rationale="; ".join(reasons),
                                is_verified_root_cause=False,  # Critical safety invariant
                            )
                        )

                historical_refs.sort(key=lambda r: r.similarity_score, reverse=True)
                return historical_refs[:5], active_window_incidents
            finally:
                session.close()
        except Exception as e:
            logger.warning("Historical incident query failed for tenant %s: %s", tenant_id, e)
            return [], []
