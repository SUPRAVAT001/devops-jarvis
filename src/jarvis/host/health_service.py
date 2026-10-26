"""
Host Health Intelligence Assessment Service and Engine (M10.5).

Coordinates tenant-isolated host health assessments by integrating:
- Authoritative persistent inventory (version tracking, lifecycle state).
- Host telemetry observations (Prometheus / simulated providers, freshness bounds).
- Engineering context graph (dependency paths, confirmed vs inferred impact).
- Incident memory (historical non-causal correlation).
- Governed advisory recommendation generation.
- Persistent assessment storage.

Strictly read-only: does not trigger or execute infrastructure mutations.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import inspect
import logging
from typing import Any, Sequence
from uuid import uuid4

from sqlalchemy import or_, select

from jarvis.db.models import IncidentModel, PostIncidentLearningModel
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
    HostHealthRecommendation,
    HostHealthSignal,
    HostHistoricalIncidentRef,
    SignalStatus,
)
from jarvis.domain.host_observation import (
    HostObservation,
    HostReachability,
    ObservationErrorCategory,
    ObservationStatus,
    ObservedServiceState,
)
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.graph.topology import TopologyTraversal
from jarvis.host.health_repository import (
    HostHealthAssessmentRepository,
    PostgresHostHealthAssessmentRepository,
)
from jarvis.host.observation import HostObservationService
from jarvis.host.repository import HostRepository
from jarvis.host.resolver import HostResolutionRequest, HostResolver
from jarvis.memory.repository import PostgresIncidentMemoryRepository

logger = logging.getLogger("jarvis.host.health_service")


async def _invoke_safe(func: Any, *args: Any, **kwargs: Any) -> Any:
    """Helper to call functions that may be synchronous or asynchronous."""
    res = func(*args, **kwargs)
    if inspect.isawaitable(res):
        return await res
    return res


class HostHealthEngine:
    """
    Deterministic rule engine evaluating host telemetry, topology, and memory into an explainable assessment.
    """

    CPU_WARN_THRESHOLD = 85.0
    CPU_CRITICAL_THRESHOLD = 95.0
    MEMORY_WARN_THRESHOLD = 85.0
    MEMORY_CRITICAL_THRESHOLD = 95.0
    DISK_WARN_THRESHOLD = 85.0
    DISK_CRITICAL_THRESHOLD = 95.0

    def evaluate(
        self,
        *,
        host: Host,
        observation: HostObservation | None = None,
        provider_error: str | None = None,
        dependency_impact: HostDependencyImpact | None = None,
        historical_incidents: list[HostHistoricalIncidentRef] | None = None,
        max_age_seconds: int | None = None,
        assessment_id: str | None = None,
    ) -> HostHealthAssessment:
        """
        Synthesize deterministic health classification, signals, evidence, and recommendations.
        """
        assessed_at = datetime.now(timezone.utc)
        aid = assessment_id or f"hha-{uuid4().hex[:12]}"
        inventory_version = getattr(host, "inventory_version", None) or getattr(host, "version", 1) or 1
        signals: list[HostHealthSignal] = []
        evidence: list[str] = []
        limitations: list[str] = []
        raw_metrics: dict[str, Any] = {}
        provenance_dict: dict[str, Any] = {}
        confidence = 1.0

        # -------------------------------------------------------------------
        # 1. Check Authoritative Inventory Operational Status
        # -------------------------------------------------------------------
        is_disabled = not getattr(host, "enabled", True)
        is_decommissioned = host.lifecycle_status in (
            HostLifecycleStatus.DECOMMISSIONED,
            "DECOMMISSIONED",
            "decommissioned",
            HostLifecycleStatus.DRAINING,
            "DRAINING",
        )

        if is_disabled:
            signals.append(
                HostHealthSignal(
                    signal_name="inventory:enabled",
                    status=SignalStatus.WARN,
                    observed_value=False,
                    details="Host is marked disabled in authoritative inventory.",
                )
            )
            evidence.append("Host is marked disabled in authoritative inventory.")
            limitations.append("Host is administratively disabled.")

        if is_decommissioned:
            signals.append(
                HostHealthSignal(
                    signal_name="inventory:lifecycle_status",
                    status=SignalStatus.WARN,
                    observed_value=str(host.lifecycle_status),
                    details=f"Host lifecycle is '{host.lifecycle_status}'.",
                )
            )
            evidence.append(f"Host lifecycle is '{host.lifecycle_status}'.")
            limitations.append(f"Host lifecycle is {host.lifecycle_status}.")

        # -------------------------------------------------------------------
        # 2. Handle Missing Telemetry / Provider Outage
        # -------------------------------------------------------------------
        if observation is None:
            # Telemetry is completely missing or provider failed
            err_msg = provider_error or "Telemetry observation unavailable: host not probed or provider failed."
            signals.append(
                HostHealthSignal(
                    signal_name="telemetry:availability",
                    status=SignalStatus.CRITICAL if provider_error else SignalStatus.UNKNOWN,
                    observed_value="UNAVAILABLE",
                    details=err_msg,
                )
            )
            evidence.append(err_msg)
            limitations.append("Missing live telemetry; health cannot be inferred as healthy.")
            confidence = 0.0

            classification = HostHealthClassification.UNKNOWN
            freshness_status = "UNAVAILABLE"

            recs = self._generate_recommendations(
                host=host,
                classification=classification,
                signals=signals,
                evidence=evidence,
                dependency_impact=dependency_impact,
                is_disabled=is_disabled,
                is_decommissioned=is_decommissioned,
            )

            return HostHealthAssessment(
                assessment_id=aid,
                tenant_id=host.tenant_id,
                host_id=host.host_id,
                hostname=host.hostname,
                environment=host.environment,
                assessed_at=assessed_at,
                classification=classification,
                inventory_version=inventory_version,
                is_simulated=True,
                freshness_status=freshness_status,
                observation_provenance={"error": err_msg},
                health_signals=signals,
                evidence=evidence,
                confidence=confidence,
                limitations=limitations,
                dependency_impact=dependency_impact,
                historical_incidents=historical_incidents or [],
                recommendations=recs,
                raw_metrics={},
            )

        # -------------------------------------------------------------------
        # 3. Analyze Available Observation
        # -------------------------------------------------------------------
        is_simulated = getattr(observation, "is_simulated", True)
        if is_simulated:
            limitations.append("Observation data was collected from a simulated telemetry provider.")

        if hasattr(observation, "provenance") and observation.provenance:
            prov = observation.provenance
            provenance_dict = {
                "provider": getattr(prov, "provider", "unknown"),
                "source": getattr(prov, "source", "telemetry"),
                "collected_at": getattr(prov, "collected_at", observation.collected_at).isoformat(),
                "correlation_id": getattr(prov, "correlation_id", None),
            }

        # Check Freshness
        effective_stale_threshold = (
            max_age_seconds if max_age_seconds is not None else observation.stale_threshold_seconds
        )
        obs_age = (assessed_at - observation.collected_at).total_seconds()
        provenance_dict["age_seconds"] = round(obs_age, 2)
        provenance_dict["stale_threshold_seconds"] = effective_stale_threshold

        is_stale = (
            obs_age > effective_stale_threshold
            or observation.overall_status in (ObservationStatus.STALE, "STALE")
            or not observation.check_freshness(effective_stale_threshold)
        )
        freshness_status = "STALE" if is_stale else "FRESH"

        # Check Reachability
        reachability_status = SignalStatus.OK
        if observation.reachability in (HostReachability.UNREACHABLE, "UNREACHABLE"):
            reachability_status = SignalStatus.CRITICAL
            evidence.append("Host is reported UNREACHABLE by telemetry probe.")
        elif observation.reachability in (HostReachability.DEGRADED, "DEGRADED"):
            reachability_status = SignalStatus.WARN
            evidence.append("Host reachability is DEGRADED.")
        elif observation.reachability in (HostReachability.UNKNOWN, "UNKNOWN"):
            reachability_status = SignalStatus.UNKNOWN
            evidence.append("Host reachability is UNKNOWN.")

        signals.append(
            HostHealthSignal(
                signal_name="system:reachability",
                status=reachability_status,
                observed_value=str(observation.reachability),
                details=f"Transport reachability is {observation.reachability}.",
            )
        )

        # Check Supervisor Responsiveness
        hi = observation.health_indicators
        raw_metrics["supervisor_responsive"] = hi.supervisor_responsive
        raw_metrics["cpu_utilization_percent"] = hi.cpu_utilization_percent
        raw_metrics["memory_utilization_percent"] = hi.memory_utilization_percent
        raw_metrics["disk_utilization_percent"] = hi.disk_utilization_percent
        raw_metrics["load_average"] = hi.load_average

        has_contradictory_metric = False

        if not hi.supervisor_responsive:
            signals.append(
                HostHealthSignal(
                    signal_name="system:supervisor",
                    status=SignalStatus.CRITICAL,
                    observed_value=False,
                    details="Host supervisor daemon is unresponsive to health queries.",
                )
            )
            evidence.append("Host system supervisor is unresponsive.")
        else:
            signals.append(
                HostHealthSignal(
                    signal_name="system:supervisor",
                    status=SignalStatus.OK,
                    observed_value=True,
                    details="Host supervisor daemon is active and responsive.",
                )
            )

        # Check CPU
        if hi.cpu_utilization_percent is not None:
            cpu_val = hi.cpu_utilization_percent
            if cpu_val < 0.0 or cpu_val > 100.0:
                has_contradictory_metric = True
                signals.append(
                    HostHealthSignal(
                        signal_name="metric:cpu_utilization",
                        status=SignalStatus.UNKNOWN,
                        observed_value=cpu_val,
                        unit="%",
                        details=f"Invalid/contradictory CPU percentage observed: {cpu_val}%",
                    )
                )
                evidence.append(f"Contradictory CPU metric: {cpu_val}% outside [0, 100] bounds.")
            elif cpu_val >= self.CPU_CRITICAL_THRESHOLD:
                signals.append(
                    HostHealthSignal(
                        signal_name="metric:cpu_utilization",
                        status=SignalStatus.CRITICAL,
                        observed_value=cpu_val,
                        threshold=self.CPU_CRITICAL_THRESHOLD,
                        unit="%",
                        details=f"CPU utilization ({cpu_val}%) exceeds critical threshold ({self.CPU_CRITICAL_THRESHOLD}%).",
                    )
                )
                evidence.append(f"Critical CPU utilization: {cpu_val}%.")
            elif cpu_val >= self.CPU_WARN_THRESHOLD:
                signals.append(
                    HostHealthSignal(
                        signal_name="metric:cpu_utilization",
                        status=SignalStatus.WARN,
                        observed_value=cpu_val,
                        threshold=self.CPU_WARN_THRESHOLD,
                        unit="%",
                        details=f"CPU utilization ({cpu_val}%) exceeds warning threshold ({self.CPU_WARN_THRESHOLD}%).",
                    )
                )
                evidence.append(f"Elevated CPU utilization: {cpu_val}%.")
            else:
                signals.append(
                    HostHealthSignal(
                        signal_name="metric:cpu_utilization",
                        status=SignalStatus.OK,
                        observed_value=cpu_val,
                        threshold=self.CPU_WARN_THRESHOLD,
                        unit="%",
                        details=f"CPU utilization ({cpu_val}%) is within normal operational limits.",
                    )
                )
        else:
            signals.append(
                HostHealthSignal(
                    signal_name="metric:cpu_utilization",
                    status=SignalStatus.UNKNOWN,
                    observed_value=None,
                    details="CPU utilization was not reported by probe.",
                )
            )
            limitations.append("CPU metrics were not reported in observation.")

        # Check Memory
        if hi.memory_utilization_percent is not None:
            mem_val = hi.memory_utilization_percent
            if mem_val < 0.0 or mem_val > 100.0:
                has_contradictory_metric = True
                signals.append(
                    HostHealthSignal(
                        signal_name="metric:memory_utilization",
                        status=SignalStatus.UNKNOWN,
                        observed_value=mem_val,
                        unit="%",
                        details=f"Invalid/contradictory memory percentage observed: {mem_val}%",
                    )
                )
                evidence.append(f"Contradictory memory metric: {mem_val}% outside [0, 100] bounds.")
            elif mem_val >= self.MEMORY_CRITICAL_THRESHOLD:
                signals.append(
                    HostHealthSignal(
                        signal_name="metric:memory_utilization",
                        status=SignalStatus.CRITICAL,
                        observed_value=mem_val,
                        threshold=self.MEMORY_CRITICAL_THRESHOLD,
                        unit="%",
                        details=f"Memory utilization ({mem_val}%) exceeds critical threshold ({self.MEMORY_CRITICAL_THRESHOLD}%).",
                    )
                )
                evidence.append(f"Critical memory utilization: {mem_val}%.")
            elif mem_val >= self.MEMORY_WARN_THRESHOLD:
                signals.append(
                    HostHealthSignal(
                        signal_name="metric:memory_utilization",
                        status=SignalStatus.WARN,
                        observed_value=mem_val,
                        threshold=self.MEMORY_WARN_THRESHOLD,
                        unit="%",
                        details=f"Memory utilization ({mem_val}%) exceeds warning threshold ({self.MEMORY_WARN_THRESHOLD}%).",
                    )
                )
                evidence.append(f"Elevated memory utilization: {mem_val}%.")
            else:
                signals.append(
                    HostHealthSignal(
                        signal_name="metric:memory_utilization",
                        status=SignalStatus.OK,
                        observed_value=mem_val,
                        threshold=self.MEMORY_WARN_THRESHOLD,
                        unit="%",
                        details=f"Memory utilization ({mem_val}%) is within normal operational limits.",
                    )
                )
        else:
            signals.append(
                HostHealthSignal(
                    signal_name="metric:memory_utilization",
                    status=SignalStatus.UNKNOWN,
                    observed_value=None,
                    details="Memory utilization was not reported by probe.",
                )
            )
            limitations.append("Memory metrics were not reported in observation.")

        # Check Disk
        if hi.disk_utilization_percent is not None:
            disk_val = hi.disk_utilization_percent
            if disk_val < 0.0 or disk_val > 100.0:
                has_contradictory_metric = True
                signals.append(
                    HostHealthSignal(
                        signal_name="metric:disk_utilization",
                        status=SignalStatus.UNKNOWN,
                        observed_value=disk_val,
                        unit="%",
                        details=f"Invalid/contradictory disk percentage observed: {disk_val}%",
                    )
                )
            elif disk_val >= self.DISK_CRITICAL_THRESHOLD:
                signals.append(
                    HostHealthSignal(
                        signal_name="metric:disk_utilization",
                        status=SignalStatus.CRITICAL,
                        observed_value=disk_val,
                        threshold=self.DISK_CRITICAL_THRESHOLD,
                        unit="%",
                        details=f"Disk root utilization ({disk_val}%) exceeds critical threshold.",
                    )
                )
                evidence.append(f"Critical disk root utilization: {disk_val}%.")
            elif disk_val >= self.DISK_WARN_THRESHOLD:
                signals.append(
                    HostHealthSignal(
                        signal_name="metric:disk_utilization",
                        status=SignalStatus.WARN,
                        observed_value=disk_val,
                        threshold=self.DISK_WARN_THRESHOLD,
                        unit="%",
                        details=f"Disk root utilization ({disk_val}%) exceeds warning threshold.",
                    )
                )
                evidence.append(f"Elevated disk root utilization: {disk_val}%.")
            else:
                signals.append(
                    HostHealthSignal(
                        signal_name="metric:disk_utilization",
                        status=SignalStatus.OK,
                        observed_value=disk_val,
                        threshold=self.DISK_WARN_THRESHOLD,
                        unit="%",
                        details=f"Disk utilization ({disk_val}%) is normal.",
                    )
                )

        # Check Services
        failed_services: list[str] = []
        degraded_services: list[str] = []
        unknown_services: list[str] = []

        services_dict = observation.services or {}
        for s_name, s_obs in services_dict.items():
            state = getattr(s_obs, "state", "unknown")
            if hasattr(state, "value"):
                state = state.value
            state_str = str(state).lower()

            if state_str in ("failed", ObservedServiceState.FAILED):
                failed_services.append(s_name)
                signals.append(
                    HostHealthSignal(
                        signal_name=f"service:{s_name}",
                        status=SignalStatus.CRITICAL,
                        observed_value=state_str,
                        details=f"Service '{s_name}' is in FAILED state: {getattr(s_obs, 'message', '')}",
                    )
                )
                evidence.append(f"Service '{s_name}' is in FAILED state.")
            elif state_str in ("degraded", ObservedServiceState.DEGRADED, "inactive"):
                degraded_services.append(s_name)
                signals.append(
                    HostHealthSignal(
                        signal_name=f"service:{s_name}",
                        status=SignalStatus.WARN,
                        observed_value=state_str,
                        details=f"Service '{s_name}' state is '{state_str}'.",
                    )
                )
                evidence.append(f"Service '{s_name}' is '{state_str}'.")
            elif state_str in ("unknown", ObservedServiceState.UNKNOWN):
                unknown_services.append(s_name)
                signals.append(
                    HostHealthSignal(
                        signal_name=f"service:{s_name}",
                        status=SignalStatus.UNKNOWN,
                        observed_value=state_str,
                        details=f"Service '{s_name}' state could not be determined.",
                    )
                )
            else:
                signals.append(
                    HostHealthSignal(
                        signal_name=f"service:{s_name}",
                        status=SignalStatus.OK,
                        observed_value=state_str,
                        details=f"Service '{s_name}' is active.",
                    )
                )

        # Check Provider Diagnostic Errors
        if observation.error_category is not None:
            evidence.append(f"Probe diagnostic note: {observation.error_category} ({observation.error_message or ''})")

        # -------------------------------------------------------------------
        # 4. Synthesize Overall Classification Deterministically
        # -------------------------------------------------------------------
        has_critical_signal = any(s.status == SignalStatus.CRITICAL for s in signals)
        has_warn_signal = any(s.status == SignalStatus.WARN for s in signals)
        all_signals_unknown = all(s.status == SignalStatus.UNKNOWN for s in signals)

        if is_disabled or is_decommissioned:
            classification = HostHealthClassification.UNKNOWN
            confidence = 0.5
        elif is_stale:
            classification = HostHealthClassification.STALE
            evidence.append(f"Observation snapshot is stale ({round(obs_age, 1)}s old > {effective_stale_threshold}s threshold).")
            confidence = 0.6
        elif has_contradictory_metric or all_signals_unknown:
            classification = HostHealthClassification.UNKNOWN
            evidence.append("Contradictory or fully indeterminate telemetry signals observed.")
            confidence = 0.4
        elif has_critical_signal:
            classification = HostHealthClassification.UNHEALTHY
            confidence = 0.95
        elif has_warn_signal or observation.overall_status in (ObservationStatus.DEGRADED, ObservationStatus.PARTIAL):
            classification = HostHealthClassification.DEGRADED
            confidence = 0.90
        elif (
            observation.reachability == HostReachability.REACHABLE
            and hi.supervisor_responsive
            and not failed_services
            and not degraded_services
        ):
            classification = HostHealthClassification.HEALTHY
            evidence.append("All probed services and system health indicators are within acceptable limits.")
            confidence = 1.0
        else:
            classification = HostHealthClassification.UNKNOWN
            confidence = 0.5

        # -------------------------------------------------------------------
        # 5. Generate Recommendations
        # -------------------------------------------------------------------
        recs = self._generate_recommendations(
            host=host,
            classification=classification,
            signals=signals,
            evidence=evidence,
            dependency_impact=dependency_impact,
            is_disabled=is_disabled,
            is_decommissioned=is_decommissioned,
            obs_age=obs_age,
            threshold=effective_stale_threshold,
            failed_services=failed_services,
            degraded_services=degraded_services,
        )

        return HostHealthAssessment(
            assessment_id=aid,
            tenant_id=host.tenant_id,
            host_id=host.host_id,
            hostname=host.hostname,
            environment=host.environment,
            assessed_at=assessed_at,
            classification=classification,
            inventory_version=inventory_version,
            is_simulated=is_simulated,
            freshness_status=freshness_status,
            observation_provenance=provenance_dict,
            health_signals=signals,
            evidence=evidence,
            confidence=confidence,
            limitations=limitations,
            dependency_impact=dependency_impact,
            historical_incidents=historical_incidents or [],
            recommendations=recs,
            raw_metrics=raw_metrics,
        )

    def _generate_recommendations(
        self,
        *,
        host: Host,
        classification: HostHealthClassification,
        signals: list[HostHealthSignal],
        evidence: list[str],
        dependency_impact: HostDependencyImpact | None = None,
        is_disabled: bool = False,
        is_decommissioned: bool = False,
        obs_age: float = 0.0,
        threshold: int = 300,
        failed_services: list[str] | None = None,
        degraded_services: list[str] | None = None,
    ) -> list[HostHealthRecommendation]:
        recs: list[HostHealthRecommendation] = []
        dep_list = (
            dependency_impact.confirmed_impacts + dependency_impact.inferred_impacts
            if dependency_impact
            else []
        )

        if classification == HostHealthClassification.HEALTHY:
            recs.append(
                HostHealthRecommendation(
                    action_type="NO_ACTION_REQUIRED",
                    proposed_action=f"Maintain standard observation cadence for host '{host.host_id}'.",
                    triggering_evidence=["All system indicators, reachability, and services are healthy."],
                    affected_host=host.host_id,
                    affected_dependencies=[],
                    severity="LOW",
                    rationale="Host telemetry reflects healthy steady-state with no detected pressure or failures.",
                    confidence=1.0,
                    required_role="viewer",
                )
            )
            return recs

        if is_disabled or is_decommissioned:
            recs.append(
                HostHealthRecommendation(
                    action_type="REVIEW_HOST_INVENTORY_STATUS",
                    proposed_action=f"Verify administrative lifecycle status for host '{host.host_id}'.",
                    triggering_evidence=[
                        f"Host is marked disabled={is_disabled}, lifecycle={host.lifecycle_status} in inventory."
                    ],
                    affected_host=host.host_id,
                    affected_dependencies=dep_list,
                    severity="LOW",
                    rationale="Authoritative inventory marks host as disabled or non-active; telemetry is not considered operational.",
                    confidence=0.9,
                    required_role="operator",
                )
            )

        if classification == HostHealthClassification.STALE:
            recs.append(
                HostHealthRecommendation(
                    action_type="COLLECT_FRESH_TELEMETRY",
                    proposed_action=f"Trigger an on-demand telemetry probe on host '{host.host_id}'.",
                    triggering_evidence=[f"Telemetry snapshot is stale ({round(obs_age, 1)}s old > {threshold}s threshold)."],
                    affected_host=host.host_id,
                    affected_dependencies=dep_list,
                    severity="MEDIUM",
                    rationale="Telemetry exceeds maximum allowable staleness window; fresh observations are required to determine true steady-state.",
                    confidence=0.95,
                    requires_further_observation=True,
                    required_role="operator",
                )
            )

        if classification == HostHealthClassification.UNKNOWN and not (is_disabled or is_decommissioned):
            recs.append(
                HostHealthRecommendation(
                    action_type="INVESTIGATE_TELEMETRY_PROVIDER",
                    proposed_action=f"Inspect telemetry collector and connectivity for host '{host.host_id}'.",
                    triggering_evidence=evidence or ["Telemetry unavailable or indeterminate."],
                    affected_host=host.host_id,
                    affected_dependencies=dep_list,
                    severity="HIGH",
                    rationale="Telemetry collection failed or produced invalid signals; investigate collector health without assuming host state.",
                    confidence=0.85,
                    requires_further_observation=True,
                    required_role="operator",
                )
            )

        if classification == HostHealthClassification.UNHEALTHY:
            is_unreachable = any(
                s.signal_name == "system:reachability" and s.status == SignalStatus.CRITICAL
                for s in signals
            )
            if is_unreachable:
                recs.append(
                    HostHealthRecommendation(
                        action_type="VERIFY_HOST_REACHABILITY",
                        proposed_action=f"Inspect network routing, firewall rules, and management transport to '{host.hostname}'.",
                        triggering_evidence=["Host is reported UNREACHABLE."],
                        affected_host=host.host_id,
                        affected_dependencies=dep_list,
                        severity="CRITICAL",
                        rationale="Target host is unreachable over management transport. Downstream dependent services may fail.",
                        confidence=0.95,
                        requires_approval=True,
                        requires_further_observation=True,
                        required_role="operator",
                    )
                )

            if failed_services:
                recs.append(
                    HostHealthRecommendation(
                        action_type="INVESTIGATE_FAILED_SERVICE",
                        proposed_action=f"Inspect supervisor logs for failed service(s): {', '.join(failed_services)} on '{host.host_id}'.",
                        triggering_evidence=[f"Failed services: {', '.join(failed_services)}."],
                        affected_host=host.host_id,
                        affected_dependencies=dep_list,
                        severity="HIGH",
                        rationale="One or more critical system services have entered FAILED state.",
                        confidence=0.95,
                        requires_approval=True,
                        requires_simulation=True,
                        required_role="operator",
                    )
                )

        if classification == HostHealthClassification.DEGRADED:
            if degraded_services:
                recs.append(
                    HostHealthRecommendation(
                        action_type="INVESTIGATE_DEGRADED_SERVICE",
                        proposed_action=f"Inspect configuration and supervisor status for service(s): {', '.join(degraded_services)}.",
                        triggering_evidence=[f"Degraded services: {', '.join(degraded_services)}."],
                        affected_host=host.host_id,
                        affected_dependencies=dep_list,
                        severity="MEDIUM",
                        rationale="System services are reporting degraded or non-active states.",
                        confidence=0.90,
                        required_role="operator",
                    )
                )

            high_resource = [
                s.signal_name for s in signals
                if s.status in (SignalStatus.WARN, SignalStatus.CRITICAL) and s.signal_name.startswith("metric:")
            ]
            if high_resource:
                recs.append(
                    HostHealthRecommendation(
                        action_type="INVESTIGATE_RESOURCE_PRESSURE",
                        proposed_action=f"Inspect process resource consumption for {', '.join(high_resource)} on '{host.host_id}'.",
                        triggering_evidence=[f"Resource pressure observed on {', '.join(high_resource)}."],
                        affected_host=host.host_id,
                        affected_dependencies=dep_list,
                        severity="MEDIUM",
                        rationale="Observed system resource metrics exceed operational safety thresholds.",
                        confidence=0.90,
                        required_role="operator",
                    )
                )

        # If downstream dependents exist and host is unhealthy or degraded, add dependency health inspection
        if dep_list and classification in (HostHealthClassification.UNHEALTHY, HostHealthClassification.DEGRADED):
            recs.append(
                HostHealthRecommendation(
                    action_type="INSPECT_DEPENDENCY_HEALTH",
                    proposed_action=f"Inspect health and telemetry for {len(dep_list)} downstream dependent resource(s): {', '.join(dep_list[:5])}.",
                    triggering_evidence=[
                        f"Host '{host.host_id}' condition may propagate to downstream dependents: {', '.join(dep_list[:5])}."
                    ],
                    affected_host=host.host_id,
                    affected_dependencies=dep_list,
                    severity="HIGH" if classification == HostHealthClassification.UNHEALTHY else "MEDIUM",
                    rationale="Engineering context graph demonstrates structural dependency on this host.",
                    confidence=0.85,
                    required_role="operator",
                )
            )

        return recs


class HostHealthAssessmentService:
    """
    Orchestration service for host health assessments.
    Enforces tenant scoping, coordinates observation, topology impact, incident memory, and persistence.
    """

    ALLOWED_ROLES = ("viewer", "operator", "admin")

    def __init__(
        self,
        host_repository: HostRepository,
        observation_service: HostObservationService,
        assessment_repository: HostHealthAssessmentRepository | None = None,
        graph_repository: PostgresContextGraphRepository | None = None,
        incident_memory_repository: PostgresIncidentMemoryRepository | None = None,
    ) -> None:
        self._host_repository = host_repository
        self._observation_service = observation_service
        self._assessment_repository = assessment_repository or PostgresHostHealthAssessmentRepository()
        self._graph_repository = graph_repository or PostgresContextGraphRepository()
        self._traversal = TopologyTraversal(self._graph_repository)
        self._incident_memory_repository = incident_memory_repository or PostgresIncidentMemoryRepository()
        self._engine = HostHealthEngine()

    def _check_caller_role(self, caller_role: str) -> None:
        norm = (caller_role or "").strip().lower()
        if norm not in self.ALLOWED_ROLES:
            raise HostUnauthorizedError(f"Role '{caller_role}' is not authorized to access host health assessments.")

    # -----------------------------------------------------------------------
    # Assessment Execution
    # -----------------------------------------------------------------------

    async def assess_host_health(
        self,
        *,
        tenant_id: str,
        host_id: str,
        caller_role: str = "operator",
        caller_id: str = "system",
        force_refresh: bool = False,
        max_age_seconds: int | None = None,
        correlation_id: str | None = None,
    ) -> HostHealthAssessment:
        """
        Evaluate host health against persistent inventory, fresh or cached observations,
        graph dependency blast radius, and historical incident memory.
        """
        self._check_caller_role(caller_role)

        # 1. Authoritative tenant-scoped host lookup
        host = await _invoke_safe(self._host_repository.get, host_id, tenant_id=tenant_id)
        if host is None:
            raise HostNotFoundError(f"Host '{host_id}' not found for tenant '{tenant_id}'.")

        # 2. Retrieve or Probe Observation
        observation: HostObservation | None = None
        provider_error: str | None = None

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
                logger.warning("Observation probe failed for host %s: %s", host_id, exc)
                provider_error = f"Observation probe failed: {exc}"

        # 3. Analyze Dependency Impact from Context Graph
        dependency_impact = self._analyze_dependency_impact(tenant_id=tenant_id, host_id=host_id)

        # 4. Correlate Historical Incidents (strictly non-causal, tenant-scoped)
        historical_incidents = self._correlate_historical_incidents(
            tenant_id=tenant_id,
            host_id=host_id,
            hostname=host.hostname,
        )

        # 5. Evaluate through Deterministic Engine
        assessment = self._engine.evaluate(
            host=host,
            observation=observation,
            provider_error=provider_error,
            dependency_impact=dependency_impact,
            historical_incidents=historical_incidents,
            max_age_seconds=max_age_seconds,
        )

        # 6. Persist Assessment Record
        await self._assessment_repository.save_assessment(assessment)
        return assessment

    # -----------------------------------------------------------------------
    # Query Endpoints
    # -----------------------------------------------------------------------

    async def get_assessment(
        self,
        tenant_id: str,
        assessment_id: str,
        *,
        caller_role: str = "viewer",
    ) -> HostHealthAssessment | None:
        """Retrieve an assessment by ID strictly scoped to tenant."""
        self._check_caller_role(caller_role)
        return await self._assessment_repository.get_assessment(tenant_id, assessment_id)

    async def get_latest_assessment(
        self,
        tenant_id: str,
        host_id: str,
        *,
        caller_role: str = "viewer",
    ) -> HostHealthAssessment | None:
        """Retrieve the latest assessment for a given host strictly scoped to tenant."""
        self._check_caller_role(caller_role)
        # Validate host exists for tenant
        host = await _invoke_safe(self._host_repository.get, host_id, tenant_id=tenant_id)
        if host is None:
            raise HostNotFoundError(f"Host '{host_id}' not found for tenant '{tenant_id}'.")
        return await self._assessment_repository.get_latest_assessment_for_host(tenant_id, host_id)

    async def list_assessments(
        self,
        tenant_id: str,
        *,
        host_id: str | None = None,
        classification: str | None = None,
        limit: int = 50,
        caller_role: str = "viewer",
    ) -> Sequence[HostHealthAssessment]:
        """List assessments for tenant in reverse chronological order."""
        self._check_caller_role(caller_role)
        return await self._assessment_repository.list_assessments(
            tenant_id,
            host_id=host_id,
            classification=classification,
            limit=limit,
        )

    def get_dependency_impact(
        self,
        tenant_id: str,
        host_id: str,
        *,
        caller_role: str = "viewer",
    ) -> HostDependencyImpact:
        """Retrieve dependency blast-radius analysis for host."""
        self._check_caller_role(caller_role)
        return self._analyze_dependency_impact(tenant_id=tenant_id, host_id=host_id)

    # -----------------------------------------------------------------------
    # Internal Helpers
    # -----------------------------------------------------------------------

    def _analyze_dependency_impact(self, tenant_id: str, host_id: str) -> HostDependencyImpact:
        """Deterministic graph traversal to compute downstream dependent workloads."""
        try:
            # Check if host node exists in engineering context graph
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
                notes=f"Found {len(direct)} direct and {len(transitive)} transitive dependent resource(s).",
            )
        except Exception as e:
            logger.warning("Failed to analyze dependency impact for host %s: %s", host_id, e)
            return HostDependencyImpact(
                target_host_id=host_id,
                has_dependencies=False,
                topology_complete=False,
                notes=f"Dependency traversal error: {e}",
            )

    def _correlate_historical_incidents(
        self,
        tenant_id: str,
        host_id: str,
        hostname: str,
    ) -> list[HostHistoricalIncidentRef]:
        """
        Query historical incidents for tenant referencing this host or hostname.
        Strictly non-causal: establishes historical correlation only.
        """
        results: list[HostHistoricalIncidentRef] = []
        try:
            with SessionLocal() as session:
                # Query incidents for tenant
                stmt = (
                    select(IncidentModel)
                    .where(IncidentModel.tenant_id == tenant_id)
                    .order_by(IncidentModel.started_at.desc())
                    .limit(50)
                )
                models = session.scalars(stmt).all()

                for m in models:
                    aff = m.affected_resources or []
                    # Check if host_id or hostname is mentioned
                    matches_resource = any(
                        host_id.lower() in str(r).lower() or hostname.lower() in str(r).lower()
                        for r in aff
                    )
                    matches_title_or_summary = (
                        host_id.lower() in (m.title or "").lower()
                        or host_id.lower() in (m.summary or "").lower()
                    )

                    if matches_resource or matches_title_or_summary:
                        results.append(
                            HostHistoricalIncidentRef(
                                incident_id=m.incident_id,
                                title=m.title,
                                severity=m.severity,
                                status=m.status,
                                correlation_type="SAME_HOST_RESOURCE",
                                is_verified_root_cause=False,
                                explanation=(
                                    f"Historical incident {m.incident_id} affected resources matching '{host_id}'. "
                                    "Historical correlation only; not verified root cause."
                                ),
                                started_at=m.started_at,
                                resolved_at=m.resolved_at,
                            )
                        )
                    if len(results) >= 5:
                        break
        except Exception as e:
            logger.debug("Historical incident correlation query error: %s", e)

        return results
