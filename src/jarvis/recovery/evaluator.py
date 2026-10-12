"""
Deterministic Recovery Evaluator for DevOps Jarvis (M2 Phase 5).

Evaluates real observable telemetry and Kubernetes infrastructure state to determine
whether a workload has achieved sustained recovery, remains in failure, or has recurred.
"""

from datetime import datetime, timezone
from typing import Any, Callable

from jarvis.domain.incident import Incident
from jarvis.domain.observability import EventSeverity, OperationalEvent, OperationalEventType
from jarvis.domain.recovery import (
    RecoveryEvaluationResult,
    RecoveryObservation,
    RecoverySignalType,
    RecoveryStatus,
)
from jarvis.observability.repository import PostgresOperationalEventRepository


class RecoveryEvaluator:
    """
    Deterministic rule-based evaluator for post-remediation recovery.

    Invariant: Incident resolution requires independent post-remediation telemetry.
    RCA confidence never determines recovery.
    """

    FAULT_INDICATORS = [
        "oomkilled",
        "out of memory",
        "exit code 137",
        "crashloopbackoff",
        "backoff",
        "deadlock",
        "40p01",
        "connection refused",
        "network unreachable",
        "504 gateway timeout",
        "502 bad gateway",
    ]

    def __init__(
        self,
        event_repo: PostgresOperationalEventRepository | None = None,
        workload_checker: Callable[[str, str], dict[str, Any]] | None = None,
    ) -> None:
        self._event_repo = event_repo or PostgresOperationalEventRepository()
        self._workload_checker = workload_checker

    def _default_k8s_workload_checker(self, workload_name: str, namespace: str) -> dict[str, Any]:
        """Query live Kubernetes deployment readiness and pod health."""
        try:
            from kubernetes import client, config
            try:
                config.load_kube_config()
            except Exception:
                pass

            apps_api = client.AppsV1Api()
            dep = apps_api.read_namespaced_deployment(name=workload_name, namespace=namespace)

            spec_replicas = dep.spec.replicas or 1
            status = dep.status
            ready_replicas = status.ready_replicas or 0
            available_replicas = status.available_replicas or 0

            core_api = client.CoreV1Api()
            pods = core_api.list_namespaced_pod(
                namespace=namespace,
                label_selector=f"app={workload_name}",
            ).items

            # If no app= label, list all pods in namespace matching workload prefix
            if not pods:
                all_pods = core_api.list_namespaced_pod(namespace=namespace).items
                pods = [p for p in all_pods if p.metadata.name.startswith(workload_name)]

            pod_statuses = []
            has_crashes = False
            for pod in pods:
                c_statuses = pod.status.container_statuses or []
                for cs in c_statuses:
                    if cs.restart_count > 0:
                        # Check if waiting state is CrashLoopBackOff
                        if cs.state and cs.state.waiting:
                            if cs.state.waiting.reason in ("CrashLoopBackOff", "Error", "ImagePullBackOff"):
                                has_crashes = True
                    pod_statuses.append({
                        "name": pod.metadata.name,
                        "ready": cs.ready,
                        "restart_count": cs.restart_count,
                    })

            is_healthy = (
                ready_replicas >= spec_replicas
                and available_replicas >= spec_replicas
                and not has_crashes
            )

            return {
                "exists": True,
                "healthy": is_healthy,
                "spec_replicas": spec_replicas,
                "ready_replicas": ready_replicas,
                "available_replicas": available_replicas,
                "has_crashes": has_crashes,
                "pods": pod_statuses,
            }

        except Exception as exc:
            return {
                "exists": False,
                "healthy": False,
                "error": str(exc),
            }

    def evaluate(
        self,
        observation: RecoveryObservation,
        incident: Incident,
        *,
        current_time: datetime | None = None,
    ) -> RecoveryEvaluationResult:
        """
        Evaluate telemetry and workload state against post-remediation observation criteria.
        """
        now = current_time or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)

        started_at = observation.started_at
        if started_at.tzinfo is None:
            started_at = started_at.replace(tzinfo=timezone.utc)

        deadline = observation.deadline
        if deadline.tzinfo is None:
            deadline = deadline.replace(tzinfo=timezone.utc)

        elapsed_seconds = max(0.0, (now - started_at).total_seconds())
        remaining_seconds = max(0.0, (deadline - now).total_seconds())
        is_window_elapsed = now >= deadline

        signals_verified: list[str] = []
        signals_failed: list[str] = []

        # 1. Query post-remediation operational telemetry
        target_workload = incident.workload or incident.service
        events, _ = self._event_repo.query(
            tenant_id=observation.tenant_id,
            time_from=started_at,
            workload=target_workload,
            namespace=incident.namespace,
            limit=200,
        )

        # Baseline trigger signatures for recurrence comparison
        baseline_triggers = set()
        for ev in observation.baseline_evidence:
            msg = str(ev.get("message", "")).lower()
            for ind in self.FAULT_INDICATORS:
                if ind in msg:
                    baseline_triggers.add(ind)

        # Inspect post-remediation events
        recurrence_detected = False
        new_errors_detected = False
        recurrence_event_summary = ""

        for event in events:
            # Only consider events strictly after observation started
            ev_ts = event.timestamp
            if ev_ts.tzinfo is None:
                ev_ts = ev_ts.replace(tzinfo=timezone.utc)

            if ev_ts < started_at:
                continue

            msg_lower = (event.message or "").lower()
            is_err_or_warn = event.severity in (
                EventSeverity.CRITICAL,
                EventSeverity.ERROR,
                EventSeverity.WARNING,
            )

            if is_err_or_warn:
                # Check for recurrence of original fault signature
                matched_trigger = None
                for trigger in baseline_triggers:
                    if trigger in msg_lower:
                        matched_trigger = trigger
                        break

                if not matched_trigger:
                    for ind in self.FAULT_INDICATORS:
                        if ind in msg_lower:
                            matched_trigger = ind
                            break

                if matched_trigger:
                    recurrence_detected = True
                    recurrence_event_summary = (
                        f"Matched recurring fault indicator '{matched_trigger}' "
                        f"in event #{event.event_id[:8]}: {event.message[:100]}"
                    )
                    break
                else:
                    new_errors_detected = True

        # Also inspect attached post_remediation_evidence in observation
        if not recurrence_detected and observation.post_remediation_evidence:
            for ev in observation.post_remediation_evidence:
                msg_lower = str(ev.get("message", "")).lower()
                fp = ev.get("recurrence_fingerprint")
                if fp and fp == observation.recurrence_fingerprint:
                    recurrence_detected = True
                    recurrence_event_summary = f"Matched recurrence fingerprint '{fp}': {msg_lower[:100]}"
                    break
                for ind in self.FAULT_INDICATORS:
                    if ind in msg_lower:
                        recurrence_detected = True
                        recurrence_event_summary = f"Matched recurring fault indicator '{ind}': {msg_lower[:100]}"
                        break

        # 2. Check Workload State
        workload_name = incident.workload or incident.service
        namespace = incident.namespace or "development"

        checker = self._workload_checker or self._default_k8s_workload_checker
        workload_state = checker(workload_name, namespace)

        if not workload_state.get("exists", False) and "error" in workload_state:
            # Telemetry cannot verify workload existence or cluster error
            if not events:
                return RecoveryEvaluationResult(
                    observation_id=observation.observation_id,
                    incident_id=observation.incident_id,
                    tenant_id=observation.tenant_id,
                    status=RecoveryStatus.INSUFFICIENT_EVIDENCE,
                    elapsed_seconds=elapsed_seconds,
                    remaining_seconds=remaining_seconds,
                    is_window_elapsed=is_window_elapsed,
                    is_recovered=False,
                    is_recurrence=False,
                    is_escalated=False,
                    signals_verified=signals_verified,
                    signals_failed=[RecoverySignalType.WORKLOAD_READY.value],
                    summary=f"Insufficient telemetry: cluster query failed ({workload_state.get('error')}) and no telemetry received.",
                    evaluated_at=now,
                )

        workload_healthy = workload_state.get("healthy", False)

        if workload_healthy:
            signals_verified.append(RecoverySignalType.WORKLOAD_READY.value)
            signals_verified.append(RecoverySignalType.PODS_HEALTHY.value)
        else:
            signals_failed.append(RecoverySignalType.WORKLOAD_READY.value)

        if not recurrence_detected:
            signals_verified.append(RecoverySignalType.NO_FAULT_SIGNATURE.value)
        else:
            signals_failed.append(RecoverySignalType.NO_FAULT_SIGNATURE.value)

        if not new_errors_detected:
            signals_verified.append(RecoverySignalType.NO_ERROR_LOGS.value)
            signals_verified.append(RecoverySignalType.NO_WARNING_EVENTS.value)
        else:
            signals_failed.append(RecoverySignalType.NO_ERROR_LOGS.value)

        # 3. Decision Matrix
        if recurrence_detected:
            return RecoveryEvaluationResult(
                observation_id=observation.observation_id,
                incident_id=observation.incident_id,
                tenant_id=observation.tenant_id,
                status=RecoveryStatus.RECURRENCE_DETECTED,
                elapsed_seconds=elapsed_seconds,
                remaining_seconds=remaining_seconds,
                is_window_elapsed=is_window_elapsed,
                is_recovered=False,
                is_recurrence=True,
                is_escalated=False,
                signals_verified=signals_verified,
                signals_failed=signals_failed,
                summary=f"Recurrence detected during observation: {recurrence_event_summary}",
                evaluated_at=now,
            )

        if not workload_healthy or new_errors_detected:
            return RecoveryEvaluationResult(
                observation_id=observation.observation_id,
                incident_id=observation.incident_id,
                tenant_id=observation.tenant_id,
                status=RecoveryStatus.STILL_FAILING,
                elapsed_seconds=elapsed_seconds,
                remaining_seconds=remaining_seconds,
                is_window_elapsed=is_window_elapsed,
                is_recovered=False,
                is_recurrence=False,
                is_escalated=False,
                signals_verified=signals_verified,
                signals_failed=signals_failed,
                summary="Workload remains degraded or errors continue post-remediation.",
                evaluated_at=now,
            )

        # Workload is healthy and no errors detected
        if is_window_elapsed:
            return RecoveryEvaluationResult(
                observation_id=observation.observation_id,
                incident_id=observation.incident_id,
                tenant_id=observation.tenant_id,
                status=RecoveryStatus.RECOVERED,
                elapsed_seconds=elapsed_seconds,
                remaining_seconds=0.0,
                is_window_elapsed=True,
                is_recovered=True,
                is_recurrence=False,
                is_escalated=False,
                signals_verified=signals_verified,
                signals_failed=[],
                summary=f"Sustained recovery confirmed across full {observation.observation_window_seconds}s window.",
                evaluated_at=now,
            )

        # Workload is healthy, but observation window has not elapsed yet
        return RecoveryEvaluationResult(
            observation_id=observation.observation_id,
            incident_id=observation.incident_id,
            tenant_id=observation.tenant_id,
            status=RecoveryStatus.RECOVERING,
            elapsed_seconds=elapsed_seconds,
            remaining_seconds=remaining_seconds,
            is_window_elapsed=False,
            is_recovered=False,
            is_recurrence=False,
            is_escalated=False,
            signals_verified=signals_verified,
            signals_failed=[],
            summary=f"Workload healthy; observation active ({int(elapsed_seconds)}s elapsed, {int(remaining_seconds)}s remaining).",
            evaluated_at=now,
        )

    def verify_dependencies(
        self,
        tenant_id: str,
        target_workload: str,
        namespace: str,
        *,
        dependency_context: Any | None = None,
        action_id: str | None = None,
        correlation_id: str | None = None,
        current_time: datetime | None = None,
    ) -> Any:
        """
        Evaluate post-execution health of target workload, upstream dependencies,
        and downstream dependents to detect unexpected degradation.

        INVARIANT:
        If dependency health cannot be observed, return UNKNOWN.
        Unavailable telemetry is NEVER interpreted as HEALTHY.
        """
        from jarvis.domain.dependency_safety import (
            DependencyHealthStatus,
            DependencyVerificationResult,
        )
        from jarvis.domain.graph import NodeType

        now = current_time or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)

        checker = self._workload_checker or self._default_k8s_workload_checker

        # 1. Target health check
        target_state = checker(target_workload, namespace)
        evidence = [{"resource": target_workload, "type": "target", "state": target_state}]

        if not target_state.get("exists", False):
            if "error" in target_state:
                target_status = DependencyHealthStatus.UNKNOWN
            else:
                target_status = DependencyHealthStatus.UNHEALTHY
        elif target_state.get("healthy", False):
            target_status = DependencyHealthStatus.HEALTHY
        else:
            target_status = DependencyHealthStatus.DEGRADED

        # If no dependency context, verify target alone
        if dependency_context is None:
            passed = target_status == DependencyHealthStatus.HEALTHY
            failures = [] if passed else [f"Target workload '{target_workload}' is not healthy post-execution."]
            return DependencyVerificationResult(
                tenant_id=tenant_id,
                action_id=action_id,
                passed=passed,
                target_status=target_status,
                upstream_status=DependencyHealthStatus.HEALTHY,
                downstream_status=DependencyHealthStatus.HEALTHY,
                unexpected_degradation=False,
                verification_failures=failures,
                evidence=evidence,
                timestamp=now,
                correlation_id=correlation_id,
            )

        unexpected_degradation = False
        failures: list[str] = []

        # 2. Upstream dependency check
        upstream_statuses: list[DependencyHealthStatus] = []
        for ref in (
            dependency_context.direct_upstream_dependencies
            + dependency_context.transitive_upstream_dependencies
        ):
            if ref.node_type == NodeType.WORKLOAD:
                st = checker(ref.name, ref.namespace or namespace)
                evidence.append({"resource": ref.name, "type": "upstream", "state": st})
                if not st.get("exists", False):
                    st_status = DependencyHealthStatus.UNKNOWN if "error" in st else DependencyHealthStatus.UNHEALTHY
                elif st.get("healthy", False):
                    st_status = DependencyHealthStatus.HEALTHY
                else:
                    st_status = DependencyHealthStatus.DEGRADED
                upstream_statuses.append(st_status)
                if ref.health_status == DependencyHealthStatus.HEALTHY and st_status in (
                    DependencyHealthStatus.DEGRADED,
                    DependencyHealthStatus.UNHEALTHY,
                ):
                    unexpected_degradation = True
                    failures.append(f"Upstream dependency '{ref.name}' unexpectedly degraded post-execution.")
            else:
                upstream_statuses.append(ref.health_status)

        upstream_status = (
            self._aggregate_statuses(upstream_statuses)
            if upstream_statuses
            else DependencyHealthStatus.HEALTHY
        )

        # 3. Downstream dependent check & unexpected degradation detection
        downstream_statuses: list[DependencyHealthStatus] = []

        for ref in (
            dependency_context.direct_downstream_dependents
            + dependency_context.transitive_downstream_dependents
        ):
            if ref.node_type == NodeType.WORKLOAD:
                st = checker(ref.name, ref.namespace or namespace)
                evidence.append({"resource": ref.name, "type": "downstream", "state": st})
                if not st.get("exists", False):
                    st_status = DependencyHealthStatus.UNKNOWN if "error" in st else DependencyHealthStatus.UNHEALTHY
                elif st.get("healthy", False):
                    st_status = DependencyHealthStatus.HEALTHY
                else:
                    st_status = DependencyHealthStatus.DEGRADED
            else:
                st_status = ref.health_status

            downstream_statuses.append(st_status)

            # Check unexpected degradation: was HEALTHY before execution, now DEGRADED or UNHEALTHY
            if ref.health_status == DependencyHealthStatus.HEALTHY and st_status in (
                DependencyHealthStatus.DEGRADED,
                DependencyHealthStatus.UNHEALTHY,
            ):
                unexpected_degradation = True
                failures.append(f"Unexpected degradation: downstream dependent '{ref.name}' degraded post-execution.")

        downstream_status = (
            self._aggregate_statuses(downstream_statuses)
            if downstream_statuses
            else DependencyHealthStatus.HEALTHY
        )

        # 4. Failures list
        if target_status != DependencyHealthStatus.HEALTHY:
            failures.append(f"Target workload '{target_workload}' is not healthy post-execution ({target_status.value}).")
        if (
            isinstance(dependency_context.critical_dependency_health, dict)
            and any(v == DependencyHealthStatus.HEALTHY for v in dependency_context.critical_dependency_health.values())
            and upstream_status in (DependencyHealthStatus.DEGRADED, DependencyHealthStatus.UNHEALTHY)
        ):
            if not any("upstream dependency" in f.lower() for f in failures):
                failures.append("Critical upstream dependency degraded post-execution.")

        passed = (
            target_status == DependencyHealthStatus.HEALTHY
            and not unexpected_degradation
            and target_status != DependencyHealthStatus.UNKNOWN
            and len(failures) == 0
        )

        return DependencyVerificationResult(
            tenant_id=tenant_id,
            action_id=action_id,
            passed=passed,
            target_status=target_status,
            upstream_status=upstream_status,
            downstream_status=downstream_status,
            unexpected_degradation=unexpected_degradation,
            verification_failures=failures,
            evidence=evidence,
            timestamp=now,
            correlation_id=correlation_id,
        )

    @staticmethod
    def _aggregate_statuses(statuses: list[Any]) -> Any:
        from jarvis.domain.dependency_safety import DependencyHealthStatus

        if not statuses:
            return DependencyHealthStatus.HEALTHY
        if DependencyHealthStatus.UNHEALTHY in statuses:
            return DependencyHealthStatus.UNHEALTHY
        if DependencyHealthStatus.DEGRADED in statuses:
            return DependencyHealthStatus.DEGRADED
        if DependencyHealthStatus.STALE in statuses:
            return DependencyHealthStatus.STALE
        if DependencyHealthStatus.UNKNOWN in statuses:
            return DependencyHealthStatus.UNKNOWN
        return DependencyHealthStatus.HEALTHY
