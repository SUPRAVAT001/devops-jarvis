"""
M6 Phase 2 — Post-Change Telemetry Collector.

Collects and normalizes post-change infrastructure observations for defined
observation window horizons (5m, 15m, 60m).

SECURITY & ARCHITECTURAL INVARIANTS:
1. READ-ONLY OBSERVATION: Collects facts only; never initiates deployments, rollbacks, or mutations.
2. DETERMINISTIC NORMALIZATION: Converts observable state into typed ObservedWorkloadTelemetry.
3. TENANT ISOLATION: Strictly scoped by tenant_id across all data lookups and persistence.
4. UNKNOWN != SAFE & STALE != FRESH: Missing or stale telemetry is explicitly tagged.
5. NO CREDENTIALS: All sensitive headers, tokens, and credentials are scrubbed.
"""

from __future__ import annotations

from datetime import datetime, timezone
import logging
from typing import Any, Callable
from uuid import uuid4

from jarvis.domain.graph import BlastRadiusClassification, validate_image_digest
from jarvis.domain.learning import (
    M6_ADVISORY_DISCLAIMER,
    ObservationWindowHorizon,
    ObservedWorkloadTelemetry,
    PostChangeVerification,
)
from jarvis.domain.pre_change import PreChangeAssessment
from jarvis.health.repository import HealthIntelligenceRepository
from jarvis.learning.repository import PostgresPostChangeRepository
from jarvis.pre_change.repository import PostgresPreChangeRepository

logger = logging.getLogger("jarvis.learning.collector")

DEFAULT_FRESHNESS_THRESHOLD_SECONDS: float = 900.0  # 15 minutes


class CollectorError(Exception):
    """Base error for post-change telemetry collection."""


class AssessmentNotFoundError(CollectorError):
    """Raised when the specified PreChangeAssessment cannot be found."""


class TenantMismatchError(CollectorError):
    """Raised when an assessment belongs to a different tenant."""


class TelemetryCollectionError(CollectorError):
    """Raised when telemetry collection fails critically."""


def _ensure_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _normalize_digest(digest: str | None) -> str | None:
    """Normalize OCI image digest string (lower-cased sha256:hex)."""
    if not digest:
        return None
    d = digest.strip().lower()
    try:
        return validate_image_digest(d)
    except Exception:
        return d


class PostChangeTelemetryCollector:
    """
    Collects, normalizes, and correlates post-change infrastructure telemetry
    against a baseline PreChangeAssessment.
    """

    def __init__(
        self,
        post_change_repo: PostgresPostChangeRepository | None = None,
        pre_change_repo: PostgresPreChangeRepository | None = None,
        workload_checker: Callable[[str, str], dict[str, Any]] | None = None,
        health_repo: HealthIntelligenceRepository | None = None,
        freshness_threshold_seconds: float = DEFAULT_FRESHNESS_THRESHOLD_SECONDS,
    ) -> None:
        self._post_change_repo = post_change_repo or PostgresPostChangeRepository()
        self._pre_change_repo = pre_change_repo or PostgresPreChangeRepository()
        self._workload_checker = workload_checker
        self._health_repo = health_repo or HealthIntelligenceRepository()
        self._freshness_threshold_seconds = freshness_threshold_seconds

    # -----------------------------------------------------------------------
    # Workload Telemetry Collection & Normalization
    # -----------------------------------------------------------------------

    def collect_workload_telemetry(
        self,
        tenant_id: str,
        workload_name: str,
        namespace: str,
        environment: str,
        *,
        observed_at: datetime | None = None,
    ) -> ObservedWorkloadTelemetry:
        """
        Query available telemetry and infrastructure state for a workload
        and normalize into an ObservedWorkloadTelemetry model.
        """
        now = _ensure_utc(observed_at) or datetime.now(timezone.utc)

        if self._workload_checker is not None:
            try:
                raw = self._workload_checker(workload_name, namespace)
                return self._normalize_workload_checker_dict(
                    raw=raw,
                    workload_name=workload_name,
                    namespace=namespace,
                    environment=environment,
                    now=now,
                )
            except Exception as exc:
                logger.warning(
                    "Workload checker error for tenant=%s workload=%s: %s",
                    tenant_id,
                    workload_name,
                    exc,
                )
                return ObservedWorkloadTelemetry(
                    workload_name=workload_name,
                    namespace=namespace,
                    environment=environment,
                    is_healthy=False,
                    is_unknown=True,
                    is_stale=False,
                    telemetry_observed_at=now,
                )

        # Default fallback: inspect K8s via client if available
        return self._query_default_k8s_telemetry(
            workload_name=workload_name,
            namespace=namespace,
            environment=environment,
            now=now,
        )

    def _normalize_workload_checker_dict(
        self,
        raw: dict[str, Any],
        workload_name: str,
        namespace: str,
        environment: str,
        now: datetime,
    ) -> ObservedWorkloadTelemetry:
        """Normalize checker dictionary response into ObservedWorkloadTelemetry."""
        if not raw or not raw.get("exists", True):
            return ObservedWorkloadTelemetry(
                workload_name=workload_name,
                namespace=namespace,
                environment=environment,
                is_healthy=False,
                is_unknown=True,
                is_stale=False,
                telemetry_observed_at=now,
            )

        is_unknown = raw.get("is_unknown", False)
        is_stale = raw.get("is_stale", False)

        # Check timestamp freshness if provided
        raw_ts = raw.get("telemetry_observed_at")
        if raw_ts:
            ts_utc = _ensure_utc(raw_ts)
            if ts_utc and (now - ts_utc).total_seconds() > self._freshness_threshold_seconds:
                is_stale = True

        observed_digest = _normalize_digest(raw.get("container_image_digest"))

        # Derive crash loop count and restarts if pods list given
        crash_loops = raw.get("crash_loop_count", 0)
        restarts = raw.get("restart_count", 0)
        pods = raw.get("pods") or []
        if pods:
            restarts = sum(p.get("restart_count", 0) for p in pods)
            if raw.get("has_crashes"):
                crash_loops = max(crash_loops, sum(1 for p in pods if p.get("restart_count", 0) > 0 and not p.get("ready", True)))

        return ObservedWorkloadTelemetry(
            workload_name=workload_name,
            namespace=namespace,
            environment=environment,
            is_healthy=bool(raw.get("healthy", False)),
            observed_replicas=max(0, int(raw.get("spec_replicas", raw.get("observed_replicas", 0)))),
            ready_replicas=max(0, int(raw.get("ready_replicas", 0))),
            crash_loop_count=max(0, int(crash_loops)),
            restart_count=max(0, int(restarts)),
            container_image_digest=observed_digest,
            cpu_utilization_ratio=raw.get("cpu_utilization_ratio"),
            memory_utilization_ratio=raw.get("memory_utilization_ratio"),
            error_rate_5xx_percent=raw.get("error_rate_5xx_percent"),
            p95_latency_ms=raw.get("p95_latency_ms"),
            telemetry_observed_at=_ensure_utc(raw.get("telemetry_observed_at")) or now,
            is_stale=bool(is_stale),
            is_unknown=bool(is_unknown),
        )

    def _query_default_k8s_telemetry(
        self,
        workload_name: str,
        namespace: str,
        environment: str,
        now: datetime,
    ) -> ObservedWorkloadTelemetry:
        """Query read-only Kubernetes API for deployment status if available."""
        try:
            from kubernetes import client, config
            try:
                config.load_kube_config()
            except Exception:
                pass

            apps_api = client.AppsV1Api()
            dep = apps_api.read_namespaced_deployment(name=workload_name, namespace=namespace)

            spec_replicas = dep.spec.replicas or 0
            status = dep.status
            ready_replicas = status.ready_replicas or 0

            core_api = client.CoreV1Api()
            pods = core_api.list_namespaced_pod(
                namespace=namespace,
                label_selector=f"app={workload_name}",
            ).items

            if not pods:
                all_pods = core_api.list_namespaced_pod(namespace=namespace).items
                pods = [p for p in all_pods if p.metadata.name.startswith(workload_name)]

            restarts = 0
            crash_loops = 0
            digest = None

            for pod in pods:
                c_statuses = pod.status.container_statuses or []
                for cs in c_statuses:
                    restarts += cs.restart_count
                    if cs.state and cs.state.waiting:
                        if cs.state.waiting.reason in ("CrashLoopBackOff", "Error", "ImagePullBackOff"):
                            crash_loops += 1
                    if cs.image_id and "sha256:" in cs.image_id and not digest:
                        parts = cs.image_id.split("sha256:")
                        if len(parts) == 2:
                            digest = _normalize_digest(f"sha256:{parts[1][:64]}")

            is_healthy = (ready_replicas >= spec_replicas > 0) and (crash_loops == 0)

            return ObservedWorkloadTelemetry(
                workload_name=workload_name,
                namespace=namespace,
                environment=environment,
                is_healthy=is_healthy,
                observed_replicas=spec_replicas,
                ready_replicas=ready_replicas,
                crash_loop_count=crash_loops,
                restart_count=restarts,
                container_image_digest=digest,
                telemetry_observed_at=now,
                is_stale=False,
                is_unknown=False,
            )

        except Exception as exc:
            logger.debug(
                "Default k8s telemetry query failed for %s/%s: %s (falling back to unknown state)",
                namespace,
                workload_name,
                exc,
            )
            return ObservedWorkloadTelemetry(
                workload_name=workload_name,
                namespace=namespace,
                environment=environment,
                is_healthy=False,
                is_unknown=True,
                is_stale=False,
                telemetry_observed_at=now,
            )

    # -----------------------------------------------------------------------
    # Primary Horizon Collection Entrypoint
    # -----------------------------------------------------------------------

    def collect(
        self,
        tenant_id: str,
        assessment_id: str,
        horizon: ObservationWindowHorizon | str,
        *,
        deployment_execution_succeeded: bool | None = None,
        target_telemetry: ObservedWorkloadTelemetry | None = None,
        dependencies_telemetry: list[ObservedWorkloadTelemetry] | None = None,
        rollback_occurred: bool = False,
        persist: bool = True,
    ) -> PostChangeVerification:
        """
        Collect post-change telemetry for a specific horizon window, correlate against
        the PreChangeAssessment baseline, and optionally persist the resulting PostChangeVerification.
        """
        if not tenant_id or not tenant_id.strip():
            raise ValueError("tenant_id must not be empty")
        if not assessment_id or not assessment_id.strip():
            raise ValueError("assessment_id must not be empty")

        horizon_enum = (
            horizon
            if isinstance(horizon, ObservationWindowHorizon)
            else ObservationWindowHorizon(str(horizon))
        )

        assessment = self._pre_change_repo.get_assessment(tenant_id, assessment_id)
        if not assessment:
            raise AssessmentNotFoundError(
                f"PreChangeAssessment {assessment_id} not found for tenant {tenant_id}"
            )

        if assessment.tenant_id != tenant_id:
            raise TenantMismatchError(
                f"Assessment {assessment_id} belongs to tenant {assessment.tenant_id}, not {tenant_id}"
            )

        target_ns = assessment.target_namespace or "default"
        target_env = assessment.target_environment

        # 1. Resolve Target Telemetry
        resolved_target_telemetry: ObservedWorkloadTelemetry
        if target_telemetry is not None:
            resolved_target_telemetry = target_telemetry
        else:
            resolved_target_telemetry = self.collect_workload_telemetry(
                tenant_id=tenant_id,
                workload_name=assessment.workload_name,
                namespace=target_ns,
                environment=target_env,
            )

        # 2. Resolve Affected Dependencies Telemetry
        resolved_deps_telemetry: list[ObservedWorkloadTelemetry] = []
        if dependencies_telemetry is not None:
            resolved_deps_telemetry = dependencies_telemetry
        else:
            all_dep_names = set(
                assessment.predicted_impact.upstream_dependencies
                + assessment.predicted_impact.downstream_dependents
            )
            for dep_name in sorted(all_dep_names):
                dep_telemetry = self.collect_workload_telemetry(
                    tenant_id=tenant_id,
                    workload_name=dep_name,
                    namespace=target_ns,
                    environment=target_env,
                )
                resolved_deps_telemetry.append(dep_telemetry)

        # 3. Detect Discrepancies
        uncertainty_reasons: list[str] = []
        is_complete = True

        if resolved_target_telemetry.is_unknown:
            is_complete = False
            uncertainty_reasons.append(
                f"Target workload telemetry for '{assessment.workload_name}' is unknown/unavailable"
            )

        if resolved_target_telemetry.is_stale:
            is_complete = False
            uncertainty_reasons.append(
                f"Target workload telemetry for '{assessment.workload_name}' is stale"
            )

        # OCI Digest Divergence
        expected_digest = _normalize_digest(assessment.artifact_provenance.image_digest)
        observed_digest = _normalize_digest(resolved_target_telemetry.container_image_digest)
        digest_divergence = False
        if expected_digest and observed_digest:
            if expected_digest != observed_digest:
                digest_divergence = True
        elif not observed_digest and not resolved_target_telemetry.is_unknown:
            uncertainty_reasons.append("Container status image digest was unavailable from cluster")

        # Dependency degradation tracking
        unpredicted_dep_failures: list[str] = []
        unpredicted_downstream_degradations: list[str] = []
        upstream_set = set(assessment.predicted_impact.upstream_dependencies)
        downstream_set = set(assessment.predicted_impact.downstream_dependents)

        for dep_tel in resolved_deps_telemetry:
            if dep_tel.is_unknown or dep_tel.is_stale:
                is_complete = False
                uncertainty_reasons.append(
                    f"Dependency '{dep_tel.workload_name}' telemetry is incomplete or stale"
                )
                if dep_tel.is_unknown:
                    continue

            is_degraded = (
                not dep_tel.is_healthy
                or dep_tel.crash_loop_count > 0
                or (dep_tel.error_rate_5xx_percent is not None and dep_tel.error_rate_5xx_percent > 5.0)
            )

            if is_degraded:
                if dep_tel.workload_name in upstream_set:
                    unpredicted_dep_failures.append(dep_tel.workload_name)
                elif dep_tel.workload_name in downstream_set:
                    unpredicted_downstream_degradations.append(dep_tel.workload_name)
                else:
                    unpredicted_downstream_degradations.append(dep_tel.workload_name)

        # 4. Determine Observed Blast Radius
        observed_blast_radius = BlastRadiusClassification.ISOLATED
        if unpredicted_downstream_degradations or unpredicted_dep_failures:
            observed_blast_radius = BlastRadiusClassification.NAMESPACE
            # Check if any degraded dependency was in a different namespace or cluster
            for d in resolved_deps_telemetry:
                if d.workload_name in (unpredicted_dep_failures + unpredicted_downstream_degradations):
                    if d.namespace != target_ns:
                        observed_blast_radius = BlastRadiusClassification.CLUSTER
                        break
        elif not resolved_target_telemetry.is_healthy or rollback_occurred or resolved_target_telemetry.crash_loop_count > 0:
            observed_blast_radius = BlastRadiusClassification.ISOLATED

        # 5. Deployment Outcome Evaluation
        if deployment_execution_succeeded is not None:
            deployment_succeeded = deployment_execution_succeeded
        else:
            # Succeeded if target is healthy, 0 crash loops, and no rollback occurred
            deployment_succeeded = (
                resolved_target_telemetry.is_healthy
                and not rollback_occurred
                and resolved_target_telemetry.crash_loop_count == 0
            )

        verification = PostChangeVerification(
            verification_id=str(uuid4()),
            tenant_id=tenant_id,
            assessment_id=assessment_id,
            action_id=assessment.action_id or f"act-{uuid4().hex[:8]}",
            task_id=assessment.task_id or f"tsk-{uuid4().hex[:8]}",
            workload_name=assessment.workload_name,
            target_environment=target_env,
            horizon=horizon_enum,
            target_telemetry=resolved_target_telemetry,
            affected_dependencies_telemetry=resolved_deps_telemetry,
            observed_blast_radius=observed_blast_radius,
            digest_divergence_detected=digest_divergence,
            unpredicted_dependency_failures=unpredicted_dep_failures,
            unpredicted_downstream_degradations=unpredicted_downstream_degradations,
            unexpected_crashloops=resolved_target_telemetry.crash_loop_count,
            deployment_execution_succeeded=deployment_succeeded,
            rollback_occurred=rollback_occurred,
            is_telemetry_complete=is_complete,
            uncertainty_reasons=uncertainty_reasons,
            advisory_disclaimer=M6_ADVISORY_DISCLAIMER,
            evaluated_at=datetime.now(timezone.utc),
        )

        if persist:
            return self._post_change_repo.save_verification(verification)

        return verification

    collect_verification = collect
