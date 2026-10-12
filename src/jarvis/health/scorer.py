"""
M4 Phase 3 — Workload Health Scorer.

Pure deterministic computation of a composite health score for a single
Kubernetes workload based on its observed state.

INVARIANTS:
- Score is always in [0.0, 1.0]
- Score is deterministic given the same inputs
- No randomness, no ML, no LLM
- No credentials, no kubeconfig, no exec/shell
- Input comes from trusted K8s state snapshots (WorkloadSnapshot)
"""

from __future__ import annotations

import hashlib
import json
import logging
from typing import Any

from jarvis.domain.health import HealthFinding, HealthFindingKind, WorkloadHealthScore

logger = logging.getLogger("jarvis.health.scorer")

# ---------------------------------------------------------------------------
# Tunable scoring weights (deterministic, not learned)
# ---------------------------------------------------------------------------

_WEIGHT_AVAILABILITY = 0.45      # Ready vs desired replicas
_WEIGHT_CRASH_LOOPS = 0.25       # CrashLoopBackOff pods
_WEIGHT_OOM_KILLED = 0.15        # OOMKilled pods
_WEIGHT_PENDING = 0.10           # Stuck pending pods
_WEIGHT_RESTARTS = 0.05          # Restart surge

# Thresholds
_CRASH_LOOP_SEVERITY_THRESHOLD = 1       # >= 1 pod in CrashLoop → degraded
_OOM_KILLED_THRESHOLD = 1               # >= 1 OOMKill → degraded
_PENDING_STUCK_THRESHOLD = 1             # >= 1 pending → degraded
_RESTART_SURGE_THRESHOLD = 10           # >= 10 total restarts → warning
_LOW_AVAILABILITY_THRESHOLD = 0.5       # < 50% desired replicas ready → critical


def _compute_fingerprint(tenant_id: str, cluster_id: str, namespace: str, workload_name: str, kind: HealthFindingKind) -> str:
    """Deterministic fingerprint for deduplication."""
    raw = json.dumps(
        {
            "tenant_id": tenant_id,
            "cluster_id": cluster_id,
            "namespace": namespace,
            "workload_name": workload_name,
            "kind": str(kind),
        },
        sort_keys=True,
    )
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


class WorkloadHealthScorer:
    """
    Pure deterministic health scorer for Kubernetes workloads.

    Input: raw workload state snapshot (dict from trusted K8s adapters).
    Output: WorkloadHealthScore and list[HealthFinding].
    """

    def score(
        self,
        *,
        scan_id: str,
        tenant_id: str,
        cluster_id: str,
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
        extra_metadata: dict[str, Any] | None = None,
    ) -> tuple[WorkloadHealthScore, list[HealthFinding]]:
        """
        Compute a deterministic composite health score.

        Returns (score, findings) where findings is the list of HealthFindings
        that explain score penalties.
        """
        factors: list[str] = []
        findings: list[HealthFinding] = []
        score = 1.0

        # ----------------------------------------------------------------
        # 1. Availability penalty
        # ----------------------------------------------------------------
        if desired_replicas > 0:
            availability_ratio = ready_replicas / desired_replicas
        else:
            # No desired replicas → treat as fully available (scaled-to-zero intended)
            availability_ratio = 1.0

        if availability_ratio < 1.0:
            penalty = _WEIGHT_AVAILABILITY * (1.0 - availability_ratio)
            score -= penalty
            severity = "critical" if availability_ratio < _LOW_AVAILABILITY_THRESHOLD else "warning"
            factors.append(
                f"Only {ready_replicas}/{desired_replicas} replicas ready "
                f"({availability_ratio:.0%} availability)"
            )
            findings.append(
                HealthFinding(
                    scan_id=scan_id,
                    tenant_id=tenant_id,
                    cluster_id=cluster_id,
                    namespace=namespace,
                    workload_name=workload_name,
                    workload_kind=workload_kind,
                    kind=HealthFindingKind.WORKLOAD_DEGRADED if severity == "warning" else HealthFindingKind.WORKLOAD_UNAVAILABLE,
                    severity=severity,
                    title=f"Workload {workload_name} availability degraded",
                    description=(
                        f"{ready_replicas}/{desired_replicas} replicas ready "
                        f"({availability_ratio:.0%}). "
                        f"Available: {available_replicas}."
                    ),
                    observed_value=float(ready_replicas),
                    threshold_value=float(desired_replicas),
                    evidence={
                        "desired_replicas": desired_replicas,
                        "ready_replicas": ready_replicas,
                        "available_replicas": available_replicas,
                    },
                    fingerprint=_compute_fingerprint(
                        tenant_id, cluster_id, namespace, workload_name,
                        HealthFindingKind.WORKLOAD_DEGRADED,
                    ),
                )
            )

        # ----------------------------------------------------------------
        # 2. CrashLoopBackOff penalty
        # ----------------------------------------------------------------
        if crash_loop_pods >= _CRASH_LOOP_SEVERITY_THRESHOLD:
            penalty = _WEIGHT_CRASH_LOOPS * min(1.0, crash_loop_pods / max(desired_replicas, 1))
            score -= penalty
            factors.append(f"{crash_loop_pods} pod(s) in CrashLoopBackOff")
            findings.append(
                HealthFinding(
                    scan_id=scan_id,
                    tenant_id=tenant_id,
                    cluster_id=cluster_id,
                    namespace=namespace,
                    workload_name=workload_name,
                    workload_kind=workload_kind,
                    kind=HealthFindingKind.POD_CRASH_LOOP,
                    severity="error",
                    title=f"{crash_loop_pods} pod(s) in CrashLoopBackOff for {workload_name}",
                    description=(
                        f"{crash_loop_pods} out of {desired_replicas} pods are in "
                        f"CrashLoopBackOff state in {namespace}/{workload_name}."
                    ),
                    observed_value=float(crash_loop_pods),
                    threshold_value=float(_CRASH_LOOP_SEVERITY_THRESHOLD),
                    evidence={"crash_loop_pods": crash_loop_pods, "desired_replicas": desired_replicas},
                    fingerprint=_compute_fingerprint(
                        tenant_id, cluster_id, namespace, workload_name,
                        HealthFindingKind.POD_CRASH_LOOP,
                    ),
                )
            )

        # ----------------------------------------------------------------
        # 3. OOMKilled penalty
        # ----------------------------------------------------------------
        if oom_killed_pods >= _OOM_KILLED_THRESHOLD:
            penalty = _WEIGHT_OOM_KILLED * min(1.0, oom_killed_pods / max(desired_replicas, 1))
            score -= penalty
            factors.append(f"{oom_killed_pods} pod(s) OOMKilled")
            findings.append(
                HealthFinding(
                    scan_id=scan_id,
                    tenant_id=tenant_id,
                    cluster_id=cluster_id,
                    namespace=namespace,
                    workload_name=workload_name,
                    workload_kind=workload_kind,
                    kind=HealthFindingKind.POD_OOMKILLED,
                    severity="error",
                    title=f"{oom_killed_pods} pod(s) OOMKilled in {workload_name}",
                    description=(
                        f"{oom_killed_pods} pod(s) were OOMKilled in {namespace}/{workload_name}. "
                        f"Memory limits may be insufficient."
                    ),
                    observed_value=float(oom_killed_pods),
                    threshold_value=float(_OOM_KILLED_THRESHOLD),
                    evidence={"oom_killed_pods": oom_killed_pods},
                    fingerprint=_compute_fingerprint(
                        tenant_id, cluster_id, namespace, workload_name,
                        HealthFindingKind.POD_OOMKILLED,
                    ),
                )
            )

        # ----------------------------------------------------------------
        # 4. Stuck Pending pods
        # ----------------------------------------------------------------
        if pending_pods >= _PENDING_STUCK_THRESHOLD:
            penalty = _WEIGHT_PENDING * min(1.0, pending_pods / max(desired_replicas, 1))
            score -= penalty
            factors.append(f"{pending_pods} pod(s) stuck in Pending")
            findings.append(
                HealthFinding(
                    scan_id=scan_id,
                    tenant_id=tenant_id,
                    cluster_id=cluster_id,
                    namespace=namespace,
                    workload_name=workload_name,
                    workload_kind=workload_kind,
                    kind=HealthFindingKind.POD_PENDING_STUCK,
                    severity="warning",
                    title=f"{pending_pods} pod(s) stuck in Pending for {workload_name}",
                    description=(
                        f"{pending_pods} pod(s) in {namespace}/{workload_name} remain in "
                        f"Pending state. Possible scheduling constraint or resource shortage."
                    ),
                    observed_value=float(pending_pods),
                    threshold_value=float(_PENDING_STUCK_THRESHOLD),
                    evidence={"pending_pods": pending_pods},
                    fingerprint=_compute_fingerprint(
                        tenant_id, cluster_id, namespace, workload_name,
                        HealthFindingKind.POD_PENDING_STUCK,
                    ),
                )
            )

        # ----------------------------------------------------------------
        # 5. Restart surge
        # ----------------------------------------------------------------
        if total_restarts >= _RESTART_SURGE_THRESHOLD:
            penalty = _WEIGHT_RESTARTS * min(1.0, total_restarts / (_RESTART_SURGE_THRESHOLD * 10))
            score -= penalty
            factors.append(f"High restart count ({total_restarts} total)")
            findings.append(
                HealthFinding(
                    scan_id=scan_id,
                    tenant_id=tenant_id,
                    cluster_id=cluster_id,
                    namespace=namespace,
                    workload_name=workload_name,
                    workload_kind=workload_kind,
                    kind=HealthFindingKind.CONTAINER_RESTART_SURGE,
                    severity="warning",
                    title=f"Container restart surge in {workload_name} ({total_restarts} restarts)",
                    description=(
                        f"Total of {total_restarts} container restarts observed across all pods "
                        f"in {namespace}/{workload_name}. Threshold: {_RESTART_SURGE_THRESHOLD}."
                    ),
                    observed_value=float(total_restarts),
                    threshold_value=float(_RESTART_SURGE_THRESHOLD),
                    evidence={"total_restarts": total_restarts},
                    fingerprint=_compute_fingerprint(
                        tenant_id, cluster_id, namespace, workload_name,
                        HealthFindingKind.CONTAINER_RESTART_SURGE,
                    ),
                )
            )

        # Clamp score to [0.0, 1.0]
        score = max(0.0, min(1.0, score))

        health_score = WorkloadHealthScore(
            scan_id=scan_id,
            tenant_id=tenant_id,
            cluster_id=cluster_id,
            namespace=namespace,
            workload_name=workload_name,
            workload_kind=workload_kind,
            score=round(score, 4),
            desired_replicas=desired_replicas,
            ready_replicas=ready_replicas,
            available_replicas=available_replicas,
            crash_loop_pods=crash_loop_pods,
            oom_killed_pods=oom_killed_pods,
            pending_pods=pending_pods,
            total_restarts=total_restarts,
            contributing_factors=factors,
            metadata=extra_metadata or {},
        )

        return health_score, findings
