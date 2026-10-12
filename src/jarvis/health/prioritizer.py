"""
M4 Phase 3 — Health Finding Prioritizer & Incident Candidate Evaluator.

Pure deterministic scoring and ranking of health findings and drift observations.
Determines priority scores (0.0 to 100.0) and evaluates whether a finding crosses
the deterministic threshold to become an INCIDENT_CANDIDATE.

INVARIANTS:
- No LLM ranking or heuristics.
- Incident candidate != confirmed incident.
- Preserves full auditability with transparent contributing reasons.
- Never executes or modifies any Kubernetes resources.
"""

from __future__ import annotations

import logging
from typing import Any

from jarvis.domain.health import HealthFinding, HealthFindingKind, IncidentCandidate

logger = logging.getLogger("jarvis.health.prioritizer")

# Threshold above which a finding is promoted to an INCIDENT_CANDIDATE
_INCIDENT_CANDIDATE_SCORE_THRESHOLD = 60.0

# Base score by severity
_SEVERITY_SCORES = {
    "critical": 40.0,
    "error": 25.0,
    "warning": 10.0,
    "info": 2.0,
    "debug": 0.0,
}

# Finding kind multipliers or bonus points
_KIND_WEIGHTS = {
    HealthFindingKind.WORKLOAD_UNAVAILABLE: 25.0,
    HealthFindingKind.POD_CRASH_LOOP: 20.0,
    HealthFindingKind.POD_OOMKILLED: 18.0,
    HealthFindingKind.NODE_NOT_READY: 25.0,
    HealthFindingKind.REPLICA_DRIFT: 15.0,
    HealthFindingKind.IMAGE_DRIFT: 12.0,
    HealthFindingKind.LOW_CAPACITY_HEADROOM: 15.0,
    HealthFindingKind.CPU_PRESSURE: 10.0,
    HealthFindingKind.MEMORY_PRESSURE: 12.0,
    HealthFindingKind.CONTAINER_RESTART_SURGE: 10.0,
    HealthFindingKind.WORKLOAD_DEGRADED: 15.0,
    HealthFindingKind.CONFIG_DRIFT: 5.0,
    HealthFindingKind.RESOURCE_LIMIT_DRIFT: 8.0,
    HealthFindingKind.ANOMALY_DETECTED: 10.0,
    HealthFindingKind.TREND_DEGRADATION: 12.0,
}


class HealthFindingPrioritizer:
    """
    Deterministic prioritizer for HealthFinding entities.

    Computes:
    - priority_score (0.0 - 100.0)
    - contributing_reasons (list of strings explaining the score)
    - is_incident_candidate (bool)
    - candidate_reason (str | None)
    """

    def evaluate(
        self,
        finding: HealthFinding,
        *,
        workload_health_score: float | None = None,
        desired_replicas: int = 1,
        is_cluster_wide: bool = False,
        recurrence_count: int = 0,
        historical_pattern: dict[str, Any] | None = None,
    ) -> tuple[float, list[str], bool, str | None]:
        """
        Evaluate finding priority and incident candidate eligibility.

        Returns:
            (priority_score, contributing_reasons, is_candidate, candidate_reason)
        """
        score = 0.0
        reasons: list[str] = []

        # 1. Base severity score
        sev = finding.severity.lower()
        base_sev = _SEVERITY_SCORES.get(sev, 5.0)
        score += base_sev
        reasons.append(f"Base severity '{sev}' contributed {base_sev:.1f} pts")

        # 2. Kind impact
        kind_bonus = _KIND_WEIGHTS.get(finding.kind, 5.0)
        score += kind_bonus
        reasons.append(f"Finding category '{finding.kind}' contributed {kind_bonus:.1f} pts")

        # 3. Workload health score impact
        if workload_health_score is not None:
            # Score penalty: 1.0 (healthy) -> 0 pts, 0.0 (failed) -> 20 pts
            degradation = max(0.0, 1.0 - workload_health_score)
            degrade_pts = degradation * 20.0
            if degrade_pts > 0:
                score += degrade_pts
                reasons.append(
                    f"Workload health degradation (score={workload_health_score:.2f}) "
                    f"contributed {degrade_pts:.1f} pts"
                )

        # 4. Blast radius
        if is_cluster_wide or finding.node_name:
            score += 15.0
            reasons.append("Cluster/node-wide scope blast radius contributed 15.0 pts")
        elif desired_replicas > 5:
            score += 10.0
            reasons.append(f"High-replica workload ({desired_replicas} replicas) blast radius contributed 10.0 pts")

        # 5. Recurrence
        if recurrence_count > 0:
            rec_pts = min(15.0, recurrence_count * 5.0)
            score += rec_pts
            reasons.append(f"Recurrence ({recurrence_count} prior occurrences) contributed {rec_pts:.1f} pts")

        # 6. Historical memory pattern bonus (advisory signal)
        if historical_pattern and historical_pattern.get("matched_incident_count", 0) > 0:
            count = historical_pattern["matched_incident_count"]
            hist_pts = min(10.0, count * 3.0)
            score += hist_pts
            reasons.append(f"Advisory historical pattern ({count} past incidents) contributed {hist_pts:.1f} pts")

        # Clamp score to [0.0, 100.0]
        final_score = round(min(100.0, max(0.0, score)), 2)

        # Evaluate incident candidate threshold
        is_candidate = False
        candidate_reason = None

        if sev == "critical":
            is_candidate = True
            candidate_reason = (
                f"Promoted to incident candidate: Critical severity finding "
                f"({finding.kind}) with priority score {final_score:.1f}/100."
            )
        elif final_score >= _INCIDENT_CANDIDATE_SCORE_THRESHOLD:
            is_candidate = True
            candidate_reason = (
                f"Promoted to incident candidate: Priority score {final_score:.1f} "
                f"exceeded threshold {_INCIDENT_CANDIDATE_SCORE_THRESHOLD:.1f}."
            )

        return final_score, reasons, is_candidate, candidate_reason

    def create_candidate(
        self,
        finding: HealthFinding,
        *,
        priority_score: float,
        contributing_reasons: list[str],
        candidate_reason: str,
        historical_pattern: dict[str, Any] | None = None,
    ) -> IncidentCandidate:
        """Create an IncidentCandidate domain entity for tracking."""
        recommended_sev = "critical" if finding.severity == "critical" else "error"
        return IncidentCandidate(
            finding_id=finding.finding_id,
            tenant_id=finding.tenant_id,
            cluster_id=finding.cluster_id,
            namespace=finding.namespace or "default",
            workload_name=finding.workload_name or "unknown",
            reason=candidate_reason,
            recommended_severity=recommended_sev,
            priority_score=priority_score,
            contributing_factors=contributing_reasons,
            historical_pattern_reference=historical_pattern,
            promoted=False,
        )
