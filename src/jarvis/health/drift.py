"""
M4 Phase 3 — Drift Detector.

Pure deterministic detection of divergence between desired-state (spec)
and observed-state (status) for Kubernetes workloads.

INVARIANTS:
- All comparisons are deterministic (no ML, no heuristics)
- Input comes from trusted K8s state snapshots
- No credentials, no kubeconfig, no exec/shell
- DriftFinding carries full explanation of what diverged and why
"""

from __future__ import annotations

import hashlib
import json
import logging
from typing import Any

from jarvis.domain.health import DriftFinding, DriftSeverity, HealthFindingKind

logger = logging.getLogger("jarvis.health.drift")

# Drift severity thresholds
_REPLICA_DRIFT_CRITICAL_RATIO = 0.5   # > 50% replica shortfall → CRITICAL
_REPLICA_DRIFT_HIGH_RATIO = 0.25       # > 25% → HIGH
_REPLICA_DRIFT_MEDIUM_RATIO = 0.0      # Any drift → at least MEDIUM


def _fingerprint(tenant_id: str, cluster_id: str, namespace: str, workload_name: str, field_path: str) -> str:
    """Deterministic deduplication fingerprint for a specific drift field."""
    raw = json.dumps(
        {
            "t": tenant_id,
            "c": cluster_id,
            "n": namespace,
            "w": workload_name,
            "f": field_path,
        },
        sort_keys=True,
    )
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


def _replica_drift_severity(desired: int, observed: int) -> DriftSeverity:
    """Deterministic severity for replica drift."""
    if desired == 0:
        return DriftSeverity.LOW
    shortfall_ratio = (desired - observed) / desired
    if shortfall_ratio > _REPLICA_DRIFT_CRITICAL_RATIO:
        return DriftSeverity.CRITICAL
    if shortfall_ratio > _REPLICA_DRIFT_HIGH_RATIO:
        return DriftSeverity.HIGH
    return DriftSeverity.MEDIUM


class DriftDetector:
    """
    Pure deterministic drift detector for Kubernetes workloads.

    Compares desired-state (spec) vs. observed-state (status/current)
    and produces DriftFinding instances for each detected divergence.
    """

    def detect_replica_drift(
        self,
        *,
        scan_id: str,
        tenant_id: str,
        cluster_id: str,
        namespace: str,
        workload_name: str,
        workload_kind: str = "Deployment",
        desired_replicas: int,
        observed_replicas: int,
    ) -> DriftFinding | None:
        """
        Detect replica count drift (desired spec != observed status).

        Returns a DriftFinding if drift is present, or None if aligned.
        """
        if desired_replicas == observed_replicas:
            return None

        severity = _replica_drift_severity(desired_replicas, observed_replicas)
        magnitude = (
            abs(desired_replicas - observed_replicas) / max(desired_replicas, 1)
        )
        explanation = (
            f"Workload {namespace}/{workload_name} has {observed_replicas} ready replicas "
            f"but the spec declares {desired_replicas}. "
            f"Shortfall: {desired_replicas - observed_replicas} replica(s) "
            f"({magnitude:.0%} of desired)."
        )
        return DriftFinding(
            scan_id=scan_id,
            tenant_id=tenant_id,
            cluster_id=cluster_id,
            namespace=namespace,
            workload_name=workload_name,
            workload_kind=workload_kind,
            drift_kind=HealthFindingKind.REPLICA_DRIFT,
            severity=severity,
            field_path="spec.replicas",
            desired_value=str(desired_replicas),
            observed_value=str(observed_replicas),
            drift_magnitude=round(magnitude, 4),
            explanation=explanation,
            fingerprint=_fingerprint(
                tenant_id, cluster_id, namespace, workload_name, "spec.replicas"
            ),
        )

    def detect_image_drift(
        self,
        *,
        scan_id: str,
        tenant_id: str,
        cluster_id: str,
        namespace: str,
        workload_name: str,
        workload_kind: str = "Deployment",
        container_name: str,
        desired_image: str,
        observed_image: str,
    ) -> DriftFinding | None:
        """
        Detect container image drift.

        Returns a DriftFinding if the running image differs from the desired image.
        Image comparison is case-sensitive and exact.
        """
        if desired_image == observed_image:
            return None

        field = f"spec.template.spec.containers[{container_name}].image"
        explanation = (
            f"Container '{container_name}' in {namespace}/{workload_name} "
            f"is running image '{observed_image}' but spec declares '{desired_image}'. "
            f"A rollout may be in progress or was interrupted."
        )
        return DriftFinding(
            scan_id=scan_id,
            tenant_id=tenant_id,
            cluster_id=cluster_id,
            namespace=namespace,
            workload_name=workload_name,
            workload_kind=workload_kind,
            drift_kind=HealthFindingKind.IMAGE_DRIFT,
            severity=DriftSeverity.HIGH,
            field_path=field,
            desired_value=desired_image,
            observed_value=observed_image,
            drift_magnitude=None,  # No numeric magnitude for image drift
            explanation=explanation,
            fingerprint=_fingerprint(
                tenant_id, cluster_id, namespace, workload_name, field
            ),
        )

    def detect_resource_limit_drift(
        self,
        *,
        scan_id: str,
        tenant_id: str,
        cluster_id: str,
        namespace: str,
        workload_name: str,
        workload_kind: str = "Deployment",
        container_name: str,
        resource_type: str,  # "cpu" or "memory"
        limit_type: str,     # "requests" or "limits"
        desired_value: str,
        observed_value: str,
    ) -> DriftFinding | None:
        """
        Detect drift in CPU/memory resource requests or limits.

        Comparison is string-exact (e.g. "500m" != "0.5").
        Callers should normalize values before passing.
        """
        if desired_value == observed_value:
            return None

        field = f"spec.template.spec.containers[{container_name}].resources.{limit_type}.{resource_type}"
        explanation = (
            f"Container '{container_name}' resource {limit_type}.{resource_type} in "
            f"{namespace}/{workload_name} is '{observed_value}' but spec declares '{desired_value}'."
        )
        return DriftFinding(
            scan_id=scan_id,
            tenant_id=tenant_id,
            cluster_id=cluster_id,
            namespace=namespace,
            workload_name=workload_name,
            workload_kind=workload_kind,
            drift_kind=HealthFindingKind.RESOURCE_LIMIT_DRIFT,
            severity=DriftSeverity.MEDIUM,
            field_path=field,
            desired_value=desired_value,
            observed_value=observed_value,
            drift_magnitude=None,
            explanation=explanation,
            fingerprint=_fingerprint(
                tenant_id, cluster_id, namespace, workload_name, field
            ),
        )

    def detect_label_config_drift(
        self,
        *,
        scan_id: str,
        tenant_id: str,
        cluster_id: str,
        namespace: str,
        workload_name: str,
        workload_kind: str = "Deployment",
        desired_labels: dict[str, str],
        observed_labels: dict[str, str],
    ) -> list[DriftFinding]:
        """
        Detect label/annotation configuration drift.

        Returns one DriftFinding per drifted label key.
        Only labels present in desired_labels are checked — extra observed labels
        are not considered drift (additive labels are acceptable).
        """
        findings: list[DriftFinding] = []
        for key, desired_val in desired_labels.items():
            observed_val = observed_labels.get(key)
            if observed_val == desired_val:
                continue
            field = f"metadata.labels[{key}]"
            explanation = (
                f"Label '{key}' in {namespace}/{workload_name} is "
                f"'{observed_val}' but spec declares '{desired_val}'."
            )
            findings.append(
                DriftFinding(
                    scan_id=scan_id,
                    tenant_id=tenant_id,
                    cluster_id=cluster_id,
                    namespace=namespace,
                    workload_name=workload_name,
                    workload_kind=workload_kind,
                    drift_kind=HealthFindingKind.CONFIG_DRIFT,
                    severity=DriftSeverity.LOW,
                    field_path=field,
                    desired_value=desired_val,
                    observed_value=str(observed_val),
                    drift_magnitude=None,
                    explanation=explanation,
                    fingerprint=_fingerprint(
                        tenant_id, cluster_id, namespace, workload_name, field
                    ),
                )
            )
        return findings
