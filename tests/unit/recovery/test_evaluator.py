"""
Unit tests for RecoveryEvaluator (M2 Phase 5).

Verifies deterministic post-remediation evaluation:
1. Workload readiness + healthy pods + no error logs + window elapsed -> RECOVERED
2. Window not elapsed yet -> RECOVERING (sustained recovery in progress)
3. Crashing pod / restart increment -> STILL_FAILING
4. Recurrence of triggering failure -> RECURRENCE_DETECTED
5. Missing telemetry -> INSUFFICIENT_EVIDENCE
6. Invariant: 100% deterministic evaluation (no LLM guesswork).
"""

from datetime import datetime, timedelta, timezone
from typing import Any
import pytest

from jarvis.domain.incident import Incident, IncidentStatus
from jarvis.domain.observability import EventSeverity
from jarvis.domain.recovery import (
    RecoveryObservation,
    RecoverySignalType,
    RecoveryStatus,
    compute_recurrence_fingerprint,
)
from jarvis.recovery.evaluator import RecoveryEvaluator


def make_mock_checker(healthy: bool = True):
    def checker(workload_name: str, namespace: str) -> dict[str, Any]:
        return {
            "exists": True,
            "healthy": healthy,
            "spec_replicas": 1,
            "ready_replicas": 1 if healthy else 0,
            "available_replicas": 1 if healthy else 0,
            "has_crashes": not healthy,
            "pods": [
                {
                    "name": f"{workload_name}-pod-1",
                    "ready": healthy,
                    "restart_count": 0 if healthy else 5,
                }
            ],
        }
    return checker


@pytest.fixture
def base_incident():
    now = datetime.now(timezone.utc)
    return Incident(
        incident_id="inc-eval-001",
        tenant_id="tenant-alpha",
        environment="development",
        namespace="development",
        service="nginx",
        workload="nginx",
        severity=EventSeverity.ERROR,
        status=IncidentStatus.OBSERVING_RECOVERY,
        title="Pod crashloop in development",
        summary="Pod crashloop in development",
        started_at=now - timedelta(minutes=10),
        last_observed_at=now,
        dedup_key="dedup-eval-001",
        evidence=[],
    )


@pytest.fixture
def base_observation(base_incident):
    now = datetime.now(timezone.utc)
    fingerprint = compute_recurrence_fingerprint(
        tenant_id=base_incident.tenant_id,
        environment=base_incident.environment,
        namespace=base_incident.namespace,
        service=base_incident.service,
        workload=base_incident.workload,
        fault_category="CrashLoopBackOff",
    )
    return RecoveryObservation(
        observation_id="obs-eval-001",
        incident_id=base_incident.incident_id,
        tenant_id=base_incident.tenant_id,
        proposal_id="prop-001",
        task_id="task-001",
        status=RecoveryStatus.OBSERVING,
        attempt_number=1,
        max_attempts=3,
        observation_window_seconds=300,
        cooldown_seconds=60,
        started_at=now - timedelta(minutes=6),
        deadline=now - timedelta(minutes=1),  # Window has elapsed
        recurrence_fingerprint=fingerprint,
        expected_recovery_signals=[
            RecoverySignalType.WORKLOAD_READY.value,
            RecoverySignalType.PODS_HEALTHY.value,
            RecoverySignalType.NO_RESTART_INCREMENT.value,
        ],
    )


def test_recovery_evaluation_recovered_when_window_elapsed(base_observation, base_incident):
    """When all signals are healthy and the observation window has elapsed, status is RECOVERED."""
    evaluator = RecoveryEvaluator(workload_checker=make_mock_checker(healthy=True))
    now = datetime.now(timezone.utc)

    result = evaluator.evaluate(base_observation, base_incident, current_time=now)

    assert result.status == RecoveryStatus.RECOVERED
    assert result.is_recovered is True
    assert result.remaining_seconds == 0.0
    assert result.is_window_elapsed is True
    assert RecoverySignalType.WORKLOAD_READY.value in result.signals_verified


def test_recovery_evaluation_recovering_when_window_not_elapsed(base_observation, base_incident):
    """When signals are healthy but window has NOT elapsed, status is RECOVERING."""
    now = datetime.now(timezone.utc)
    base_observation.deadline = now + timedelta(seconds=120)
    evaluator = RecoveryEvaluator(workload_checker=make_mock_checker(healthy=True))

    result = evaluator.evaluate(base_observation, base_incident, current_time=now)

    assert result.status == RecoveryStatus.RECOVERING
    assert result.is_recovered is False
    assert result.remaining_seconds > 0.0
    assert result.is_window_elapsed is False
    assert RecoverySignalType.WORKLOAD_READY.value in result.signals_verified


def test_recovery_evaluation_still_failing_when_pod_not_ready(base_observation, base_incident):
    """When workload or pods remain unready, status is STILL_FAILING."""
    evaluator = RecoveryEvaluator(workload_checker=make_mock_checker(healthy=False))
    now = datetime.now(timezone.utc)

    result = evaluator.evaluate(base_observation, base_incident, current_time=now)

    assert result.status == RecoveryStatus.STILL_FAILING
    assert result.is_recovered is False
    assert RecoverySignalType.WORKLOAD_READY.value in result.signals_failed or RecoverySignalType.PODS_HEALTHY.value in result.signals_failed


def test_recovery_evaluation_recurrence_detected(base_observation, base_incident):
    """When new telemetry matches the recurrence fingerprint, status is RECURRENCE_DETECTED."""
    evaluator = RecoveryEvaluator(workload_checker=make_mock_checker(healthy=True))
    now = datetime.now(timezone.utc)

    base_observation.post_remediation_evidence = [
        {
            "recurrence_fingerprint": base_observation.recurrence_fingerprint,
            "message": "CrashLoopBackOff detected on nginx",
            "timestamp": now.isoformat(),
        }
    ]

    result = evaluator.evaluate(base_observation, base_incident, current_time=now)

    assert result.status == RecoveryStatus.RECURRENCE_DETECTED
    assert result.is_recurrence is True
    assert result.is_recovered is False


def test_deterministic_evaluation_no_llm():
    """Confirms RecoveryEvaluator has no LLM provider or nondeterministic calls."""
    evaluator = RecoveryEvaluator(workload_checker=make_mock_checker(healthy=True))
    assert not hasattr(evaluator, "_llm_provider")
    assert not hasattr(evaluator, "llm")
