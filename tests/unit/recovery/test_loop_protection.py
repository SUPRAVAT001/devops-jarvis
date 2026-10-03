"""
Unit tests for RemediationLoopProtection (M2 Phase 5).

Verifies anti-flapping and bounded autonomous remediation:
1. Under max attempts -> permitted
2. Max attempts exhausted -> blocked, triggers escalation
3. Cooldown period active -> blocked until cooldown expires
4. Deterministic backoff calculation
"""

from datetime import datetime, timedelta, timezone
import pytest

from jarvis.domain.recovery import RecoveryObservation, RecoveryStatus
from jarvis.recovery.loop_protection import RemediationLoopProtection


@pytest.fixture
def base_observation():
    now = datetime.now(timezone.utc)
    return RecoveryObservation(
        observation_id="obs-loop-001",
        incident_id="inc-loop-001",
        tenant_id="tenant-alpha",
        proposal_id="prop-001",
        task_id="task-001",
        status=RecoveryStatus.OBSERVING,
        attempt_number=1,
        max_attempts=3,
        observation_window_seconds=300,
        cooldown_seconds=60,
        started_at=now,
        deadline=now + timedelta(seconds=300),
        recurrence_fingerprint="fingerprint-abc",
    )


def test_first_attempt_permitted(base_observation):
    """First attempt is permitted when within bounds."""
    protector = RemediationLoopProtection()
    allowed, reason = protector.can_attempt_remediation(base_observation)
    assert allowed is True
    assert "permitted" in reason.lower()


def test_max_attempts_exhausted_blocks_and_escalates(base_observation):
    """When attempt_number >= max_attempts, remediation is blocked and escalation required."""
    base_observation.attempt_number = 3
    base_observation.max_attempts = 3
    protector = RemediationLoopProtection()

    allowed, reason = protector.can_attempt_remediation(base_observation)

    assert allowed is False
    assert "maximum" in reason.lower() or "escalation" in reason.lower()


def test_cooldown_active_blocks_remediation(base_observation):
    """When cooldown_deadline is in the future, remediation is blocked."""
    now = datetime.now(timezone.utc)
    base_observation.attempt_number = 2
    base_observation.cooldown_deadline = now + timedelta(seconds=45)
    protector = RemediationLoopProtection()

    allowed, reason = protector.can_attempt_remediation(base_observation, current_time=now)

    assert allowed is False
    assert "cooldown active" in reason.lower()


def test_cooldown_expired_allows_remediation(base_observation):
    """When cooldown_deadline has passed, remediation is allowed."""
    now = datetime.now(timezone.utc)
    base_observation.attempt_number = 2
    base_observation.cooldown_deadline = now - timedelta(seconds=5)
    protector = RemediationLoopProtection()

    allowed, reason = protector.can_attempt_remediation(base_observation, current_time=now)

    assert allowed is True


def test_calculate_next_cooldown(base_observation):
    """Calculates backoff deadline for next attempt."""
    now = datetime.now(timezone.utc)
    protector = RemediationLoopProtection()

    deadline = protector.calculate_cooldown_deadline(base_observation, current_time=now)

    assert deadline > now
    expected = now + timedelta(seconds=base_observation.cooldown_seconds)
    assert abs((deadline - expected).total_seconds()) < 2.0
