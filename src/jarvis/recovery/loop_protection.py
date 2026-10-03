"""
Flapping and Remediation Loop Protection for DevOps Jarvis (M2 Phase 5).

Prevents infinite remediation loops (failure -> fix -> failure -> fix) by enforcing
hard attempt limits, cooldown windows, and deterministic escalation triggers.
"""

from datetime import datetime, timedelta, timezone

from jarvis.domain.recovery import RecoveryObservation


class RemediationLoopProtection:
    """
    Enforces bounded remediation attempts and cooldown periods to prevent cluster flapping.

    Invariant: Jarvis must not enter an infinite remediation loop.
    Repeated failures must escalate to human operators.
    """

    def can_attempt_remediation(
        self,
        observation: RecoveryObservation,
        *,
        current_time: datetime | None = None,
    ) -> tuple[bool, str]:
        """
        Evaluate whether another remediation attempt is permitted under loop protection rules.

        Returns (is_permitted, rationale).
        """
        now = current_time or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)

        # 1. Hard Attempt Limit Check
        if observation.attempt_number >= observation.max_attempts:
            return (
                False,
                f"Maximum remediation attempts ({observation.max_attempts}) reached. "
                "Autonomous remediation halted to prevent infrastructure flapping; escalation required.",
            )

        # 2. Cooldown Window Check
        if observation.cooldown_deadline is not None:
            cooldown = observation.cooldown_deadline
            if cooldown.tzinfo is None:
                cooldown = cooldown.replace(tzinfo=timezone.utc)

            if now < cooldown:
                remaining_cooldown = int((cooldown - now).total_seconds())
                return (
                    False,
                    f"Remediation cooldown active ({remaining_cooldown}s remaining). "
                    "Subsequent attempts blocked until cooldown elapses.",
                )

        return (
            True,
            f"Remediation attempt {observation.attempt_number + 1} of {observation.max_attempts} "
            "is permitted under loop protection limits.",
        )

    def calculate_cooldown_deadline(
        self,
        observation: RecoveryObservation,
        *,
        current_time: datetime | None = None,
    ) -> datetime:
        """
        Compute the cooldown expiration timestamp for the current attempt.
        """
        now = current_time or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)

        return now + timedelta(seconds=observation.cooldown_seconds)
