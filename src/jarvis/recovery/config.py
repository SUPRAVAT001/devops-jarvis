"""
Configuration for DevOps Jarvis Closed-Loop Self-Healing (M2 Phase 5).

Supports environment variable overrides for testing and production deployment.
"""

import os
from pydantic import BaseModel, Field


class RecoveryConfig(BaseModel):
    """Configuration settings governing recovery observation, flapping protection, and autonomous healing."""

    observation_window_seconds: int = Field(
        default_factory=lambda: int(os.environ.get("JARVIS_RECOVERY_OBSERVATION_WINDOW_SECONDS", "300")),
        ge=1,
        description="Duration in seconds of the post-remediation observation window.",
    )
    max_remediation_attempts: int = Field(
        default_factory=lambda: int(os.environ.get("JARVIS_MAX_REMEDIATION_ATTEMPTS", "3")),
        ge=1,
        description="Maximum permitted remediation attempts before an incident escalates.",
    )
    cooldown_seconds: int = Field(
        default_factory=lambda: int(os.environ.get("JARVIS_REMEDIATION_COOLDOWN_SECONDS", "60")),
        ge=0,
        description="Cooldown period in seconds between successive remediation attempts.",
    )
    autonomous_execution_enabled: bool = Field(
        default_factory=lambda: os.environ.get("JARVIS_AUTONOMOUS_SELF_HEALING_ENABLED", "true").lower() in ("true", "1", "yes"),
        description="Whether bounded autonomous self-healing is permitted for qualified low-risk proposals.",
    )


_default_config: RecoveryConfig | None = None


def get_recovery_config() -> RecoveryConfig:
    global _default_config
    if _default_config is None:
        _default_config = RecoveryConfig()
    return _default_config
