"""
Remediation Package for DevOps Jarvis Milestone 2 (M2) Phase 4.

Provides controlled remediation proposal validation, eligibility gating,
and deterministic execution via the existing M1 control plane.
"""

from jarvis.remediation.bridge import RemediationBridge
from jarvis.remediation.exceptions import (
    IncidentNotFoundError,
    RemediationError,
    RemediationNotFoundError,
    RemediationValidationError,
    TenantMismatchError,
    UnsupportedRemediationError,
)
from jarvis.remediation.service import RemediationEvaluationResult, RemediationService

__all__ = [
    "RemediationBridge",
    "RemediationService",
    "RemediationEvaluationResult",
    "RemediationError",
    "UnsupportedRemediationError",
    "TenantMismatchError",
    "RemediationValidationError",
    "RemediationNotFoundError",
    "IncidentNotFoundError",
]
