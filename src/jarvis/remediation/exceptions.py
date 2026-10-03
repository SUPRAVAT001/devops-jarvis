"""
Remediation Exceptions for DevOps Jarvis Milestone 2 (M2) Phase 4.

Defines typed errors for translation, tenant mismatch, unsupported actions,
and remediation proposal validation.
"""


class RemediationError(Exception):
    """Base exception for all remediation operations."""


class UnsupportedRemediationError(RemediationError):
    """Raised when an RCA proposal specifies an action not supported by the M1 planner."""


class TenantMismatchError(RemediationError):
    """Raised when a remediation proposal targets a different tenant than the parent incident."""


class RemediationValidationError(RemediationError):
    """Raised when a remediation proposal fails structural or semantic validation."""


class RemediationNotFoundError(RemediationError):
    """Raised when a referenced remediation proposal cannot be found in the RCA history."""


from jarvis.rca.service import IncidentNotFoundError


class FailoverError(RemediationError):
    """Base exception for cross-cluster workload failover operations."""


class StatelessBoundaryViolationError(FailoverError):
    """Raised when an operation targets a stateful workload or persistent volume."""


class FailoverTargetLockError(FailoverError):
    """Raised when an operation violates source or target cluster locking invariants."""


class FailoverCooldownActiveError(FailoverError):
    """Raised when failover loop protection blocks flapping between clusters."""


class FailoverClusterIneligibleError(FailoverError):
    """Raised when source or target cluster fails governance or health validation."""


class FailoverProposalNotFoundError(FailoverError):
    """Raised when a referenced failover proposal cannot be found."""
