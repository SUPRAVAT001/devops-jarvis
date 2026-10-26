"""
M9 Phase 3 — Workflow Reconciliation Domain Models.

Defines the contract and typed models for:
- ReconciliationOutcome: Explicit classification of reconciliation candidate states.
- ReconciliationCandidateType: Categories of recoverable persisted workflows.
- ReconciliationRecord: Immutable audit record of an individual reconciliation action.
- ReconciliationSummary: Aggregated operational summary of a reconciliation cycle.

CRITICAL INVARIANTS:
1. RECOVERABILITY NEVER TRUMPS GOVERNANCE: Approval and supervision requirements must remain intact.
2. NEVER GUESS COMPLETION: Never infer success solely from an expired lease or processed event.
3. FAIL CLOSED: Ambiguous states must transition to FAILED_INTERVENTION_REQUIRED.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, Field


class ReconciliationOutcome(StrEnum):
    """
    Explicit classifications for reconciled workflow candidates (Workstream A).
    """

    #: Safely resumed workflow; next phase or event enqueued without repeated mutation.
    RESUME_SAFE = "RESUME_SAFE"

    #: Operation was already completed and confirmed on authoritative records / cluster.
    ALREADY_COMPLETED = "ALREADY_COMPLETED"

    #: Operation proven not to have executed; safe to re-attempt via governed path.
    RETRY_SAFE = "RETRY_SAFE"

    #: An active, unexpired lease is held by another worker; action deferred.
    WAIT_FOR_LEASE_EXPIRY = "WAIT_FOR_LEASE_EXPIRY"

    #: Operation requires human supervision or approval; preserved in governed gate.
    AWAITING_SUPERVISION = "AWAITING_SUPERVISION"

    #: State is ambiguous, inconsistent, or degraded; operator intervention required.
    FAILED_INTERVENTION_REQUIRED = "FAILED_INTERVENTION_REQUIRED"


class ReconciliationCandidateType(StrEnum):
    """Categories of recoverable workflows and persisted entities."""

    EXECUTION_LEASE = "execution_lease"
    CANARY_ROLLOUT = "canary_rollout"
    CONTROL_LOOP_EVENT = "control_loop_event"
    TASK = "task"
    RECOVERY_OBSERVATION = "recovery_observation"
    MULTI_CLUSTER_ROLLOUT = "multi_cluster_rollout"


class ReconciliationRecord(BaseModel):
    """Immutable audit record of an individual reconciliation action."""

    record_id: str = Field(default_factory=lambda: f"rec-{uuid4().hex[:12]}")
    candidate_id: str
    candidate_type: ReconciliationCandidateType
    tenant_id: str
    outcome: ReconciliationOutcome
    action_taken: str
    details: dict[str, Any] = Field(default_factory=dict)
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class ReconciliationSummary(BaseModel):
    """Aggregated operational summary of a reconciliation cycle (Workstream F)."""

    cycle_id: str = Field(default_factory=lambda: f"reccycle-{uuid4().hex[:12]}")
    started_at: datetime
    completed_at: datetime
    duration_seconds: float
    candidates_discovered: int = 0
    operations_resumed: int = 0
    operations_already_completed: int = 0
    operations_deferred_active: int = 0
    operations_awaiting_approval: int = 0
    operations_retried: int = 0
    operations_intervention_required: int = 0
    reconciliation_failures: int = 0
    records: list[ReconciliationRecord] = Field(default_factory=list)
