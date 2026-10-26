"""
DevOps Jarvis — M10.8.1: Incident Lifecycle Governance Hardening
Targeted Governance Invariants and Regression Unit Tests.

Verifies:
1. Authoritative Closure Path: CLOSED reachable ONLY through CLOSURE_ELIGIBLE.
2. Illegal Direct Closure Transitions: REJECTED, INVESTIGATION_REQUIRED, etc. cannot jump directly to CLOSED.
3. Strict Closure Preconditions: Active execution, pending approvals, unresolved recovery, and missing postconditions prevent closure.
4. Legitimate Non-Remediation Closures: Investigation-only plans and explicitly rejected plans can close legitimately through CLOSURE_ELIGIBLE.
5. Closure Idempotency: Retries do not duplicate state transitions or organizational learning.
6. Execution Boundary Enforcement: Mutating actions rejected when approval is missing, rejected, stale, or tampered.
7. Execution Controller Idempotency: Already-executed plans cannot be re-dispatched.
8. Optimistic Concurrency Invariants: Concurrent modifications raise IncidentLifecycleConcurrencyError.
9. Approval State Invariants: Cannot approve actions on closed or executing incidents; duplicate approvals are idempotent.
10. Tenant and Role Governance: Viewers cannot create lifecycles; cross-tenant execution is rejected.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock
import pytest

from jarvis.domain.actions import ActionType, HostServiceAction, ServiceTargetState
from jarvis.domain.incident_lifecycle import (
    IncidentClosureIneligibleError,
    IncidentLifecycleRecord,
    IncidentLifecycleState,
    InvalidIncidentLifecycleTransitionError,
    NextActionType,
    VALID_LIFECYCLE_TRANSITIONS,
)
from jarvis.domain.remediation_plan import (
    OutcomeVerificationStatus,
    PlanActionStatus,
    RemediationPlan,
    RemediationPlanAction,
    RemediationPlanStatus,
)
from jarvis.incident.coordinator import (
    IncidentLifecycleCoordinator,
    UnauthorizedWorkflowActionError,
)
from jarvis.incident.decision_engine import DeterministicSREDecisionEngine
from jarvis.incident.repository import (
    IncidentLifecycleConcurrencyError,
    InMemoryIncidentLifecycleRepository,
)
from jarvis.remediation.exceptions import TenantMismatchError
from jarvis.remediation.service import RemediationService


def _run(coro):
    return asyncio.run(coro)


@pytest.fixture
def repo():
    return InMemoryIncidentLifecycleRepository()


@pytest.fixture
def decision_engine():
    return DeterministicSREDecisionEngine(freshness_window_seconds=300)


@pytest.fixture
def mock_learning_service():
    svc = MagicMock()
    svc.finalize_learning_record = MagicMock()
    return svc


@pytest.fixture
def sample_mutating_plan():
    hsa = HostServiceAction(
        action_id="act-mut-1",
        action_type=ActionType.HOST_SERVICE_RESTART,
        tenant_id="tenant-sec",
        task_id="task-1",
        idempotency_key="idemp-1",
        host_id="host-sec-01",
        service_name="nginx",
        target_state=ServiceTargetState.ACTIVE,
    )
    action = RemediationPlanAction(
        action_id="act-mut-1",
        action=hsa,
        requires_approval=True,
        expected_postconditions=["service_active:nginx"],
        description="Restart nginx safely",
    )
    plan = RemediationPlan(
        plan_id="plan-sec-1",
        incident_id="inc-sec-1",
        hypothesis_id="hyp-1",
        tenant_id="tenant-sec",
        environment="production",
        target_host_id="host-sec-01",
        actions=[action],
        status=RemediationPlanStatus.PROPOSED,
    )
    plan.material_content_signature = plan.calculate_content_signature()
    return plan


@pytest.fixture
def coordinator_with_mocks(repo, decision_engine, mock_learning_service, sample_mutating_plan):
    rem_svc = MagicMock()
    rem_svc.get_plan = MagicMock(return_value=sample_mutating_plan)
    rem_svc.execute_multi_action_remediation = MagicMock()

    coord = IncidentLifecycleCoordinator(
        lifecycle_repository=repo,
        remediation_service=rem_svc,
        learning_service=mock_learning_service,
        decision_engine=decision_engine,
    )
    return coord, rem_svc, mock_learning_service


# ===========================================================================
# 1. Authoritative Closure Path & Illegal Transitions
# ===========================================================================

def test_closed_state_only_reachable_from_closure_eligible():
    """Verify that CLOSURE_ELIGIBLE is the ONLY state with a transition to CLOSED."""
    for state, allowed in VALID_LIFECYCLE_TRANSITIONS.items():
        if state == IncidentLifecycleState.CLOSURE_ELIGIBLE:
            assert IncidentLifecycleState.CLOSED in allowed
        else:
            assert (
                IncidentLifecycleState.CLOSED not in allowed
            ), f"State '{state}' illegally allows direct transition to CLOSED."


def test_illegal_direct_closure_transitions_fail():
    """Verify that attempting direct transition to CLOSED from intermediate states raises error."""
    illegal_states = [
        IncidentLifecycleState.DETECTED,
        IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED,
        IncidentLifecycleState.EVIDENCE_AVAILABLE,
        IncidentLifecycleState.DIAGNOSIS_IN_PROGRESS,
        IncidentLifecycleState.HYPOTHESES_FORMULATED,
        IncidentLifecycleState.INVESTIGATION_REQUIRED,
        IncidentLifecycleState.REMEDIATION_PLANNING,
        IncidentLifecycleState.RISK_ASSESSMENT,
        IncidentLifecycleState.SIMULATION,
        IncidentLifecycleState.APPROVAL_REQUIRED,
        IncidentLifecycleState.APPROVED,
        IncidentLifecycleState.REJECTED,
        IncidentLifecycleState.EXECUTING,
        IncidentLifecycleState.OUTCOME_VERIFICATION,
        IncidentLifecycleState.VERIFIED_SUCCESS,
        IncidentLifecycleState.VERIFIED_FAILURE,
        IncidentLifecycleState.UNKNOWN_OUTCOME,
        IncidentLifecycleState.RECOVERY_REQUIRED,
    ]

    for state in illegal_states:
        rec = IncidentLifecycleRecord(
            incident_id=f"inc-illegal-{state.value}",
            tenant_id="tenant-sec",
            state=state,
        )
        assert not rec.can_transition_to(IncidentLifecycleState.CLOSED)
        with pytest.raises(InvalidIncidentLifecycleTransitionError) as exc_info:
            rec.transition_to(
                IncidentLifecycleState.CLOSED,
                actor="attacker",
                reason="Bypass attempt",
            )
        assert exc_info.value.from_state == state
        assert exc_info.value.to_state == IncidentLifecycleState.CLOSED


# ===========================================================================
# 2. Strict Closure Invariants
# ===========================================================================

def test_closure_rejected_on_unknown_outcome_and_recovery_required(coordinator_with_mocks, repo):
    """Verify close_incident rejects UNKNOWN_OUTCOME and RECOVERY_REQUIRED."""
    coord, _, _ = coordinator_with_mocks

    for bad_state in [
        IncidentLifecycleState.UNKNOWN_OUTCOME,
        IncidentLifecycleState.RECOVERY_REQUIRED,
        IncidentLifecycleState.VERIFIED_FAILURE,
        IncidentLifecycleState.APPROVAL_REQUIRED,
        IncidentLifecycleState.EXECUTING,
    ]:
        rec = IncidentLifecycleRecord(
            incident_id=f"inc-block-{bad_state.value}",
            tenant_id="tenant-sec",
            state=bad_state,
        )
        repo.save(rec)

        with pytest.raises(IncidentClosureIneligibleError) as exc_info:
            _run(coord.close_incident(
                tenant_id="tenant-sec",
                incident_id=rec.incident_id,
                actor="lead-sre",
            ))
        assert "cannot be closed" in str(exc_info.value)


def test_closure_rejected_on_active_execution_or_unresolved_recovery(coordinator_with_mocks, repo, sample_mutating_plan):
    """Verify closure rejected if plan is actively executing or in recovery_required."""
    coord, rem_svc, _ = coordinator_with_mocks

    rec = IncidentLifecycleRecord(
        incident_id="inc-act-exec",
        tenant_id="tenant-sec",
        state=IncidentLifecycleState.CLOSURE_ELIGIBLE,
        plan_id=sample_mutating_plan.plan_id,
    )
    repo.save(rec)

    # 1. Actively executing plan
    sample_mutating_plan.status = RemediationPlanStatus.EXECUTING
    with pytest.raises(IncidentClosureIneligibleError) as exc_info:
        _run(coord.close_incident(
            tenant_id="tenant-sec",
            incident_id="inc-act-exec",
            actor="lead-sre",
        ))
    assert "executing" in str(exc_info.value)

    # 2. Unresolved recovery in plan
    sample_mutating_plan.status = RemediationPlanStatus.RECOVERY_REQUIRED
    with pytest.raises(IncidentClosureIneligibleError) as exc_info:
        _run(coord.close_incident(
            tenant_id="tenant-sec",
            incident_id="inc-act-exec",
            actor="lead-sre",
        ))
    assert "in state 'recovery_required'" in str(exc_info.value)

    # 3. Action in failed/compensation_failed state
    sample_mutating_plan.status = RemediationPlanStatus.PROPOSED
    sample_mutating_plan.actions[0].status = PlanActionStatus.COMPENSATION_FAILED
    with pytest.raises(IncidentClosureIneligibleError) as exc_info:
        _run(coord.close_incident(
            tenant_id="tenant-sec",
            incident_id="inc-act-exec",
            actor="lead-sre",
        ))
    assert "unresolved recovery or failed actions" in str(exc_info.value)


def test_closure_requires_non_empty_authorized_actor(coordinator_with_mocks, repo):
    """Verify close_incident requires non-empty actor and authorized role."""
    coord, _, _ = coordinator_with_mocks
    rec = IncidentLifecycleRecord(
        incident_id="inc-actor-check",
        tenant_id="tenant-sec",
        state=IncidentLifecycleState.CLOSURE_ELIGIBLE,
    )
    repo.save(rec)

    with pytest.raises(ValueError, match="Authorized actor is required"):
        _run(coord.close_incident(
            tenant_id="tenant-sec",
            incident_id="inc-actor-check",
            actor="",
        ))

    with pytest.raises(ValueError, match="Authorized actor is required"):
        _run(coord.close_incident(
            tenant_id="tenant-sec",
            incident_id="inc-actor-check",
            actor="   ",
        ))

    with pytest.raises(UnauthorizedWorkflowActionError):
        _run(coord.close_incident(
            tenant_id="tenant-sec",
            incident_id="inc-actor-check",
            actor="some-user",
            caller_role="viewer",
        ))


def test_closure_requires_verified_postconditions_for_mutating_remediation(
    coordinator_with_mocks, repo, sample_mutating_plan
):
    """Verify mutating plan without VERIFIED_SUCCESS outcome cannot be closed."""
    coord, _, _ = coordinator_with_mocks

    rec = IncidentLifecycleRecord(
        incident_id="inc-postcond-check",
        tenant_id="tenant-sec",
        state=IncidentLifecycleState.CLOSURE_ELIGIBLE,
        plan_id=sample_mutating_plan.plan_id,
    )
    repo.save(rec)

    sample_mutating_plan.verification_status = OutcomeVerificationStatus.UNVERIFIED.value
    with pytest.raises(IncidentClosureIneligibleError) as exc_info:
        _run(coord.close_incident(
            tenant_id="tenant-sec",
            incident_id="inc-postcond-check",
            actor="lead-sre",
        ))
    assert "verified success required for closure" in str(exc_info.value)


# ===========================================================================
# 3. Legitimate Non-Remediation Closures
# ===========================================================================

def test_legitimate_closure_for_investigation_only_plan(coordinator_with_mocks, repo):
    """Verify investigation-only incident can close legitimately without mutating postconditions."""
    coord, rem_svc, learning_svc = coordinator_with_mocks

    inv_plan = RemediationPlan(
        plan_id="plan-inv-1",
        incident_id="inc-inv-1",
        tenant_id="tenant-sec",
        is_investigation_plan=True,
        actions=[],
        status=RemediationPlanStatus.COMPLETED,
    )
    rem_svc.get_plan.return_value = inv_plan

    rec = IncidentLifecycleRecord(
        incident_id="inc-inv-1",
        tenant_id="tenant-sec",
        state=IncidentLifecycleState.INVESTIGATION_REQUIRED,
        plan_id=inv_plan.plan_id,
    )
    repo.save(rec)

    closed = _run(coord.close_incident(
        tenant_id="tenant-sec",
        incident_id="inc-inv-1",
        actor="lead-sre",
        reason="Investigation concluded; root cause was transient external network blip.",
    ))

    assert closed.state == IncidentLifecycleState.CLOSED
    assert closed.closure_summary is not None
    assert closed.closure_summary.closed_by == "lead-sre"
    assert "investigation_required" in [t.from_state for t in closed.transition_history]
    assert "closure_eligible" in [t.to_state for t in closed.transition_history]
    learning_svc.finalize_learning_record.assert_called_once()


def test_legitimate_closure_for_explicitly_rejected_plan(coordinator_with_mocks, repo):
    """Verify rejected plan can close legitimately with documented rationale."""
    coord, rem_svc, learning_svc = coordinator_with_mocks

    rej_plan = RemediationPlan(
        plan_id="plan-rej-1",
        incident_id="inc-rej-1",
        tenant_id="tenant-sec",
        actions=[],
        status=RemediationPlanStatus.REJECTED,
    )
    rem_svc.get_plan.return_value = rej_plan

    rec = IncidentLifecycleRecord(
        incident_id="inc-rej-1",
        tenant_id="tenant-sec",
        state=IncidentLifecycleState.REJECTED,
        plan_id=rej_plan.plan_id,
    )
    repo.save(rec)

    closed = _run(coord.close_incident(
        tenant_id="tenant-sec",
        incident_id="inc-rej-1",
        actor="operator-sre",
        reason="Remediation plan rejected due to pending change freeze.",
    ))

    assert closed.state == IncidentLifecycleState.CLOSED
    assert closed.closure_summary is not None
    assert closed.closure_summary.closed_by == "operator-sre"
    assert "closure_eligible" in [t.to_state for t in closed.transition_history]
    learning_svc.finalize_learning_record.assert_called_once()


# ===========================================================================
# 4. Retry and Interrupted-Workflow Safety
# ===========================================================================

def test_closure_idempotency_no_duplicate_learning(coordinator_with_mocks, repo):
    """Verify retry of close_incident on already CLOSED incident does not re-finalize learning."""
    coord, _, learning_svc = coordinator_with_mocks

    rec = IncidentLifecycleRecord(
        incident_id="inc-closed-idem",
        tenant_id="tenant-sec",
        state=IncidentLifecycleState.CLOSED,
    )
    repo.save(rec)

    # Calling close_incident on already-closed incident
    res = _run(coord.close_incident(
        tenant_id="tenant-sec",
        incident_id="inc-closed-idem",
        actor="sre-1",
    ))
    assert res.state == IncidentLifecycleState.CLOSED
    learning_svc.finalize_learning_record.assert_not_called()


def test_execution_boundary_rejects_rejected_approval(coordinator_with_mocks, repo, sample_mutating_plan):
    """Verify that if an action was rejected, execution is blocked and lifecycle transitions to REJECTED."""
    coord, rem_svc, _ = coordinator_with_mocks

    sample_mutating_plan.actions[0].approval_status = "REJECTED"
    sample_mutating_plan.status = RemediationPlanStatus.REJECTED

    rec = IncidentLifecycleRecord(
        incident_id="inc-rej-exec",
        tenant_id="tenant-sec",
        state=IncidentLifecycleState.APPROVED,
        plan_id=sample_mutating_plan.plan_id,
    )
    repo.save(rec)

    res = _run(coord.step_lifecycle(
        tenant_id="tenant-sec",
        incident_id="inc-rej-exec",
        actor="lead-sre",
    ))

    assert res.state == IncidentLifecycleState.REJECTED
    rem_svc.execute_multi_action_remediation.assert_not_called()


def test_execution_boundary_rejects_tampered_action_signature(coordinator_with_mocks, repo, sample_mutating_plan):
    """Verify that tampering with an approved action invalidates approval and blocks execution."""
    coord, rem_svc, _ = coordinator_with_mocks

    # Approved originally
    sample_mutating_plan.actions[0].approval_status = "APPROVED"
    sample_mutating_plan.actions[0].approval_signature = sample_mutating_plan.actions[0].calculate_signature()

    # Tamper with action after approval
    sample_mutating_plan.actions[0].action.target_state = ServiceTargetState.INACTIVE

    rec = IncidentLifecycleRecord(
        incident_id="inc-tamper-act",
        tenant_id="tenant-sec",
        state=IncidentLifecycleState.APPROVED,
        plan_id=sample_mutating_plan.plan_id,
    )
    repo.save(rec)

    res = _run(coord.step_lifecycle(
        tenant_id="tenant-sec",
        incident_id="inc-tamper-act",
        actor="lead-sre",
    ))

    assert res.state == IncidentLifecycleState.APPROVAL_REQUIRED
    assert sample_mutating_plan.actions[0].approval_status == "INVALIDATED"
    rem_svc.execute_multi_action_remediation.assert_not_called()


def test_execution_boundary_rejects_unapproved_mutating_action(coordinator_with_mocks, repo, sample_mutating_plan):
    """Verify that unapproved mutating actions block execution and revert to APPROVAL_REQUIRED."""
    coord, rem_svc, _ = coordinator_with_mocks

    sample_mutating_plan.actions[0].approval_status = None

    rec = IncidentLifecycleRecord(
        incident_id="inc-unapproved-act",
        tenant_id="tenant-sec",
        state=IncidentLifecycleState.APPROVED,
        plan_id=sample_mutating_plan.plan_id,
    )
    repo.save(rec)

    res = _run(coord.step_lifecycle(
        tenant_id="tenant-sec",
        incident_id="inc-unapproved-act",
        actor="lead-sre",
    ))

    assert res.state == IncidentLifecycleState.APPROVAL_REQUIRED
    rem_svc.execute_multi_action_remediation.assert_not_called()


def test_remediation_service_execute_direct_enforces_approvals(sample_mutating_plan):
    """Verify RemediationService.execute_multi_action_remediation directly rejects unapproved / tampered actions."""
    svc = RemediationService(
        incident_repo=MagicMock(),
        rca_repo=MagicMock(),
        m1_service=MagicMock(),
    )
    svc.register_plan(sample_mutating_plan)

    # 1. Unapproved mutating action
    sample_mutating_plan.actions[0].approval_status = None
    res1 = svc.execute_multi_action_remediation(sample_mutating_plan)
    assert res1.status == RemediationPlanStatus.AWAITING_APPROVAL

    # 2. Rejected approval
    sample_mutating_plan.actions[0].approval_status = "REJECTED"
    res2 = svc.execute_multi_action_remediation(sample_mutating_plan)
    assert res2.status == RemediationPlanStatus.REJECTED

    # 3. Signature mismatch
    sample_mutating_plan.actions[0].approval_status = "APPROVED"
    sample_mutating_plan.actions[0].approval_signature = "stale-sig-abc"
    res3 = svc.execute_multi_action_remediation(sample_mutating_plan)
    assert res3.status == RemediationPlanStatus.AWAITING_APPROVAL
    assert sample_mutating_plan.actions[0].approval_status == "INVALIDATED"


def test_execution_idempotency_does_not_redispatch_completed_plan(coordinator_with_mocks, repo, sample_mutating_plan):
    """Verify that stepping an already completed plan does not invoke executor again."""
    coord, rem_svc, _ = coordinator_with_mocks

    sample_mutating_plan.status = RemediationPlanStatus.COMPLETED
    sample_mutating_plan.actions[0].approval_status = "APPROVED"
    sample_mutating_plan.actions[0].approval_signature = sample_mutating_plan.actions[0].calculate_signature()

    rec = IncidentLifecycleRecord(
        incident_id="inc-idem-exec",
        tenant_id="tenant-sec",
        state=IncidentLifecycleState.APPROVED,
        plan_id=sample_mutating_plan.plan_id,
    )
    repo.save(rec)

    res = _run(coord.step_lifecycle(
        tenant_id="tenant-sec",
        incident_id="inc-idem-exec",
        actor="lead-sre",
    ))

    assert res.state == IncidentLifecycleState.OUTCOME_VERIFICATION
    rem_svc.execute_multi_action_remediation.assert_not_called()


# ===========================================================================
# 5. Optimistic Concurrency and State Governance
# ===========================================================================

def test_optimistic_concurrency_conflict_on_stale_close(coordinator_with_mocks, repo):
    """Verify optimistic concurrency check prevents stale close."""
    coord, _, _ = coordinator_with_mocks

    rec = IncidentLifecycleRecord(
        incident_id="inc-conc-1",
        tenant_id="tenant-sec",
        state=IncidentLifecycleState.CLOSURE_ELIGIBLE,
        version=5,
    )
    repo.save(rec)

    # Another concurrent actor increments version in database to 6
    stolen = repo.get(tenant_id="tenant-sec", incident_id="inc-conc-1")
    stolen.version = 6
    repo.save(stolen)

    # Old record at version 5 fails with concurrency conflict
    with pytest.raises(IncidentLifecycleConcurrencyError):
        repo.save(rec, expected_version=5)


def test_approval_blocked_on_closed_or_executing_incident(coordinator_with_mocks, repo, sample_mutating_plan):
    """Verify approve_plan_action is prohibited on closed or executing incidents."""
    coord, _, _ = coordinator_with_mocks

    # Closed incident
    rec_closed = IncidentLifecycleRecord(
        incident_id="inc-appr-closed",
        tenant_id="tenant-sec",
        state=IncidentLifecycleState.CLOSED,
        plan_id=sample_mutating_plan.plan_id,
    )
    repo.save(rec_closed)

    with pytest.raises(ValueError, match="Cannot approve action in lifecycle state 'closed'"):
        coord.approve_plan_action(
            tenant_id="tenant-sec",
            incident_id="inc-appr-closed",
            action_id=sample_mutating_plan.actions[0].action_id,
            actor="admin-sre",
        )

    # Executing incident
    rec_exec = IncidentLifecycleRecord(
        incident_id="inc-appr-exec",
        tenant_id="tenant-sec",
        state=IncidentLifecycleState.EXECUTING,
        plan_id=sample_mutating_plan.plan_id,
    )
    repo.save(rec_exec)

    with pytest.raises(ValueError, match="Cannot approve action in lifecycle state 'executing'"):
        coord.approve_plan_action(
            tenant_id="tenant-sec",
            incident_id="inc-appr-exec",
            action_id=sample_mutating_plan.actions[0].action_id,
            actor="admin-sre",
        )


def test_duplicate_approval_is_idempotent(coordinator_with_mocks, repo, sample_mutating_plan):
    """Verify duplicate approve_plan_action calls return cleanly without side effects."""
    coord, _, _ = coordinator_with_mocks

    rec = IncidentLifecycleRecord(
        incident_id="inc-appr-idem",
        tenant_id="tenant-sec",
        state=IncidentLifecycleState.APPROVAL_REQUIRED,
        plan_id=sample_mutating_plan.plan_id,
    )
    repo.save(rec)

    # First approval
    rec1 = coord.approve_plan_action(
        tenant_id="tenant-sec",
        incident_id="inc-appr-idem",
        action_id=sample_mutating_plan.actions[0].action_id,
        actor="admin-sre",
    )
    assert rec1.state == IncidentLifecycleState.APPROVED

    # Duplicate approval call
    rec2 = coord.approve_plan_action(
        tenant_id="tenant-sec",
        incident_id="inc-appr-idem",
        action_id=sample_mutating_plan.actions[0].action_id,
        actor="admin-sre",
    )
    assert rec2.state == IncidentLifecycleState.APPROVED
    assert rec2.version == rec1.version


def test_viewer_role_cannot_initialize_lifecycle(coordinator_with_mocks):
    """Verify viewer role is strictly blocked from initializing a new incident lifecycle."""
    coord, _, _ = coordinator_with_mocks

    with pytest.raises(UnauthorizedWorkflowActionError):
        _run(coord.start_or_resume_lifecycle(
            tenant_id="tenant-sec",
            incident_id="inc-viewer-block",
            caller_role="viewer",
        ))


def test_cross_tenant_plan_execution_rejected(coordinator_with_mocks, repo, sample_mutating_plan):
    """Verify cross-tenant plan dispatch raises TenantMismatchError."""
    coord, _, _ = coordinator_with_mocks

    sample_mutating_plan.tenant_id = "tenant-other"

    rec = IncidentLifecycleRecord(
        incident_id="inc-cross-tenant",
        tenant_id="tenant-sec",
        state=IncidentLifecycleState.APPROVED,
        plan_id=sample_mutating_plan.plan_id,
    )
    repo.save(rec)

    with pytest.raises(TenantMismatchError):
        _run(coord.step_lifecycle(
            tenant_id="tenant-sec",
            incident_id="inc-cross-tenant",
            actor="lead-sre",
        ))
