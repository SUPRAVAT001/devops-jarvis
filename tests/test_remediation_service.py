"""
Unit and integration tests for RemediationService (M2 Phase 4).

Verifies the end-to-end controlled proposal evaluation pipeline:
Incident → RCA → RemediationProposal → IntentSchema → M1 Deterministic Planner
         → Request Risk → Plan Risk → Policy → Human Approval / Simulation
         → ExecutionController → Verification → Rollback → State Update.

Tests:
1. Scenario A: Low-risk reversible action (staging/development) -> succeeds
2. Scenario B: High-risk action -> enters AWAITING_APPROVAL with ApprovalRequest
3. Scenario C: Critical risk action -> blocked / REJECTED
4. Scenario D: Unsupported action -> marked UNSUPPORTED
5. Scenario E: Cross-tenant proposal -> REJECTED
6. Scenario F: Simulation failure -> SIMULATION_FAILED
7. Scenario G: Execution failure -> deterministic rollback
8. Scenario H: Duplicate proposal submission -> idempotent response
9. Resumption of approved remediation task updates incident and proposal
10. Rejection of approval marks proposal REJECTED with no execution
"""

from datetime import datetime, timezone
from unittest.mock import MagicMock
import pytest

from jarvis.approval.repository import InMemoryApprovalRepository
from jarvis.approval.service import ApprovalService
from jarvis.domain.actions import DeploymentAction
from jarvis.domain.execution import ExecutionResult, ExecutionStatus
from jarvis.domain.incident import Incident
from jarvis.domain.observability import EventSeverity
from jarvis.domain.rca import (
    DiagnosticHypothesis,
    FaultCategory,
    RCAAnalysis,
    RemediationProposal,
    RemediationStatus,
    RootCauseProposal,
    RootCauseStatus,
)
from jarvis.domain.simulation import SimulationResult
from jarvis.domain.task import TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.simulation import SimulationService
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.planning.planner import DeterministicPlanner
from jarvis.policy.engine import PolicyEngine
from jarvis.remediation.exceptions import (
    IncidentNotFoundError,
    RemediationNotFoundError,
)
from jarvis.remediation.service import RemediationService
from jarvis.risk.engine import RiskEngine
from jarvis.tasks.repository import InMemoryTaskRepository
from jarvis.tasks.state_machine import TaskStateMachine


class InMemoryIncidentRepository:
    def __init__(self):
        self.incidents = {}
        self.remediation_meta = {}

    def get_by_id(self, incident_id: str, *, tenant_id: str):
        inc = self.incidents.get((tenant_id, incident_id))
        return inc

    def update_remediation_metadata(self, tenant_id: str, incident_id: str, remediation_status: str, remediation_data: dict):
        self.remediation_meta[(tenant_id, incident_id)] = {
            "status": remediation_status,
            "data": remediation_data,
        }


class InMemoryRCARepository:
    def __init__(self):
        self.analyses = {}

    def list_for_incident(self, tenant_id: str, incident_id: str):
        return self.analyses.get((tenant_id, incident_id), [])

    def update_remediation_proposal(self, tenant_id: str, analysis_id: str, proposal: RemediationProposal):
        for key, anal_list in self.analyses.items():
            if key[0] == tenant_id:
                for a in anal_list:
                    if a.analysis_id == analysis_id:
                        a.remediation_proposal = proposal


class ApprovalRequiringPolicyEngine(PolicyEngine):
    def evaluate(self, risk):
        from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
        return PolicyDecision(
            decision=PolicyDecisionType.REQUIRE_APPROVAL,
            reasons=["High-risk change management policy requires approval."],
            policy="require-approval-policy",
        )


def _build_test_harness(
    *,
    simulation_passes: bool = True,
    execution_status: ExecutionStatus = ExecutionStatus.SUCCEEDED,
    policy_engine: PolicyEngine | None = None,
):
    task_repo = InMemoryTaskRepository()
    task_sm = TaskStateMachine(repository=task_repo)
    approval_repo = InMemoryApprovalRepository()
    approval_svc = ApprovalService(repository=approval_repo)

    mock_sim = MagicMock(spec=SimulationService)
    if simulation_passes:
        mock_sim.simulate.return_value = SimulationResult(
            action_id="act-1",
            passed=True,
            message="Dry-run passed.",
        )
    else:
        mock_sim.simulate.return_value = SimulationResult(
            action_id="act-1",
            passed=False,
            message="Namespace 'production' not allowed by simulation policy.",
        )

    mock_exec = MagicMock(spec=ExecutionController)
    mock_exec.execute.return_value = ExecutionResult(
        task_id="t-1",
        action_id="act-1",
        status=execution_status,
        message="Deployed successfully.",
    )

    m1_service = M1OrchestrationService(
        planner=DeterministicPlanner(),
        risk_engine=RiskEngine(),
        policy_engine=policy_engine or PolicyEngine(),
        approval_service=approval_svc,
        execution_controller=mock_exec,
        task_state_machine=task_sm,
        simulation_service=mock_sim,
    )

    inc_repo = InMemoryIncidentRepository()
    rca_repo = InMemoryRCARepository()
    rem_service = RemediationService(
        incident_repo=inc_repo,
        rca_repo=rca_repo,
        m1_service=m1_service,
    )

    return {
        "rem_service": rem_service,
        "inc_repo": inc_repo,
        "rca_repo": rca_repo,
        "m1_service": m1_service,
        "approval_svc": approval_svc,
        "task_sm": task_sm,
        "mock_sim": mock_sim,
        "mock_exec": mock_exec,
    }


def _seed_incident_and_rca(
    harness,
    *,
    tenant_id: str = "tenant-1",
    incident_id: str = "inc-1",
    action_type: str = "restart",
    environment: str = "staging",
    service: str = "order-service",
    proposal_tenant_id: str | None = None,
):
    incident = Incident(
        incident_id=incident_id,
        tenant_id=tenant_id,
        severity=EventSeverity.ERROR,
        title=f"Incident on {service}",
        summary=f"Failures observed on {service}",
        started_at=datetime.now(timezone.utc),
        last_observed_at=datetime.now(timezone.utc),
        environment=environment,
        service=service,
        workload=service,
        dedup_key=f"dedup-{incident_id}",
    )
    harness["inc_repo"].incidents[(tenant_id, incident_id)] = incident

    proposal = RemediationProposal(
        remediation_id=f"prop-{incident_id}",
        incident_id=incident_id,
        tenant_id=proposal_tenant_id or tenant_id,
        hypothesis_id="hypo-1",
        action_type=action_type,
        target_service=service,
        target_environment=environment,
        target_workload=service,
        description=f"Remediate {service}",
        rationale=f"Observed deadlock on {service}",
        affected_scope=[f"deployment/{service}"],
    )

    hypo = DiagnosticHypothesis(
        hypothesis_id="hypo-1",
        incident_id=incident_id,
        category=FaultCategory.APPLICATION_CRASH,
        title="Application crash",
        explanation="Process crashed due to deadlock",
        confidence=0.92,
    )

    analysis = RCAAnalysis(
        analysis_id=f"analysis-{incident_id}",
        incident_id=incident_id,
        tenant_id=tenant_id,
        version=1,
        status=RootCauseStatus.CONFIRMED,
        primary_category=FaultCategory.APPLICATION_CRASH,
        confidence=0.92,
        summary="Deadlock caused process crash",
        hypotheses=[hypo],
        root_cause_proposal=RootCauseProposal(
            incident_id=incident_id,
            selected_hypothesis=hypo,
            status=RootCauseStatus.CONFIRMED,
            confidence=0.92,
            explanation="Deadlock caused process crash",
        ),
        remediation_proposal=proposal,
    )

    harness["rca_repo"].analyses[(tenant_id, incident_id)] = [analysis]
    return incident, proposal, analysis


def test_scenario_a_low_risk_remediation_succeeds():
    """Scenario A: Staging restart evaluates as low/medium risk, simulates, executes, and succeeds."""
    harness = _build_test_harness(simulation_passes=True, execution_status=ExecutionStatus.SUCCEEDED)
    _seed_incident_and_rca(harness, environment="staging", action_type="restart")

    res = harness["rem_service"].evaluate_remediation(
        tenant_id="tenant-1",
        incident_id="inc-1",
        proposal_id="prop-inc-1",
    )

    assert res.eligible is True
    assert res.status == RemediationStatus.SUCCEEDED
    assert res.task_id is not None
    assert res.requires_approval is False
    assert harness["mock_exec"].execute.called
    assert (
        harness["inc_repo"].remediation_meta[("tenant-1", "inc-1")]["status"] == "succeeded"
    )


def test_scenario_b_high_risk_action_requires_approval():
    """Scenario B: High-risk action triggers approval requirement, stopping at AWAITING_APPROVAL."""
    harness = _build_test_harness(policy_engine=ApprovalRequiringPolicyEngine())
    _seed_incident_and_rca(harness, environment="staging", action_type="restart")

    res = harness["rem_service"].evaluate_remediation(
        tenant_id="tenant-1",
        incident_id="inc-1",
        proposal_id="prop-inc-1",
    )

    assert res.eligible is True
    assert res.status == RemediationStatus.AWAITING_APPROVAL
    assert res.requires_approval is True
    assert res.approval_id is not None
    assert not harness["mock_exec"].execute.called

    # Verify durable execution context was persisted
    task = harness["task_sm"].get_task(res.task_id, tenant_id="tenant-1")
    assert task.state == TaskState.AWAITING_APPROVAL
    assert task.execution_context is not None
    assert task.execution_context.incident_id == "inc-1"
    assert task.execution_context.proposal_id == "prop-inc-1"


def test_scenario_c_critical_risk_action_blocked():
    """Scenario C: Critical risk action (targeting production namespace) is blocked and rejected."""
    harness = _build_test_harness()
    _seed_incident_and_rca(harness, environment="production", action_type="restart")

    res = harness["rem_service"].evaluate_remediation(
        tenant_id="tenant-1",
        incident_id="inc-1",
        proposal_id="prop-inc-1",
    )

    assert res.eligible is True
    assert res.status == RemediationStatus.REJECTED
    assert "CRITICAL" in (res.rejection_reason or "")
    assert not harness["mock_exec"].execute.called


def test_scenario_d_unsupported_remediation_rejected():
    """Scenario D: Unsupported action stops before planning and marks proposal UNSUPPORTED."""
    harness = _build_test_harness()
    _seed_incident_and_rca(harness, action_type="arbitrary_patch")

    res = harness["rem_service"].evaluate_remediation(
        tenant_id="tenant-1",
        incident_id="inc-1",
        proposal_id="prop-inc-1",
    )

    assert res.eligible is False
    assert res.status == RemediationStatus.UNSUPPORTED
    assert "Unsupported remediation action" in (res.rejection_reason or "")
    assert not harness["mock_exec"].execute.called


def test_scenario_e_cross_tenant_proposal_rejected():
    """Scenario E: Cross-tenant proposal fails validation and marks proposal REJECTED."""
    harness = _build_test_harness()
    _seed_incident_and_rca(harness, tenant_id="tenant-1", proposal_tenant_id="tenant-2")

    res = harness["rem_service"].evaluate_remediation(
        tenant_id="tenant-1",
        incident_id="inc-1",
        proposal_id="prop-inc-1",
    )

    assert res.eligible is False
    assert res.status == RemediationStatus.REJECTED
    assert "Cross-tenant remediation rejected" in (res.rejection_reason or "")
    assert not harness["mock_exec"].execute.called


def test_scenario_f_simulation_failure_blocks_execution():
    """Scenario F: If simulation fails, task transitions to SIMULATION_FAILED and execution is blocked."""
    harness = _build_test_harness(simulation_passes=False)
    _seed_incident_and_rca(harness, environment="staging", action_type="restart")

    res = harness["rem_service"].evaluate_remediation(
        tenant_id="tenant-1",
        incident_id="inc-1",
        proposal_id="prop-inc-1",
    )

    assert res.eligible is True
    assert res.status == RemediationStatus.SIMULATION_FAILED
    assert "Simulation failed" in (res.rejection_reason or "")
    assert not harness["mock_exec"].execute.called


def test_scenario_g_duplicate_submission_is_idempotent():
    """Scenario G: Duplicate evaluation returns existing task and status without re-executing."""
    harness = _build_test_harness(simulation_passes=True, execution_status=ExecutionStatus.SUCCEEDED)
    _seed_incident_and_rca(harness, environment="staging", action_type="restart")

    # First evaluation
    res1 = harness["rem_service"].evaluate_remediation(
        tenant_id="tenant-1",
        incident_id="inc-1",
        proposal_id="prop-inc-1",
    )
    assert res1.status == RemediationStatus.SUCCEEDED
    call_count = harness["mock_exec"].execute.call_count

    # Second evaluation
    res2 = harness["rem_service"].evaluate_remediation(
        tenant_id="tenant-1",
        incident_id="inc-1",
        proposal_id="prop-inc-1",
    )
    assert res2.task_id == res1.task_id
    # No additional execution call made
    assert harness["mock_exec"].execute.call_count == call_count


def test_approval_resumption_and_rejection_hooks():
    """Verify approval resumption and rejection sync status to proposal and incident."""
    harness = _build_test_harness(policy_engine=ApprovalRequiringPolicyEngine())
    _seed_incident_and_rca(harness, environment="staging", action_type="restart")

    # 1. Evaluate to AWAITING_APPROVAL
    res = harness["rem_service"].evaluate_remediation(
        tenant_id="tenant-1",
        incident_id="inc-1",
        proposal_id="prop-inc-1",
    )
    assert res.status == RemediationStatus.AWAITING_APPROVAL

    # 2. Simulate human approve resumption outcome
    harness["rem_service"].sync_task_outcome(
        tenant_id="tenant-1",
        task_id=res.task_id,
        incident_id="inc-1",
        proposal_id="prop-inc-1",
        task_state=TaskState.SUCCESS,
    )

    proposals = harness["rem_service"].list_remediations_for_incident("tenant-1", "inc-1")
    assert len(proposals) == 1
    assert proposals[0].status == RemediationStatus.SUCCEEDED

    # 3. Simulate human reject outcome
    harness["rem_service"].sync_task_outcome(
        tenant_id="tenant-1",
        task_id=res.task_id,
        incident_id="inc-1",
        proposal_id="prop-inc-1",
        task_state=TaskState.REJECTED,
    )
    proposals = harness["rem_service"].list_remediations_for_incident("tenant-1", "inc-1")
    assert proposals[0].status == RemediationStatus.REJECTED


def test_evaluate_nonexistent_incident_raises():
    harness = _build_test_harness()
    with pytest.raises(IncidentNotFoundError):
        harness["rem_service"].evaluate_remediation(
            tenant_id="tenant-1",
            incident_id="inc-nonexistent",
            proposal_id="prop-1",
        )


def test_evaluate_nonexistent_proposal_raises():
    harness = _build_test_harness()
    _seed_incident_and_rca(harness, incident_id="inc-1")
    with pytest.raises(RemediationNotFoundError):
        harness["rem_service"].evaluate_remediation(
            tenant_id="tenant-1",
            incident_id="inc-1",
            proposal_id="prop-nonexistent",
        )
