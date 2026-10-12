"""
Remediation Outcome Service for DevOps Jarvis (M4 Phase 2).

Tracks the full lifecycle of remediation proposals from initial formulation
through evaluation, human approval, simulation, execution, and verification.
"""

from __future__ import annotations

from datetime import datetime, timezone
import logging
from typing import Any
from uuid import uuid4

from jarvis.domain.memory import RemediationOutcomeRecord
from jarvis.domain.rca import RemediationProposal
from jarvis.memory.repository import PostgresIncidentMemoryRepository

logger = logging.getLogger(__name__)


class RemediationOutcomeService:
    """
    Manages durable remediation outcome records.
    """

    def __init__(
        self,
        repo: PostgresIncidentMemoryRepository | None = None,
        memory_repo: PostgresIncidentMemoryRepository | None = None,
    ) -> None:
        self._repo = repo or memory_repo or PostgresIncidentMemoryRepository()

    def create_proposal_record(
        self,
        *,
        tenant_id: str,
        incident_id: str,
        proposal_id: str,
        action_type: str,
        target_service: str,
        target_workload: str | None = None,
        target_environment: str = "production",
        target_namespace: str | None = None,
        rca_analysis_id: str | None = None,
        proposed_intent: dict[str, Any] | None = None,
        requires_approval: bool = False,
    ) -> RemediationOutcomeRecord:
        """Convenience method for creating a remediation proposal record directly."""
        now = datetime.now(timezone.utc)
        record = RemediationOutcomeRecord(
            outcome_id=str(uuid4()),
            tenant_id=tenant_id,
            incident_id=incident_id,
            proposal_id=proposal_id,
            rca_analysis_id=rca_analysis_id,
            action_type=action_type,
            target_service=target_service,
            target_workload=target_workload,
            target_environment=target_environment,
            target_namespace=target_namespace,
            proposed_intent=proposed_intent,
            requires_approval=requires_approval,
            final_outcome="PROPOSED",
            created_at=now,
            updated_at=now,
        )
        return self._repo.save_remediation_outcome(record)

    def record_risk_and_policy(
        self,
        *,
        tenant_id: str,
        proposal_id: str,
        risk_level: str | None = None,
        policy_status: str | None = None,
        requires_approval: bool = False,
    ) -> RemediationOutcomeRecord | None:
        return self.record_evaluation_result(
            tenant_id=tenant_id,
            proposal_id=proposal_id,
            risk_level=risk_level,
            policy_status=policy_status,
            requires_approval=requires_approval,
        )

    def record_approval_decision(
        self,
        *,
        tenant_id: str,
        proposal_id: str,
        approval_status: str,
    ) -> RemediationOutcomeRecord | None:
        return self.record_evaluation_result(
            tenant_id=tenant_id,
            proposal_id=proposal_id,
            approval_status=approval_status,
        )

    def record_simulation_result(
        self,
        *,
        tenant_id: str,
        proposal_id: str,
        simulation_passed: bool,
        simulation_result: dict[str, Any] | None = None,
    ) -> RemediationOutcomeRecord | None:
        return self.record_evaluation_result(
            tenant_id=tenant_id,
            proposal_id=proposal_id,
            simulation_passed=simulation_passed,
            simulation_result=simulation_result,
        )

    def record_proposal(
        self,
        *,
        proposal: RemediationProposal,
        rca_analysis_id: str | None = None,
    ) -> RemediationOutcomeRecord:
        """
        Record the initial creation of a remediation proposal.
        """
        existing = self._repo.get_outcome_by_proposal_id(
            tenant_id=proposal.tenant_id,
            proposal_id=proposal.remediation_id,
        )
        if existing:
            return existing


        now = datetime.now(timezone.utc)
        record = RemediationOutcomeRecord(
            outcome_id=str(uuid4()),
            tenant_id=proposal.tenant_id,
            incident_id=proposal.incident_id,
            proposal_id=proposal.remediation_id,
            rca_analysis_id=rca_analysis_id,
            action_type=proposal.action_type,
            target_service=proposal.target_service,
            target_workload=proposal.target_workload,
            target_environment=proposal.target_environment,
            target_namespace=proposal.target_namespace,
            proposed_intent=proposal.proposed_intent.model_dump() if proposal.proposed_intent else None,
            requires_approval=proposal.requires_human_review,
            final_outcome="PROPOSED",
            created_at=now,
            updated_at=now,
        )

        saved = self._repo.save_remediation_outcome(record)
        logger.info(
            "REMEDIATION_OUTCOME_PROPOSED: proposal=%s incident=%s tenant=%s action=%s",
            proposal.remediation_id, proposal.incident_id, proposal.tenant_id, proposal.action_type,
        )
        return saved

    def record_evaluation_result(
        self,
        *,
        tenant_id: str,
        proposal_id: str,
        risk_level: str | None = None,
        risk_assessment: dict[str, Any] | None = None,
        policy_status: str | None = None,
        policy_evaluation: dict[str, Any] | None = None,
        requires_approval: bool = False,
        approval_status: str | None = None,
        simulation_passed: bool | None = None,
        simulation_result: dict[str, Any] | None = None,
        task_id: str | None = None,
        status: str | None = None,
    ) -> RemediationOutcomeRecord | None:
        """
        Update remediation record with M1 pre-execution governance results.
        """
        record = self._repo.get_outcome_by_proposal_id(tenant_id=tenant_id, proposal_id=proposal_id)
        if not record:
            return None

        if risk_level is not None:
            record.risk_level = risk_level
        if risk_assessment is not None:
            record.risk_assessment = risk_assessment
        if policy_status is not None:
            record.policy_status = policy_status
        if policy_evaluation is not None:
            record.policy_evaluation = policy_evaluation
        record.requires_approval = requires_approval
        if approval_status is not None:
            record.approval_status = approval_status
        if simulation_passed is not None:
            record.simulation_passed = simulation_passed
        if simulation_result is not None:
            record.simulation_result = simulation_result
        if task_id is not None:
            record.task_id = task_id
        if status is not None:
            record.final_outcome = status.upper()

        record.updated_at = datetime.now(timezone.utc)
        return self._repo.save_remediation_outcome(record)

    def record_execution_result(
        self,
        *,
        tenant_id: str,
        proposal_id: str,
        execution_status: str,
        execution_result: dict[str, Any] | None = None,
        task_id: str | None = None,
    ) -> RemediationOutcomeRecord | None:
        """
        Update remediation record with ExecutionController outcome.
        """
        record = self._repo.get_outcome_by_proposal_id(tenant_id=tenant_id, proposal_id=proposal_id)
        if not record:
            return None

        record.execution_status = execution_status
        if execution_result is not None:
            record.execution_result = execution_result
        if task_id is not None:
            record.task_id = task_id

        if execution_status.lower() in ("succeeded", "success"):
            record.final_outcome = "EXECUTED"
        elif execution_status.lower() in ("failed", "failure"):
            record.final_outcome = "EXECUTION_FAILED"

        record.updated_at = datetime.now(timezone.utc)
        return self._repo.save_remediation_outcome(record)

    def record_verification_result(
        self,
        *,
        tenant_id: str,
        proposal_id: str,
        verification_status: str,
        verification_result: dict[str, Any] | None = None,
        rollback_occurred: bool = False,
        rollback_result: dict[str, Any] | None = None,
        recovery_duration_seconds: float | None = None,
    ) -> RemediationOutcomeRecord | None:
        """
        Update remediation record with post-execution verification and recovery outcome.
        """
        record = self._repo.get_outcome_by_proposal_id(tenant_id=tenant_id, proposal_id=proposal_id)
        if not record:
            return None

        record.verification_status = verification_status
        if verification_result is not None:
            record.verification_result = verification_result
        record.rollback_occurred = rollback_occurred
        if rollback_result is not None:
            record.rollback_result = rollback_result
        if recovery_duration_seconds is not None:
            record.recovery_duration_seconds = recovery_duration_seconds

        if rollback_occurred:
            record.final_outcome = "ROLLED_BACK"
        elif verification_status.lower() in ("verified_healthy", "healthy", "succeeded", "success", "recovered"):
            record.final_outcome = "SUCCEEDED"
        else:
            record.final_outcome = "VERIFICATION_FAILED"

        record.updated_at = datetime.now(timezone.utc)
        return self._repo.save_remediation_outcome(record)

    def get_outcome(self, *, tenant_id: str, proposal_id: str) -> RemediationOutcomeRecord | None:
        return self._repo.get_outcome_by_proposal_id(tenant_id=tenant_id, proposal_id=proposal_id)

    def list_outcomes_for_incident(self, *, tenant_id: str, incident_id: str) -> list[RemediationOutcomeRecord]:
        return self._repo.list_outcomes_for_incident(tenant_id=tenant_id, incident_id=incident_id)


_global_remediation_outcome_service: RemediationOutcomeService | None = None


def get_remediation_outcome_service() -> RemediationOutcomeService:
    global _global_remediation_outcome_service
    if _global_remediation_outcome_service is None:
        _global_remediation_outcome_service = RemediationOutcomeService()
    return _global_remediation_outcome_service
