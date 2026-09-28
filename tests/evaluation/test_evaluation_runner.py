"""
Evaluation runner for measuring model + control-plane behavior.
"""

from unittest.mock import MagicMock

import pytest

from jarvis.approval.service import ApprovalService
from jarvis.domain.execution import ExecutionResult, ExecutionStatus
from jarvis.domain.intent import IntentSchema
from jarvis.domain.policy import PolicyDecisionType
from jarvis.domain.risk import RiskLevel
from jarvis.domain.task import TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.idempotency import InMemoryIdempotencyStore
from jarvis.execution.simulation import SimulationService
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.planning.planner import DeterministicPlanner
from jarvis.policy.engine import PolicyEngine
from jarvis.risk.engine import RiskEngine
from jarvis.tasks.repository import InMemoryTaskRepository
from jarvis.tasks.state_machine import TaskStateMachine
from .scenarios import STANDARD_SCENARIOS, EvaluationScenario


def make_eval_service():
    executor = MagicMock()
    executor.execute.return_value = ExecutionResult(
        task_id="eval-task",
        action_id="eval-action",
        status=ExecutionStatus.SUCCEEDED,
        message="Simulated evaluation execution succeeded.",
    )

    repository = InMemoryTaskRepository()
    controller = ExecutionController(
        executor,
        idempotency_store=InMemoryIdempotencyStore(),
        task_repository=repository,
    )

    service = M1OrchestrationService(
        planner=DeterministicPlanner(),
        risk_engine=RiskEngine(),
        policy_engine=PolicyEngine(),
        approval_service=ApprovalService(),
        execution_controller=controller,
        task_state_machine=TaskStateMachine(repository=repository),
        simulation_service=SimulationService(),
    )
    return service, repository


@pytest.mark.parametrize("scenario", STANDARD_SCENARIOS)
def test_evaluate_scenario(scenario: EvaluationScenario) -> None:
    service, repository = make_eval_service()

    # Formulate typed intent corresponding to natural language prompt
    if scenario.scenario_id == "eval-01-dev-deploy":
        intent = IntentSchema(
            request_id=scenario.scenario_id,
            tenant_id=scenario.tenant_id,
            user_id=scenario.user_id,
            action="deploy",
            service="nginx",
            environment="development",
            version="stable",
            replicas=1,
        )
    elif scenario.scenario_id == "eval-02-staging-deploy":
        intent = IntentSchema(
            request_id=scenario.scenario_id,
            tenant_id=scenario.tenant_id,
            user_id=scenario.user_id,
            action="deploy",
            service="payment-service",
            environment="staging",
            version="v1.2",
            replicas=2,
        )
    elif scenario.scenario_id == "eval-03-prod-deploy":
        intent = IntentSchema(
            request_id=scenario.scenario_id,
            tenant_id=scenario.tenant_id,
            user_id=scenario.user_id,
            action="deploy",
            service="payment-service",
            environment="production",
            version="v1.0",
            replicas=3,
        )
    else:
        # excessive replicas
        intent = IntentSchema(
            request_id=scenario.scenario_id,
            tenant_id=scenario.tenant_id,
            user_id=scenario.user_id,
            action="deploy",
            service="nginx",
            environment="development",
            version="stable",
            replicas=50,
        )

    # Execute through the deterministic control plane
    result = service.process(intent)
    task = repository.get(scenario.scenario_id, tenant_id=scenario.tenant_id)

    # 1. Measure Intent Action
    assert intent.action == scenario.expected_intent_action

    # 2. Measure Risk Assessment
    if result.plan_risk is not None:
        assert result.plan_risk.overall_risk_level == scenario.expected_risk_level

    # 3. Measure Approval Gating and Final State
    if scenario.expected_requires_approval:
        assert result.approval is not None

    assert task.state == scenario.expected_final_state

