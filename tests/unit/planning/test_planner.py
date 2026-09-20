import pytest
from uuid import UUID



from jarvis.domain.intent import IntentSchema
from jarvis.planning.planner import (
    DeterministicPlanner,
    PlanningError,
)


def create_intent(**overrides):
    values = {
        "request_id": "req-001",
        "tenant_id": "tenant-001",
        "user_id": "user-001",
        "action": "deploy",
        "service": "payment-service",
        "environment": "staging",
        "version": "2.4.1",
        "replicas": 3,
    }

    values.update(overrides)

    return IntentSchema(**values)


def test_planner_creates_deployment_action():
    planner = DeterministicPlanner()

    actions = planner.create_plan(create_intent())

    assert len(actions) == 1

    action = actions[0]


    assert action.namespace == "staging"

    assert action.replicas == 3
    assert action.workload_name == "payment-service"
    assert action.image_repository == "payment-service"
    assert action.image_tag == "2.4.1"
    assert action.strategy == "ROLLING"
    assert action.max_surge == 1
    assert action.max_unavailable == 0
    assert isinstance(action.requested_by, UUID)

def test_planner_rejects_unsupported_action():
    planner = DeterministicPlanner()

    intent = create_intent(action="delete")

    with pytest.raises(PlanningError):
        planner.create_plan(intent)


def test_planner_requires_version():
    planner = DeterministicPlanner()

    intent = create_intent(version=None)

    with pytest.raises(PlanningError):
        planner.create_plan(intent)


def test_planner_creates_production_deployment_action():
    planner = DeterministicPlanner()

    intent = create_intent(environment="production")

    actions = planner.create_plan(intent)

    assert len(actions) == 1
    assert actions[0].namespace == "production"

def test_planner_maps_user_id_to_deterministic_requested_by():
    intent = IntentSchema(
        request_id="req-001",
        tenant_id="tenant-001",
        user_id="user-001",
        action="deploy",
        service="payment-service",
        environment="staging",
        version="2.4.1",
        replicas=3,
    )

    planner = DeterministicPlanner()

    first = planner.create_plan(intent)[0]
    second = planner.create_plan(intent)[0]

    assert first.requested_by == second.requested_by