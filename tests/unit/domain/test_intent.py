from jarvis.domain.intent import IntentSchema


def test_valid_deployment_intent():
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

    assert intent.action == "deploy"
    assert intent.service == "payment-service"
    assert intent.environment == "staging"
    assert intent.version == "2.4.1"
    assert intent.replicas == 3


def test_replicas_must_be_at_least_one():
    from pydantic import ValidationError

    try:
        IntentSchema(
            request_id="req-002",
            tenant_id="tenant-001",
            user_id="user-001",
            action="deploy",
            service="payment-service",
            environment="staging",
            replicas=0,
        )
    except ValidationError:
        return

    raise AssertionError("Expected ValidationError for replicas=0")