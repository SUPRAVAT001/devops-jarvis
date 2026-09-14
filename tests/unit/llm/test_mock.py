import pytest

from jarvis.domain.intent import IntentSchema
from jarvis.llm.mock import IntentParsingError, MockIntentProvider


def test_mock_provider_parses_deployment_prompt():
    provider = MockIntentProvider()

    intent = provider.parse(
        prompt="deploy jarvis-demo version stable to development with 3 replicas",
        request_id="request-001",
        tenant_id="tenant-001",
        user_id="user-001",
    )

    assert isinstance(intent, IntentSchema)
    assert intent.request_id == "request-001"
    assert intent.tenant_id == "tenant-001"
    assert intent.user_id == "user-001"
    assert intent.action == "deploy"
    assert intent.service == "jarvis-demo"
    assert intent.environment == "development"
    assert intent.version == "stable"
    assert intent.replicas == 3


def test_mock_provider_rejects_empty_prompt():
    provider = MockIntentProvider()

    with pytest.raises(IntentParsingError, match="Prompt cannot be empty"):
        provider.parse(
            prompt="",
            request_id="request-001",
            tenant_id="tenant-001",
            user_id="user-001",
        )


def test_mock_provider_rejects_unsupported_action():
    provider = MockIntentProvider()

    with pytest.raises(
        IntentParsingError,
        match="only supports deployment requests",
    ):
        provider.parse(
            prompt="scale jarvis-demo to 3 replicas in development",
            request_id="request-001",
            tenant_id="tenant-001",
            user_id="user-001",
        )


def test_mock_provider_rejects_unknown_service():
    provider = MockIntentProvider()

    with pytest.raises(
        IntentParsingError,
        match="supported deployment service",
    ):
        provider.parse(
            prompt="deploy unknown-service version stable to development",
            request_id="request-001",
            tenant_id="tenant-001",
            user_id="user-001",
        )


def test_mock_provider_rejects_unknown_environment():
    provider = MockIntentProvider()

    with pytest.raises(
        IntentParsingError,
        match="deployment environment",
    ):
        provider.parse(
            prompt="deploy jarvis-demo version stable to testing",
            request_id="request-001",
            tenant_id="tenant-001",
            user_id="user-001",
        )


def test_mock_provider_preserves_authenticated_context():
    provider = MockIntentProvider()

    intent = provider.parse(
        prompt="deploy nginx version 1.2.3 to staging",
        request_id="request-123",
        tenant_id="tenant-456",
        user_id="user-789",
    )

    assert intent.request_id == "request-123"
    assert intent.tenant_id == "tenant-456"
    assert intent.user_id == "user-789"
