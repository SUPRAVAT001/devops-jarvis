import asyncio

import pytest

from jarvis.domain.intent import IntentSchema
from jarvis.llm.mock import IntentParsingError, MockLLMProvider


def test_mock_provider_returns_validated_intent():
    provider = MockLLMProvider()

    intent = asyncio.run(
        provider.complete(
            "deploy jarvis-demo version stable to development with 3 replicas",
            IntentSchema,
        )
    )

    assert isinstance(intent, IntentSchema)
    assert intent.action == "deploy"
    assert intent.service == "jarvis-demo"
    assert intent.environment == "development"
    assert intent.version == "stable"
    assert intent.replicas == 3


def test_mock_provider_rejects_empty_prompt():
    provider = MockLLMProvider()

    with pytest.raises(IntentParsingError, match="Prompt cannot be empty"):
        asyncio.run(
            provider.complete(
                "",
                IntentSchema,
            )
        )


def test_mock_provider_rejects_unsupported_action():
    provider = MockLLMProvider()

    with pytest.raises(
        IntentParsingError,
        match="only supports deployment requests",
    ):
        asyncio.run(
            provider.complete(
                "scale jarvis-demo to 3 replicas in development",
                IntentSchema,
            )
        )


def test_mock_provider_rejects_unknown_service():
    provider = MockLLMProvider()

    with pytest.raises(
        IntentParsingError,
        match="supported deployment service",
    ):
        asyncio.run(
            provider.complete(
                "deploy unknown-service version stable to development",
                IntentSchema,
            )
        )


def test_mock_provider_rejects_unknown_environment():
    provider = MockLLMProvider()

    with pytest.raises(
        IntentParsingError,
        match="deployment environment",
    ):
        asyncio.run(
            provider.complete(
                "deploy jarvis-demo version stable to testing",
                IntentSchema,
            )
        )


def test_mock_provider_rejects_unsupported_response_model():
    provider = MockLLMProvider()

    class UnsupportedModel:
        pass

    with pytest.raises(ValueError, match="only supports IntentSchema"):
        asyncio.run(
            provider.complete(
                "deploy nginx version stable to development",
                UnsupportedModel,
            )
        )