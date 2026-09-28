"""
Tests for AnthropicProvider.

Because calling the live Anthropic API in CI is impractical and costly,
all tests mock the anthropic.Anthropic client with the full expected object
hierarchy.

Covers:
  - Successful structured tool-use response → valid IntentSchema
  - Missing ANTHROPIC_API_KEY → EnvironmentError
  - Unsupported response_model → ValueError
  - Empty prompt → IntentParsingError
  - LLM does not call extract_intent tool → IntentParsingError
  - Anthropic API error → IntentParsingError (wrapped)
  - LLM returns invalid IntentSchema fields → IntentParsingError
"""

import asyncio
import os
from unittest.mock import MagicMock, patch

import pytest

from jarvis.domain.intent import IntentSchema
from jarvis.llm.anthropic_provider import AnthropicProvider, IntentParsingError


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_tool_use_block(input_data: dict) -> MagicMock:
    block = MagicMock()
    block.type = "tool_use"
    block.name = "extract_intent"
    block.input = input_data
    return block


def _make_message(blocks: list) -> MagicMock:
    msg = MagicMock()
    msg.content = blocks
    return msg


def _make_provider(api_key: str = "test-key") -> AnthropicProvider:
    with patch.dict(os.environ, {"ANTHROPIC_API_KEY": api_key}):
        with patch("jarvis.llm.anthropic_provider.anthropic.Anthropic"):
            return AnthropicProvider()


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

def test_provider_raises_when_api_key_missing():
    with patch.dict(os.environ, {}, clear=True):
        os.environ.pop("ANTHROPIC_API_KEY", None)
        with pytest.raises(EnvironmentError, match="ANTHROPIC_API_KEY"):
            AnthropicProvider()


def test_provider_initialises_with_api_key():
    with patch.dict(os.environ, {"ANTHROPIC_API_KEY": "sk-test"}):
        with patch("jarvis.llm.anthropic_provider.anthropic.Anthropic") as mock_cls:
            AnthropicProvider()
            mock_cls.assert_called_once_with(api_key="sk-test")


def test_provider_reads_model_and_max_tokens_from_env():
    env = {
        "ANTHROPIC_API_KEY": "sk-test",
        "JARVIS_LLM_MODEL": "claude-3-opus-20240229",
        "JARVIS_LLM_MAX_TOKENS": "256",
    }
    with patch.dict(os.environ, env):
        with patch("jarvis.llm.anthropic_provider.anthropic.Anthropic"):
            provider = AnthropicProvider()
    assert provider._model == "claude-3-opus-20240229"
    assert provider._max_tokens == 256


# ---------------------------------------------------------------------------
# Successful extraction
# ---------------------------------------------------------------------------

def test_complete_returns_valid_intent_schema():
    provider = _make_provider()

    tool_input = {
        "action": "deploy",
        "service": "payment-service",
        "environment": "staging",
        "version": "1.2.3",
        "replicas": 3,
    }

    mock_response = _make_message([_make_tool_use_block(tool_input)])
    provider._client.messages.create.return_value = mock_response

    result = asyncio.run(
        provider.complete(
            "Deploy payment-service version 1.2.3 to staging with 3 replicas",
            IntentSchema,
        )
    )

    assert isinstance(result, IntentSchema)
    assert result.action == "deploy"
    assert result.service == "payment-service"
    assert result.environment == "staging"
    assert result.version == "1.2.3"
    assert result.replicas == 3


def test_complete_without_optional_fields_succeeds():
    provider = _make_provider()

    tool_input = {
        "action": "deploy",
        "service": "nginx",
        "environment": "development",
    }

    mock_response = _make_message([_make_tool_use_block(tool_input)])
    provider._client.messages.create.return_value = mock_response

    result = asyncio.run(
        provider.complete(
            "Deploy nginx to development",
            IntentSchema,
        )
    )

    assert result.version is None
    assert result.replicas is None


# ---------------------------------------------------------------------------
# Guard conditions
# ---------------------------------------------------------------------------

def test_complete_raises_for_unsupported_response_model():
    provider = _make_provider()

    with pytest.raises(ValueError, match="AnthropicProvider only supports IntentSchema"):
        asyncio.run(provider.complete("Some prompt", dict))


def test_complete_raises_for_empty_prompt():
    provider = _make_provider()

    with pytest.raises(IntentParsingError, match="Prompt cannot be empty"):
        asyncio.run(provider.complete("   ", IntentSchema))


def test_complete_raises_when_llm_does_not_call_tool():
    provider = _make_provider()

    # Return a text block instead of a tool_use block
    text_block = MagicMock()
    text_block.type = "text"
    text_block.text = "I cannot determine the intent."

    mock_response = _make_message([text_block])
    provider._client.messages.create.return_value = mock_response

    with pytest.raises(IntentParsingError, match="did not call the extract_intent tool"):
        asyncio.run(provider.complete("Do something", IntentSchema))


def test_complete_wraps_api_error_as_intent_parsing_error():
    import anthropic as anthropic_module

    provider = _make_provider()
    provider._client.messages.create.side_effect = anthropic_module.APIError(
        message="Internal server error",
        request=MagicMock(),
        body=None,
    )

    with pytest.raises(IntentParsingError, match="LLM API error"):
        asyncio.run(provider.complete("Deploy something", IntentSchema))


def test_complete_raises_when_tool_input_fails_pydantic_validation():
    provider = _make_provider()

    # replicas must be >= 1
    tool_input = {
        "action": "deploy",
        "service": "my-service",
        "environment": "production",
        "replicas": 0,
    }

    mock_response = _make_message([_make_tool_use_block(tool_input)])
    provider._client.messages.create.return_value = mock_response

    with pytest.raises(IntentParsingError, match="failed IntentSchema validation"):
        asyncio.run(provider.complete("Deploy my-service to production", IntentSchema))

