"""
Tests for OpaEngine.

All tests mock urllib.request.urlopen — no OPA server is required.

Covers:
  - LOW risk → ALLOW
  - MEDIUM risk → ALLOW
  - HIGH risk → REQUIRE_APPROVAL
  - CRITICAL risk → REQUIRE_APPROVAL (block)
  - OPA connection error + fallback disabled → OpaConnectionError
  - OPA connection error + fallback enabled → deterministic fallback
  - OPA returns no matching rule → defaults to REQUIRE_APPROVAL
  - Input document structure is correct
"""

import io
import json
import os
import urllib.error
from unittest.mock import MagicMock, patch

import pytest

from jarvis.domain.policy import PolicyDecisionType
from jarvis.domain.risk import RiskAssessment, RiskLevel
from jarvis.policy.opa_engine import OpaEngine, OpaConnectionError


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

def _risk(level: RiskLevel) -> RiskAssessment:
    from jarvis.domain.risk import RiskAssessment

    return RiskAssessment(
        level=level,
        requires_approval=(level in {RiskLevel.HIGH}),
        block=(level == RiskLevel.CRITICAL),
        autonomous_execution_allowed=(level in {RiskLevel.LOW, RiskLevel.MEDIUM}),
        reasons=[f"{level.value} risk assessment."],
    )


def _make_engine(*, fallback: bool = False) -> OpaEngine:
    env = {
        "JARVIS_OPA_URL": "http://opa-test:8181",
        "JARVIS_OPA_FALLBACK_ENABLED": "true" if fallback else "false",
    }
    with patch.dict(os.environ, env):
        return OpaEngine()


def _mock_opa_response(result: dict):
    """Return a mock that urlopen returns with a JSON body."""
    body = json.dumps({"result": result}).encode()
    cm = MagicMock()
    cm.__enter__ = MagicMock(return_value=cm)
    cm.__exit__ = MagicMock(return_value=False)
    cm.read = MagicMock(return_value=body)
    return cm


# ---------------------------------------------------------------------------
# Decision outcomes
# ---------------------------------------------------------------------------

def test_low_risk_returns_allow():
    engine = _make_engine()
    opa_result = {"allow": True, "require_approval": False, "block": False}

    with patch("urllib.request.urlopen", return_value=_mock_opa_response(opa_result)):
        decision = engine.evaluate(_risk(RiskLevel.LOW))

    assert decision.decision == PolicyDecisionType.ALLOW


def test_medium_risk_returns_allow():
    engine = _make_engine()
    opa_result = {"allow": True, "require_approval": False, "block": False}

    with patch("urllib.request.urlopen", return_value=_mock_opa_response(opa_result)):
        decision = engine.evaluate(_risk(RiskLevel.MEDIUM))

    assert decision.decision == PolicyDecisionType.ALLOW


def test_high_risk_returns_require_approval():
    engine = _make_engine()
    opa_result = {"allow": False, "require_approval": True, "block": False}

    with patch("urllib.request.urlopen", return_value=_mock_opa_response(opa_result)):
        decision = engine.evaluate(_risk(RiskLevel.HIGH))

    assert decision.decision == PolicyDecisionType.REQUIRE_APPROVAL


def test_critical_risk_returns_require_approval_via_block():
    engine = _make_engine()
    opa_result = {"allow": False, "require_approval": False, "block": True}

    with patch("urllib.request.urlopen", return_value=_mock_opa_response(opa_result)):
        decision = engine.evaluate(_risk(RiskLevel.CRITICAL))

    assert decision.decision == PolicyDecisionType.REQUIRE_APPROVAL


def test_no_matching_opa_rule_defaults_to_require_approval():
    """If OPA returns an empty result (no matching rules), we default to approval."""
    engine = _make_engine()
    opa_result = {}

    with patch("urllib.request.urlopen", return_value=_mock_opa_response(opa_result)):
        decision = engine.evaluate(_risk(RiskLevel.HIGH))

    assert decision.decision == PolicyDecisionType.REQUIRE_APPROVAL


# ---------------------------------------------------------------------------
# Connection error + fallback
# ---------------------------------------------------------------------------

def test_connection_error_raises_when_fallback_disabled():
    engine = _make_engine(fallback=False)

    with patch("urllib.request.urlopen", side_effect=urllib.error.URLError("refused")):
        with pytest.raises(OpaConnectionError):
            engine.evaluate(_risk(RiskLevel.HIGH))


def test_connection_error_uses_fallback_when_enabled():
    engine = _make_engine(fallback=True)

    with patch("urllib.request.urlopen", side_effect=urllib.error.URLError("refused")):
        decision = engine.evaluate(_risk(RiskLevel.HIGH))

    assert decision.decision == PolicyDecisionType.REQUIRE_APPROVAL
    assert "fallback" in decision.policy


def test_fallback_allows_low_risk():
    engine = _make_engine(fallback=True)

    with patch("urllib.request.urlopen", side_effect=urllib.error.URLError("refused")):
        decision = engine.evaluate(_risk(RiskLevel.LOW))

    assert decision.decision == PolicyDecisionType.ALLOW


# ---------------------------------------------------------------------------
# Input document structure
# ---------------------------------------------------------------------------

def test_opa_input_document_contains_risk_level():
    engine = _make_engine()
    opa_result = {"allow": True}
    captured_request = {}

    def fake_urlopen(request, timeout=None):
        captured_request["data"] = json.loads(request.data)
        return _mock_opa_response(opa_result)

    with patch("urllib.request.urlopen", side_effect=fake_urlopen):
        engine.evaluate(_risk(RiskLevel.LOW))

    assert captured_request["data"]["input"]["risk_level"] == "low"


def test_opa_request_url_uses_correct_policy_path():
    engine = _make_engine()
    opa_result = {"allow": True}
    captured_url = {}

    def fake_urlopen(request, timeout=None):
        captured_url["url"] = request.full_url
        return _mock_opa_response(opa_result)

    with patch("urllib.request.urlopen", side_effect=fake_urlopen):
        engine.evaluate(_risk(RiskLevel.LOW))

    assert "/v1/data/jarvis/m1" in captured_url["url"]


def test_opa_policy_field_includes_opa_prefix():
    engine = _make_engine()
    opa_result = {"allow": True}

    with patch("urllib.request.urlopen", return_value=_mock_opa_response(opa_result)):
        decision = engine.evaluate(_risk(RiskLevel.LOW))

    assert decision.policy.startswith("opa:")
