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
import shutil
import subprocess
import urllib.error
from unittest.mock import MagicMock, patch

import pytest

from jarvis.domain.policy import PolicyDecisionType
from jarvis.domain.risk import RiskAssessment, RiskLevel
from jarvis.policy.opa_engine import EMBEDDED_REGO_POLICY, OpaEngine, OpaConnectionError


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
    assert decision.policy in {"opa:jarvis/m1", "fallback:fail-closed"}


def test_missing_opa_cli_fails_closed_for_low_risk():
    """When OPA CLI is missing, LOW risk must fail closed (REQUIRE_APPROVAL), never ALLOW."""
    engine = _make_engine(fallback=True)

    with patch("shutil.which", return_value=None), \
         patch("urllib.request.urlopen", side_effect=urllib.error.URLError("refused")):
        decision = engine.evaluate(_risk(RiskLevel.LOW))

    assert decision.decision == PolicyDecisionType.REQUIRE_APPROVAL
    assert decision.policy == "fallback:fail-closed"
    assert "OPA CLI executable not found" in decision.reasons[0]


def test_missing_opa_cli_fails_closed_for_high_risk():
    """When OPA CLI is missing, HIGH risk must fail closed (REQUIRE_APPROVAL)."""
    engine = _make_engine(fallback=True)

    with patch("shutil.which", return_value=None), \
         patch("urllib.request.urlopen", side_effect=urllib.error.URLError("refused")):
        decision = engine.evaluate(_risk(RiskLevel.HIGH))

    assert decision.decision == PolicyDecisionType.REQUIRE_APPROVAL
    assert decision.policy == "fallback:fail-closed"


def test_local_evaluation_executes_embedded_rego_policy_for_all_risk_levels():
    """Verify local evaluation runs opa eval CLI with EMBEDDED_REGO_POLICY and respects Rego rules."""
    engine = _make_engine(fallback=True)
    captured_commands = []

    def fake_subprocess_run(cmd, capture_output=True, text=True, timeout=None, check=False):
        captured_commands.append(cmd)
        assert cmd[1] == "eval"
        assert cmd[2] == "--format"
        assert cmd[3] == "json"
        assert cmd[4] == "--data"
        policy_path = cmd[5]
        assert cmd[6] == "--input"
        input_path = cmd[7]
        assert cmd[8] == "data.jarvis.m1"

        with open(policy_path, "r", encoding="utf-8") as f:
            policy_content = f.read()
        assert policy_content == EMBEDDED_REGO_POLICY

        with open(input_path, "r", encoding="utf-8") as f:
            input_content = json.load(f)

        risk_level = input_content.get("risk_level")
        if risk_level in ("low", "medium"):
            res = {"allow": True, "require_approval": False, "block": False}
        elif risk_level == "high":
            res = {"allow": False, "require_approval": True, "block": False}
        elif risk_level == "critical":
            res = {"allow": False, "require_approval": False, "block": True}
        else:
            res = {}

        stdout = json.dumps({"result": [{"expressions": [{"value": res}]}]})
        return subprocess.CompletedProcess(cmd, returncode=0, stdout=stdout, stderr="")

    with patch("shutil.which", return_value="/usr/local/bin/opa"), \
         patch("urllib.request.urlopen", side_effect=urllib.error.URLError("refused")), \
         patch("subprocess.run", side_effect=fake_subprocess_run):

        dec_low = engine.evaluate(_risk(RiskLevel.LOW))
        assert dec_low.decision == PolicyDecisionType.ALLOW
        assert dec_low.policy == "opa:jarvis/m1"

        dec_med = engine.evaluate(_risk(RiskLevel.MEDIUM))
        assert dec_med.decision == PolicyDecisionType.ALLOW
        assert dec_med.policy == "opa:jarvis/m1"

        dec_high = engine.evaluate(_risk(RiskLevel.HIGH))
        assert dec_high.decision == PolicyDecisionType.REQUIRE_APPROVAL
        assert dec_high.policy == "opa:jarvis/m1"

        dec_crit = engine.evaluate(_risk(RiskLevel.CRITICAL))
        assert dec_crit.decision == PolicyDecisionType.REQUIRE_APPROVAL
        assert dec_crit.policy == "opa:jarvis/m1"

    assert len(captured_commands) == 4


@pytest.mark.parametrize("risk_level", [RiskLevel.LOW, RiskLevel.MEDIUM, RiskLevel.HIGH, RiskLevel.CRITICAL])
def test_http_and_local_decision_parity(risk_level):
    """Confirm HTTP OPA evaluation and local OPA CLI evaluation yield identical decisions."""
    engine_http = _make_engine(fallback=False)
    engine_local = _make_engine(fallback=True)

    def get_opa_result(level: str):
        if level in ("low", "medium"):
            return {"allow": True, "require_approval": False, "block": False}
        elif level == "high":
            return {"allow": False, "require_approval": True, "block": False}
        elif level == "critical":
            return {"allow": False, "require_approval": False, "block": True}
        return {}

    expected_opa_result = get_opa_result(risk_level.value)

    # 1. Primary HTTP path
    with patch("urllib.request.urlopen", return_value=_mock_opa_response(expected_opa_result)):
        http_decision = engine_http.evaluate(_risk(risk_level))

    # 2. Local fallback path
    stdout = json.dumps({"result": [{"expressions": [{"value": expected_opa_result}]}]})
    fake_proc = subprocess.CompletedProcess(["opa", "eval"], returncode=0, stdout=stdout, stderr="")

    with patch("shutil.which", return_value="/usr/local/bin/opa"), \
         patch("urllib.request.urlopen", side_effect=urllib.error.URLError("refused")), \
         patch("subprocess.run", return_value=fake_proc):
        local_decision = engine_local.evaluate(_risk(risk_level))

    assert local_decision.decision == http_decision.decision
    assert local_decision.reasons == http_decision.reasons
    assert local_decision.policy == http_decision.policy


def test_local_eval_timeout_fails_closed():
    engine = _make_engine(fallback=True)
    with patch("shutil.which", return_value="/usr/local/bin/opa"), \
         patch("urllib.request.urlopen", side_effect=urllib.error.URLError("refused")), \
         patch("subprocess.run", side_effect=subprocess.TimeoutExpired(cmd=["opa"], timeout=5)):
        decision = engine.evaluate(_risk(RiskLevel.LOW))

    assert decision.decision == PolicyDecisionType.REQUIRE_APPROVAL
    assert "fail-closed" in decision.policy
    assert "timed out" in decision.reasons[0].lower()


def test_local_eval_nonzero_exit_fails_closed():
    engine = _make_engine(fallback=True)
    proc = subprocess.CompletedProcess(["opa"], returncode=1, stdout="", stderr="rego compile error")
    with patch("shutil.which", return_value="/usr/local/bin/opa"), \
         patch("urllib.request.urlopen", side_effect=urllib.error.URLError("refused")), \
         patch("subprocess.run", return_value=proc):
        decision = engine.evaluate(_risk(RiskLevel.LOW))

    assert decision.decision == PolicyDecisionType.REQUIRE_APPROVAL
    assert "fail-closed" in decision.policy
    assert "exit code 1" in decision.reasons[0].lower()


def test_local_eval_invalid_json_fails_closed():
    engine = _make_engine(fallback=True)
    proc = subprocess.CompletedProcess(["opa"], returncode=0, stdout="Not JSON!", stderr="")
    with patch("shutil.which", return_value="/usr/local/bin/opa"), \
         patch("urllib.request.urlopen", side_effect=urllib.error.URLError("refused")), \
         patch("subprocess.run", return_value=proc):
        decision = engine.evaluate(_risk(RiskLevel.LOW))

    assert decision.decision == PolicyDecisionType.REQUIRE_APPROVAL
    assert "fail-closed" in decision.policy
    assert "invalid opa output" in decision.reasons[0].lower()


def test_local_eval_contradictory_output_fails_closed():
    engine = _make_engine(fallback=True)
    bad_output = {"result": [{"expressions": [{"value": {"allow": True, "block": True}}]}]}
    proc = subprocess.CompletedProcess(["opa"], returncode=0, stdout=json.dumps(bad_output), stderr="")
    with patch("shutil.which", return_value="/usr/local/bin/opa"), \
         patch("urllib.request.urlopen", side_effect=urllib.error.URLError("refused")), \
         patch("subprocess.run", return_value=proc):
        decision = engine.evaluate(_risk(RiskLevel.LOW))

    assert decision.decision == PolicyDecisionType.REQUIRE_APPROVAL
    assert "fail-closed" in decision.policy


def test_local_eval_empty_result_defaults_to_require_approval():
    engine = _make_engine(fallback=True)
    empty_output = {"result": []}
    proc = subprocess.CompletedProcess(["opa"], returncode=0, stdout=json.dumps(empty_output), stderr="")
    with patch("shutil.which", return_value="/usr/local/bin/opa"), \
         patch("urllib.request.urlopen", side_effect=urllib.error.URLError("refused")), \
         patch("subprocess.run", return_value=proc):
        decision = engine.evaluate(_risk(RiskLevel.LOW))

    assert decision.decision == PolicyDecisionType.REQUIRE_APPROVAL
    assert decision.policy == "opa:jarvis/m1"


def test_local_eval_invalid_input_fails_closed():
    engine = _make_engine(fallback=True)
    with patch("shutil.which", return_value="/usr/local/bin/opa"):
        decision = engine._evaluate_embedded_policy("not-a-risk-object")  # type: ignore[arg-type]

    assert decision.decision == PolicyDecisionType.REQUIRE_APPROVAL
    assert "fail-closed" in decision.policy


def test_live_opa_cli_evaluation_if_installed():
    """If OPA CLI is installed on this host, execute live subprocess against EMBEDDED_REGO_POLICY across all risk levels."""
    if not shutil.which("opa"):
        pytest.skip("OPA CLI is not installed on this host")

    engine = _make_engine(fallback=True)
    with patch("urllib.request.urlopen", side_effect=urllib.error.URLError("refused")):
        dec_low = engine.evaluate(_risk(RiskLevel.LOW))
        dec_med = engine.evaluate(_risk(RiskLevel.MEDIUM))
        dec_high = engine.evaluate(_risk(RiskLevel.HIGH))
        dec_crit = engine.evaluate(_risk(RiskLevel.CRITICAL))

    # LOW and MEDIUM: permitted by Rego allow rules
    assert dec_low.decision == PolicyDecisionType.ALLOW
    assert dec_low.policy == "opa:jarvis/m1"
    assert "operation permitted by policy" in dec_low.reasons[0]

    assert dec_med.decision == PolicyDecisionType.ALLOW
    assert dec_med.policy == "opa:jarvis/m1"
    assert "operation permitted by policy" in dec_med.reasons[0]

    # HIGH: requires approval by Rego require_approval rule
    assert dec_high.decision == PolicyDecisionType.REQUIRE_APPROVAL
    assert dec_high.policy == "opa:jarvis/m1"
    assert "high-risk operation requires human approval" in dec_high.reasons[0]

    # CRITICAL: blocked by Rego block rule (translated to REQUIRE_APPROVAL)
    assert dec_crit.decision == PolicyDecisionType.REQUIRE_APPROVAL
    assert dec_crit.policy == "opa:jarvis/m1"
    assert "critical-risk operations are blocked" in dec_crit.reasons[0]


def test_live_opa_cli_evaluation_fails_closed_on_error():
    """With real OPA CLI, confirm evaluation failure fails closed."""
    if not shutil.which("opa"):
        pytest.skip("OPA CLI is not installed on this host")

    engine = _make_engine(fallback=True)
    # Temporarily point to a non-existent policy query or invalid timeout to trigger real CLI failure
    engine._cli_timeout = 0  # Force timeout on real subprocess invocation
    with patch("urllib.request.urlopen", side_effect=urllib.error.URLError("refused")):
        decision = engine.evaluate(_risk(RiskLevel.LOW))

    assert decision.decision == PolicyDecisionType.REQUIRE_APPROVAL
    assert decision.policy == "fallback:fail-closed"
    assert "timed out" in decision.reasons[0].lower()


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
