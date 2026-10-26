"""
OPA (Open Policy Agent) policy engine for DevOps Jarvis.

LLD v1.1 Trust Zones:
  ZONE 3 — POLICY ENGINE (OPA): HIGH trust.
  Versioned Rego policies in the repository.
  Decisions are deterministic and auditable.
  Every OPA decision is logged.

This engine queries a running OPA server over HTTP.
The engine falls back gracefully to the deterministic in-code policy
if OPA is unavailable (JARVIS_OPA_FALLBACK_ENABLED=true).

Configuration:
  JARVIS_OPA_URL              — OPA server base URL (default: http://localhost:8181)
  JARVIS_OPA_TIMEOUT          — HTTP timeout in seconds (default: 5)
  JARVIS_OPA_FALLBACK_ENABLED — "true" to fall back to policy evaluation (default: "false")
  JARVIS_OPA_CLI_PATH         — OPA CLI executable path (default: "opa")
  JARVIS_OPA_CLI_TIMEOUT     — OPA CLI timeout in seconds (default: 5)
"""

import json
import logging
import os
import shutil
import subprocess
import tempfile
import urllib.error
import urllib.request
from typing import Any

from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.risk import RiskAssessment, RiskLevel

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# OPA Rego policy (embedded — also shipped as a file for the OPA server)
# ---------------------------------------------------------------------------

EMBEDDED_REGO_POLICY = """\
# DevOps Jarvis — M1 Policy Bundle
# Zone 3 (POLICY ENGINE): evaluated deterministically; decisions are logged.
# This Rego file is the authoritative source; keep in sync with OpaEngine.

package jarvis.m1

import future.keywords.if

default allow = false
default require_approval = false

# LOW and MEDIUM risk: autonomous execution permitted
allow if {
    input.risk_level == "low"
}

allow if {
    input.risk_level == "medium"
}

# HIGH risk: human approval required
require_approval if {
    input.risk_level == "high"
}

# CRITICAL risk: block (never allow, never just require_approval)
block if {
    input.risk_level == "critical"
}
"""


class OpaEngine:
    """
    Policy engine backed by an OPA server.

    Sends a risk assessment to OPA and returns a typed PolicyDecision.
    Falls back to the deterministic in-code policy on connection failure
    (if JARVIS_OPA_FALLBACK_ENABLED=true).
    """

    DEFAULT_URL = "http://localhost:8181"
    POLICY_PATH = "/v1/data/jarvis/m1"
    DEFAULT_TIMEOUT = 5

    def __init__(self) -> None:
        self._base_url = os.environ.get("JARVIS_OPA_URL", self.DEFAULT_URL).rstrip("/")
        self._timeout = int(
            os.environ.get("JARVIS_OPA_TIMEOUT", self.DEFAULT_TIMEOUT)
        )
        self._fallback_enabled = (
            os.environ.get("JARVIS_OPA_FALLBACK_ENABLED", "false").lower() == "true"
        )
        self._opa_cli_path = os.environ.get("JARVIS_OPA_CLI_PATH", "opa")
        self._cli_timeout = int(
            os.environ.get("JARVIS_OPA_CLI_TIMEOUT", str(self._timeout))
        )

    def evaluate(self, risk: RiskAssessment) -> PolicyDecision:
        """
        Evaluate a risk assessment against OPA Rego policies.

        The OPA input document maps to the RiskAssessment.  OPA output is
        validated before being used to construct a PolicyDecision.
        """
        opa_input = self._build_opa_input(risk)

        try:
            result = self._query_opa(opa_input)
            return self._build_decision(result, risk)
        except OpaConnectionError as exc:
            if self._fallback_enabled:
                logger.warning(
                    "OPA unavailable — falling back to local policy evaluation: %s", exc
                )
                return self._evaluate_embedded_policy(risk)
            raise

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _build_opa_input(risk: RiskAssessment) -> dict[str, Any]:
        """Build the JSON input document sent to OPA."""
        return {
            "input": {
                "risk_level": risk.level.value,
                "requires_approval": risk.requires_approval,
                "block": risk.block,
                "reasons": risk.reasons,
                "autonomous_execution_allowed": risk.autonomous_execution_allowed,
            }
        }

    def _query_opa(self, opa_input: dict) -> dict:
        """Send a POST request to OPA and return the parsed result."""
        url = f"{self._base_url}{self.POLICY_PATH}"
        payload = json.dumps(opa_input).encode()

        request = urllib.request.Request(
            url,
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )

        try:
            with urllib.request.urlopen(request, timeout=self._timeout) as resp:
                body = resp.read()
                return json.loads(body).get("result", {})
        except (urllib.error.URLError, OSError) as exc:
            raise OpaConnectionError(
                f"Cannot reach OPA at {url}: {exc}"
            ) from exc

    def _build_decision(
        self,
        opa_result: dict,
        risk: RiskAssessment,
    ) -> PolicyDecision:
        """Convert an OPA result document into a typed PolicyDecision."""
        block = opa_result.get("block", False)
        require_approval = opa_result.get("require_approval", False)
        allow = opa_result.get("allow", False)

        if block:
            # CRITICAL — never executes
            return PolicyDecision(
                decision=PolicyDecisionType.REQUIRE_APPROVAL,
                reasons=["OPA: critical-risk operations are blocked."],
                policy="opa:jarvis/m1",
            )

        if require_approval:
            return PolicyDecision(
                decision=PolicyDecisionType.REQUIRE_APPROVAL,
                reasons=["OPA: high-risk operation requires human approval."],
                policy="opa:jarvis/m1",
            )

        if allow:
            return PolicyDecision(
                decision=PolicyDecisionType.ALLOW,
                reasons=["OPA: operation permitted by policy."],
                policy="opa:jarvis/m1",
            )

        # OPA returned neither allow nor require_approval — deny by default
        logger.warning(
            "OPA returned no allow/require_approval decision for risk=%s. "
            "Defaulting to REQUIRE_APPROVAL.",
            risk.level.value,
        )
        return PolicyDecision(
            decision=PolicyDecisionType.REQUIRE_APPROVAL,
            reasons=["OPA: no matching policy rule — defaulting to require approval."],
            policy="opa:jarvis/m1",
        )

    def _evaluate_embedded_policy(self, risk: RiskAssessment) -> PolicyDecision:
        """
        Evaluate EMBEDDED_REGO_POLICY locally using the OPA CLI.

        Requirements:
        - Safe subprocess argument handling (no shell=True).
        - Bounded execution timeout.
        - Capture and validate exit status.
        - Parse and validate output schema.
        - Clean up temporary files reliably.
        - Fail closed (REQUIRE_APPROVAL, never ALLOW) if CLI is missing, times out,
          or evaluation fails.
        """
        if not shutil.which(self._opa_cli_path):
            logger.warning(
                "OPA CLI executable not found at '%s' — failing closed to require approval.",
                self._opa_cli_path,
            )
            return self._fail_closed(risk, reason="OPA CLI executable not found")

        try:
            eval_input = self._build_eval_input(risk)
        except Exception as exc:
            logger.warning("Failed to serialize input for OPA evaluation: %s", exc)
            return self._fail_closed(risk, reason=f"Invalid policy input: {exc}")

        try:
            with tempfile.TemporaryDirectory() as tmpdir:
                policy_file = os.path.join(tmpdir, "policy.rego")
                input_file = os.path.join(tmpdir, "input.json")

                with open(policy_file, "w", encoding="utf-8") as f:
                    f.write(EMBEDDED_REGO_POLICY)

                with open(input_file, "w", encoding="utf-8") as f:
                    json.dump(eval_input, f)

                cmd = [
                    self._opa_cli_path,
                    "eval",
                    "--format",
                    "json",
                    "--data",
                    policy_file,
                    "--input",
                    input_file,
                    "data.jarvis.m1",
                ]

                proc = subprocess.run(
                    cmd,
                    capture_output=True,
                    text=True,
                    timeout=self._cli_timeout,
                    check=False,
                )

                if proc.returncode != 0:
                    logger.warning(
                        "OPA CLI evaluation failed (exit code %d): %s",
                        proc.returncode,
                        proc.stderr.strip() or proc.stdout.strip(),
                    )
                    return self._fail_closed(
                        risk,
                        reason=f"OPA CLI exit code {proc.returncode}",
                    )

                opa_result = self._parse_opa_eval_output(proc.stdout)
                return self._build_decision(opa_result, risk)

        except subprocess.TimeoutExpired:
            logger.warning("OPA CLI evaluation timed out after %ds", self._cli_timeout)
            return self._fail_closed(risk, reason="OPA CLI evaluation timed out")
        except (json.JSONDecodeError, ValueError) as exc:
            logger.warning("OPA CLI evaluation produced invalid/contradictory output: %s", exc)
            return self._fail_closed(risk, reason=f"Invalid OPA output: {exc}")
        except Exception as exc:
            logger.warning("Unexpected error during local OPA evaluation: %s", exc)
            return self._fail_closed(risk, reason=f"Local evaluation error: {exc}")

    def _fallback_policy(self, risk: RiskAssessment) -> PolicyDecision:
        """Backward-compatible fallback routing to local embedded policy evaluation."""
        return self._evaluate_embedded_policy(risk)

    @classmethod
    def _build_eval_input(cls, risk: RiskAssessment) -> dict[str, Any]:
        """Build the JSON input document for local OPA evaluation."""
        if not isinstance(risk, RiskAssessment):
            raise ValueError(f"Expected RiskAssessment instance, got {type(risk)}")
        return cls._build_opa_input(risk)["input"]

    @staticmethod
    def _parse_opa_eval_output(stdout: str) -> dict[str, Any]:
        """
        Parse and validate OPA eval JSON stdout.

        Expected OPA eval JSON structure:
          {"result": [{"expressions": [{"value": {"allow": bool, ...}}]}]}
        or direct result dict:
          {"result": {"allow": bool, ...}}
        """
        if not stdout or not stdout.strip():
            raise ValueError("OPA eval returned empty stdout")

        data = json.loads(stdout)
        if not isinstance(data, dict):
            raise ValueError(f"OPA eval output root is not a dict: {type(data)}")

        result = data.get("result")
        result_dict: dict[str, Any] = {}
        if isinstance(result, list):
            if not result:
                return {}
            first = result[0]
            if not isinstance(first, dict):
                raise ValueError("OPA eval result element is not a dict")
            exprs = first.get("expressions", [])
            if not exprs or not isinstance(exprs, list):
                return {}
            val = exprs[0].get("value")
            if val is None:
                return {}
            if not isinstance(val, dict):
                raise ValueError(f"OPA eval expression value is not a dict: {type(val)}")
            result_dict = val
        elif isinstance(result, dict):
            result_dict = result
        elif result is None:
            if any(k in data for k in ("allow", "require_approval", "block")):
                result_dict = data
            else:
                return {}
        else:
            raise ValueError(f"OPA eval unexpected result type: {type(result)}")

        for k in ("allow", "require_approval", "block"):
            if k in result_dict and not isinstance(result_dict[k], bool):
                raise ValueError(f"OPA eval key '{k}' must be bool, got {type(result_dict[k])}")

        if result_dict.get("allow") is True:
            if result_dict.get("block") is True or result_dict.get("require_approval") is True:
                raise ValueError("Contradictory policy result: allow cannot coexist with block or require_approval")

        return result_dict

    @staticmethod
    def _fail_closed(risk: RiskAssessment, reason: str = "") -> PolicyDecision:
        """Deterministic fail-closed decision when local evaluation cannot complete."""
        detail = f" ({reason})" if reason else ""
        return PolicyDecision(
            decision=PolicyDecisionType.REQUIRE_APPROVAL,
            reasons=[f"Fallback policy: local evaluation unavailable{detail} — failing closed."],
            policy="fallback:fail-closed",
        )


class OpaConnectionError(RuntimeError):
    """Raised when the OPA server cannot be reached."""
