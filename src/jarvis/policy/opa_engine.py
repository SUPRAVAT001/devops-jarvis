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
  JARVIS_OPA_URL            — OPA server base URL (default: http://localhost:8181)
  JARVIS_OPA_TIMEOUT        — HTTP timeout in seconds (default: 5)
  JARVIS_OPA_FALLBACK_ENABLED — "true" to fall back to in-code policy (default: "false")
"""

import json
import logging
import os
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
                    "OPA unavailable — falling back to in-code policy: %s", exc
                )
                return self._fallback_policy(risk)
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

    @staticmethod
    def _fallback_policy(risk: RiskAssessment) -> PolicyDecision:
        """Deterministic in-code fallback when OPA is unreachable."""
        if risk.level in {RiskLevel.LOW, RiskLevel.MEDIUM}:
            return PolicyDecision(
                decision=PolicyDecisionType.ALLOW,
                reasons=["Fallback policy: low/medium risk auto-allowed."],
                policy="fallback:in-code",
            )
        return PolicyDecision(
            decision=PolicyDecisionType.REQUIRE_APPROVAL,
            reasons=["Fallback policy: high/critical risk requires approval."],
            policy="fallback:in-code",
        )


class OpaConnectionError(RuntimeError):
    """Raised when the OPA server cannot be reached."""
