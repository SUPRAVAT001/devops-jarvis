# DevOps Jarvis — M1 Policy Bundle
# ============================================================
# Zone 3 (POLICY ENGINE): Trust HIGH.
# Evaluated deterministically via OPA server.
# Every decision is logged.  This file is the authoritative source.
# Keep in sync with OpaEngine._build_decision() fallback logic.
#
# Input document structure (sent by OpaEngine._build_opa_input):
#   input.risk_level                  : "low"|"medium"|"high"|"critical"
#   input.requires_approval           : bool
#   input.block                       : bool
#   input.autonomous_execution_allowed: bool
#   input.reasons                     : list[string]
# ============================================================

package jarvis.m1

import future.keywords.if

# ── Defaults ───────────────────────────────────────────────────────────────
default allow = false
default require_approval = false
default block = false

# ── LOW risk: autonomous execution allowed ─────────────────────────────────
allow if {
    input.risk_level == "low"
    not input.block
}

# ── MEDIUM risk: autonomous execution allowed ──────────────────────────────
allow if {
    input.risk_level == "medium"
    not input.block
}

# ── HIGH risk: human approval required ────────────────────────────────────
require_approval if {
    input.risk_level == "high"
}

# ── If the risk assessment already requires approval (e.g. production env) ─
require_approval if {
    input.requires_approval == true
}

# ── CRITICAL risk: block execution entirely ────────────────────────────────
block if {
    input.risk_level == "critical"
}

block if {
    input.block == true
}
