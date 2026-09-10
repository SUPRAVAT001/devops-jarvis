# ADR-001 — Bounded Autonomy

**Status:** Accepted  
**Date:** 2026-09-10  
**Decision:** LLM reasoning is permitted, but infrastructure execution is always bounded by deterministic controls.

## Context

DevOps Jarvis is designed to become an autonomous AI DevOps platform.

Autonomous infrastructure operations introduce significant risk because an AI-generated decision may be incorrect, ambiguous, or unsafe.

Allowing an LLM to directly execute shell commands, kubectl commands, cloud APIs, or other infrastructure operations would create an unacceptable execution boundary.

## Decision

Jarvis adopts **bounded autonomy**.

The LLM may:

- Understand natural-language requests
- Produce structured intent
- Reason about possible approaches
- Provide confidence metadata
- Assist with planning

The LLM may not directly:

- Execute shell commands
- Execute arbitrary kubectl commands
- Access infrastructure credentials
- Bypass authorization
- Bypass policy
- Bypass risk assessment
- Bypass approval requirements
- Directly invoke arbitrary infrastructure APIs

The execution path is:

```text
LLM
 ↓
IntentSchema
 ↓
Deterministic Planner
 ↓
ActionSchema
 ↓
Risk / Policy / Approval
 ↓
Execution Controller
 ↓
Typed Tool
 ↓
Infrastructure