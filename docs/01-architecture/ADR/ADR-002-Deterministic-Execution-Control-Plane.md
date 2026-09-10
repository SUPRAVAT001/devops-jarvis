# ADR-002 — Deterministic Execution Control Plane

**Status:** Accepted  
**Date:** 2026-09-10  
**Decision:** All infrastructure actions must pass through a deterministic Execution Controller before reaching infrastructure.

## Context

AI agents can generate plans and proposed actions, but AI-generated actions must not directly control customer infrastructure.

A dedicated deterministic component is required to validate and authorize actions independently of the LLM.

## Decision

DevOps Jarvis will implement an **Execution Controller** as the security and execution boundary between AI-generated plans and infrastructure tools.

The controller validates actions in a deterministic sequence.

At minimum:

1. Authentication context
2. Tenant and environment scope
3. Action type allowlist
4. Parameter validation
5. Authorization
6. Risk / policy requirements
7. Approval requirements
8. Execution timeout / safety constraints
9. Audit requirements

The controller accepts typed `ActionSchema` objects only.

It does not accept arbitrary shell commands.

## M1 Rule

For Milestone 1, the allowed infrastructure action is the deployment action defined by `DeploymentAction`.

The Kubernetes tool receives the validated typed action and uses the Kubernetes Python client.

## Consequences

### Positive

- Clear security boundary
- Deterministic enforcement
- Typed execution
- Better auditability
- Easier testing
- Easier future multi-agent expansion

### Negative

- Additional implementation layer
- Every new capability requires an explicit action schema and tool
- Some seemingly simple operations require additional validation code

## Alternatives Considered

### Direct Agent → Kubernetes

Rejected.

### Agent → Shell → kubectl

Rejected.

### Agent → Generic Tool Executor

Rejected unless the tool executor itself implements the same deterministic control boundary.

## Related

- `LLD-v1.1.md`
- `ADR-001-Bounded-Autonomy.md`
- `ADR-003-Kubernetes-Execution-Strategy.md`