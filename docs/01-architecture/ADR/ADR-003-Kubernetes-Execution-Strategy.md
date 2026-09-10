# ADR-003 — Kubernetes Execution Strategy

**Status:** Accepted  
**Date:** 2026-09-10  
**Decision:** Milestone 1 uses the Kubernetes Python client through a typed execution tool instead of shelling out to kubectl.

## Context

Milestone 1 requires Jarvis to perform a controlled Kubernetes deployment.

There are several possible approaches:

- Execute kubectl commands through a shell
- Generate Kubernetes YAML and apply it through a shell
- Use the Kubernetes API directly
- Use a higher-level deployment framework

Because Jarvis requires deterministic validation and bounded execution, the execution mechanism must be directly controllable by the Execution Controller.

## Decision

M1 uses:

```text
DeploymentAction
      ↓
Execution Controller
      ↓
Kubernetes Deployment Tool
      ↓
Kubernetes Python Client
      ↓
Kubernetes API