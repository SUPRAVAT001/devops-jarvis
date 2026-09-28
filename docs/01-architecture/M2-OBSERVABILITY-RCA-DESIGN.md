# DevOps Jarvis — Milestone 2 (M2) Observability & RCA Architecture Design

**Status:** Approved Architecture Specification  
**Foundation:** Built upon hardened Milestone 1 (M1) deterministic control plane  
**Author:** DevOps Jarvis Core Engineering  

---

## 1. Vision & Core Invariant

The ultimate objective of M2 is bounded-autonomy incident observation, root-cause analysis (RCA), and controlled remediation.

### The Immutable Boundary Invariant:
> **RCA may be probabilistic and AI-driven.**  
> **Execution authorization must remain strictly deterministic.**

No agent, LLM, or diagnostic tool will ever have direct execution authority. Every remediation proposal must be synthesized into a typed `IntentSchema`, translated by the deterministic planner into typed `ActionSchema`, evaluated against `RiskEngine` and `PolicyEngine`, gated by human approval when required, verified through `SimulationService`, and passed through `ExecutionController`.

---

## 2. End-to-End M2 Autonomous SRE Loop

```
Live Production Infrastructure (Kubernetes / Cloud)
       │
       ▼
1. Continuous Observability & Telemetry (OpenTelemetry, Prometheus, Loki)
       │
       ▼
2. Anomaly Detection & Alert Ingress (Alertmanager / Webhook)
       │
       ▼
3. Structured Context Collection (Metrics, Pod Logs, Events, Recent Change Diffs)
       │
       ▼
4. RCA Engine (Dependency Graph + Probabilistic Incident Analysis)
       │
       ▼
5. Proposed Remediation (Synthesized as typed IntentSchema)
       │
       ▼
══════════════════════════════════════════════════════════════
 DETERMINISTIC CONTROL PLANE BOUNDARY (Hardened M1 Plane)
══════════════════════════════════════════════════════════════
       │
       ▼
6. Deterministic Planner (Produces typed ActionSchema + RollbackAction)
       │
       ▼
7. Two-Stage Risk Engine (Assesses blast radius and drift)
       │
       ▼
8. Policy Engine / OPA (Deterministic policy compliance)
       │
       ▼
9. Approval Gate (HITL required for high-impact/production remediations)
       │
       ▼
10. Simulation & Dry Run (Deterministic pre-execution verification)
       │
       ▼
11. Execution Controller (Idempotency, resource budgets, state validation)
       │
       ▼
12. Typed Tool Executor (Scoped Kubernetes / Cloud driver)
       │
       ▼
13. Health Verification & Automated Rollback (if verification fails)
       │
       ▼
14. Audit Record & Learning Feedback Loop
```

---

## 3. Specialized Multi-Agent Specialization Blueprint

Future evolution introduces specialized domain agents communicating strictly via typed interfaces:

| Agent | Responsibility | Authority Boundary |
|---|---|---|
| **Monitoring Agent** | Continuously samples health metrics and watches alert streams | Read-only inspection via `KubernetesInspector` |
| **RCA Agent** | Correlates logs, traces, and deployment history to diagnose failures | Analysis only. Emits diagnostic hypotheses and proposed `IntentSchema` |
| **Deployment Agent** | Manages forward deployments, canary progression, and blue/green | Emits deployment `IntentSchema` |
| **Security Agent** | Continuously audits cluster configurations, RBAC, and policy drift | Emits audit events and policy alerts |
| **Scaling Agent** | Evaluates workload utilization and proposes capacity adjustments | Emits scaling `IntentSchema` subject to resource budgets |
| **Incident Agent** | Coordinates communication, mitigation lifecycle, and timeline generation | Emits timeline updates and coordinates with human operators |

---

## 4. Key Metrics and SLOs for M2

- **Mean Time to Detection (MTTD)**: Time from metric anomaly to alert ingestion.
- **Mean Time to Diagnosis (MTTD_RCA)**: Duration of context gathering and diagnostic hypothesis generation.
- **Remediation Precision**: Percentage of proposed remediations that pass deterministic policy and risk gates.
- **Unsafe Proposal Rate**: Zero tolerance (100% caught and blocked by deterministic controller).
- **Rollback Feasibility Rate**: 100% of mutating remediation actions must have a pre-computed rollback plan.
