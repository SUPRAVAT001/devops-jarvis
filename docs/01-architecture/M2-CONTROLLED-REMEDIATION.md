# DevOps Jarvis — Milestone 2 (M2) Phase 4
# Controlled Remediation Proposals Architecture

**Status:** Approved & Implemented  
**Date:** 2026-10-01  
**Foundation:** M1 Control Plane, M2 Phase 1 Observability Ingress, M2 Phase 2 Event Correlation, M2 Phase 3 AI RCA Engine  
**Author:** DevOps Jarvis Core Engineering  

---

## 1. Executive Summary

DevOps Jarvis Milestone 2 Phase 4 establishes the formal, governed bridge between **probabilistic diagnostic reasoning** (M2 Phase 3 RCA) and **deterministic execution authority** (M1 Control Plane). 

Prior to Phase 4, the platform could ingest operational events, correlate them into structured incidents, and diagnose root causes with calibrated confidence and evidence grounding. However, diagnostic recommendations remained advisory text. 

Phase 4 enables validated `RemediationProposal` entities synthesized during RCA to cross into the existing M1 control plane via a strictly bounded `RemediationBridge` that translates diagnostic proposals into typed `IntentSchema`. The intent is then submitted directly to the existing `M1OrchestrationService`, where it is subjected to the full suite of M1 safety controls: deterministic planning, two-stage risk assessment, OPA/rego policy evaluation, human approval gating (when required), pre-execution simulation, atomic Kubernetes execution, post-execution verification, and automatic rollback on failure.

---

## 2. Core Architectural Invariant

```
Diagnostic Reasoner (UNTRUSTED) ──▶ RemediationProposal ──▶ RemediationBridge
                                                                    │
                                                                    ▼
                                                            IntentSchema (WHAT)
                                                                    │
                                                                    ▼
                                                        M1 Deterministic Planner
                                                                    │
                                                                    ▼
                                                            ActionSchema (HOW)
                                                                    │
                                                                    ▼
                                                        Two-Stage Risk Engine
                                                                    │
                                                                    ▼
                                                        Policy Engine (OPA)
                                                                    │
                                                    ┌───────────────┴───────────────┐
                                                    ▼                               ▼
                                            [Requires Approval]               [Pre-Approved]
                                                    │                               │
                                            Human Approval Gate                     │
                                                    │                               │
                                                    └───────────────┬───────────────┘
                                                                    ▼
                                                            Simulation Service
                                                                    │
                                                                    ▼
                                                        Execution Controller
                                                                    │
                                                                    ▼
                                                        Kubernetes Executor
                                                                    │
                                                                    ▼
                                                        Post-Execution Verification
                                                                    │
                                                    ┌───────────────┴───────────────┐
                                                    ▼                               ▼
                                                [Verified]                      [Failed]
                                                    │                               │
                                                Succeeded                    Automatic Rollback
```

### The Iron Rule:
1. **RCA IS UNTRUSTED DIAGNOSTIC REASONING:** RCA evaluates telemetry and proposes *WHAT* should be changed. It possesses zero execution authority and can never decide *WHETHER* a change is authorized.
2. **NO DIRECT EXECUTION:** RCA cannot create `ActionSchema`, invoke `ExecutionController`, call `KubernetesExecutor`, run shell commands, or invoke kubectl.
3. **NO GOVERNANCE BYPASS:** Every remediation proposal MUST pass through the exact same M1 deterministic gates as manual operator deployments. High risk and production changes ALWAYS require human approval.
4. **TELEMETRY IS UNTRUSTED:** Proposals derived from operational telemetry are scrubbed, validated against strict regex allowlists, and sanitized against prompt injection and shell injection.

---

## 3. Domain Models

### 3.1 `RemediationStatus`
The proposal lifecycle is tracked through an immutable state machine:
- `PROPOSED`: Generated during RCA, awaiting evaluation.
- `ELIGIBLE`: Validated by bridge, awaiting M1 execution or approval.
- `UNSUPPORTED`: Action verb, scope, or parameters cannot be safely automated.
- `REJECTED`: Blocked by policy engine denial or critical risk gate.
- `AWAITING_APPROVAL`: Held at human approval gate due to risk level or policy rules.
- `APPROVED`: Human operator approved the remediation task.
- `SIMULATING`: Pre-flight simulation running against target environment.
- `SIMULATION_FAILED`: Pre-flight simulation failed; execution halted.
- `EXECUTING`: Live Kubernetes mutation underway via ExecutionController.
- `VERIFYING`: Post-execution health checks running (ready replicas, endpoints).
- `SUCCEEDED`: Verified healthy on cluster.
- `FAILED`: Execution or verification failed.
- `ROLLED_BACK`: State restored to pre-remediation revision.
- `EXPIRED`: Human approval window elapsed without decision.

### 3.2 `RemediationProposal`
Defined in [`src/jarvis/domain/rca.py`](file:///home/sdash/devops-jarvis/src/jarvis/domain/rca.py):
- `remediation_id`: Globally unique UUID.
- `incident_id`: Foreign key to parent `Incident`.
- `tenant_id`: Mandatory tenant isolation boundary.
- `status`: Current `RemediationStatus`.
- `action_type`: High-level operational verb (`restart`, `rollback`, `scale`, `deploy`).
- `target_service`: Workload/service name.
- `target_environment`: Target environment (`development`, `staging`, `production`).
- `target_workload`: Specific Kubernetes workload identifier.
- `target_namespace`: Kubernetes namespace.
- `task_id`: Linked M1 Task UUID once evaluated.
- `reversibility`: `"reversible"` or `"irreversible"`.
- `requires_human_review`: Boolean flag.
- `proposed_intent`: Optional pre-synthesized `IntentSchema`.

### 3.3 `ExecutionContext` Enrichment
Defined in [`src/jarvis/domain/task.py`](file:///home/sdash/devops-jarvis/src/jarvis/domain/task.py):
Enriched with durable linkage:
- `incident_id`: Linked parent incident.
- `rca_analysis_id`: Source RCA diagnostic report.
- `proposal_id`: Originating remediation proposal.
- `intent`: Serialized `IntentSchema`.
- `risk_assessment`: Serialized two-stage risk assessment.

---

## 4. Remediation Bridge Architecture

The `RemediationBridge` ([`src/jarvis/remediation/bridge.py`](file:///home/sdash/devops-jarvis/src/jarvis/remediation/bridge.py)) is the strict boundary enforcer between untrusted RCA reasoning and M1 control plane ingestion.

### Validation Gates:
1. **Tenant Isolation:** Enforces `caller_tenant == proposal.tenant_id == incident.tenant_id`. Rejects cross-tenant evaluations immediately.
2. **Action Allowlist:** Only permitted operational verbs are accepted:
   - `restart`
   - `rollback`
   - `scale`
   - `deploy`
   Any unrecognized actions (e.g. `reboot_host`, `flush_iptables`, `wipe_disk`) raise `UnsupportedRemediationError`.
3. **Command & Script Injection Protection:** Rejects any proposal whose service, workload, namespace, version, or description contains shell metacharacters:
   - Semicolons (`;`), pipes (`|`), ampersands (`&`), backticks (`` ` ``), dollar signs (`$`), redirection (`>`, `<`).
   - Injection patterns: `rm `, `kubectl`, `bash`, `sh `, `sudo`, `curl`, `eval`.
4. **Scope Integrity:** Target service and environment must be non-empty and well-formed.
5. **No Direct Execution Privilege:** RCA confidence scores never grant bypass authority. A proposal with 1.0 confidence is subject to the exact same policy and risk gates as one with 0.5 confidence.

---

## 5. M1 Integration Boundary

Once validated by the bridge, the proposal is converted to an `IntentSchema` and submitted directly to `M1OrchestrationService.process()`:

```python
plan = self._planner.plan(intent)
risk = self._risk_engine.assess_plan(plan)
policy = self._policy_engine.evaluate(plan, risk)

if risk.level == RiskLevel.CRITICAL or policy.decision == PolicyDecision.DENY:
    # Execution blocked by governance gate
    status = RemediationStatus.REJECTED

elif risk.level in (RiskLevel.HIGH, RiskLevel.MEDIUM) or policy.decision == PolicyDecision.REQUIRE_APPROVAL:
    # Held at Approval Gate
    status = RemediationStatus.AWAITING_APPROVAL

else:
    # Pre-approved path: Simulate -> Execute -> Verify
    sim_result = self._simulation.simulate(plan)
    if not sim_result.success:
        status = RemediationStatus.SIMULATION_FAILED
    else:
        exec_result = self._controller.execute(plan)
        status = RemediationStatus.SUCCEEDED if exec_result.success else RemediationStatus.FAILED
```

---

## 6. Two-Stage Risk Assessment

Remediation proposals are evaluated by the deterministic M1 `RiskEngine`:
- **Stage 1 (Intent-Level Pre-Assessment):** Evaluates environment blast radius, action sensitivity, and target critical path.
- **Stage 2 (Plan-Level Deep Assessment):** Analyzes the concrete `ActionSchema` generated by the deterministic planner:
  - Workload criticality (production services assessed at higher base risk).
  - Production deployments and restarts in `namespace == "production"` default to `CRITICAL` risk or `HIGH` risk requiring mandatory sign-off.
  - Development and staging namespaces with reversible verbs (restart, rollback) qualify as `LOW` risk.

---

## 7. Policy Engine Enforcement

DevOps Jarvis integrates Open Policy Agent (OPA) / Rego policies:
- Strict Change Management rules enforce approval requirements regardless of intent origin.
- Maintenance windows and freeze periods are verified.
- Unsafe combinations (e.g. scaling replicas to 0 during business hours) produce explicit policy denials.

---

## 8. Human Approval Workflow

When a remediation proposal requires approval:
1. `ApprovalRequest` is generated and assigned a unique approval ID.
2. The reason field explicitly links the parent incident: `[Incident {incident_id}] {description}`.
3. Proposal transitions to `RemediationStatus.AWAITING_APPROVAL`.
4. The execution state is frozen and durably persisted in PostgreSQL.
5. An operator inspects the proposal via the Approvals workflow or Incident detail view:
   - On `approve`: Execution resumes deterministically from simulation $\rightarrow$ execution $\rightarrow$ verification.
   - On `reject`: Execution terminates, status updates to `REJECTED`, and audit log records operator decision.

---

## 9. Simulation & Verification

No remediation executes blindly against infrastructure:
1. **Simulation:** `SimulationService` validates cluster reachability, target namespace existence, resource quota availability, and deployment state on Minikube before executing changes.
2. **Execution:** `KubernetesExecutor` applies changes atomically using Kubernetes API client patch operations.
3. **Verification:** `KubernetesExecutor.verify()` polls deployment rollout status, pod readiness probes, and container exit codes to confirm healthy state before marking the remediation `SUCCEEDED`.

---

## 10. Rollback Mechanics

If post-execution verification fails or pods crash:
1. `ExecutionController` captures pre-execution deployment snapshot revisions.
2. Failure triggers automatic rollback: Kubernetes deployment is reverted to the prior revision.
3. Proposal transitions to `RemediationStatus.ROLLED_BACK`.
4. Parent incident metadata records rollback details and timestamps.

---

## 11. Incident Lifecycle & Metadata Integration

In accordance with Phase 25 invariants:
- Successful remediation updates proposal status to `succeeded` and records task details.
- Parent incident status is **NOT** marked `RESOLVED` prematurely. The incident remains `OPEN` or `INVESTIGATING` until observed telemetry proves sustained resolution.
- Remediation metadata recorded on the incident:
  ```json
  {
    "remediation": {
      "remediation_status": "succeeded",
      "proposal_id": "8c01d4a7-b12e-4869-bc91-37d40cb92e10",
      "task_id": "c1f7a08b-6f81-42cb-b108-72c09191d84f",
      "action_type": "restart",
      "evaluated_at": "2026-10-01T15:30:00Z"
    }
  }
  ```

---

## 12. Bounded REST API Surface

| Endpoint | Method | Role | Description |
|---|---|---|---|
| `/api/v1/incidents/{incident_id}/remediations` | `GET` | Operator | List all synthesized remediation proposals for an incident |
| `/api/v1/incidents/{incident_id}/remediations/{proposal_id}/evaluate` | `POST` | Operator / System | Bridge proposal through M1 deterministic control plane |

Both endpoints enforce:
- JWT Bearer authentication.
- Tenant isolation (`404 Not Found` across tenant boundaries).
- Bounded payload responses (`RemediationEvaluationResponse`).

---

## 13. Security Architecture & Threat Model

| Threat | Mitigation |
|---|---|
| Prompt Injection via Logs/Telemetry | RCA outputs structured Pydantic models; Bridge validates verbs against strict enum allowlist; shell characters rejected. |
| Arbitrary Shell / Kubectl Invocations | RCA produces typed `IntentSchema`, never commands; Bridge regex rejects shell syntax; Planner only outputs typed `ActionSchema`. |
| Cross-Tenant Privilege Escalation | Tenant boundary verified at Repository, Bridge, Service, and API layers; all queries filtered by `tenant_id`. |
| Governance Bypass via High Confidence | Confidence scores are informational; Risk and Policy engines evaluate independently of confidence. |
| Double Execution / Race Conditions | Proposal state machine enforces idempotency; second evaluation returns existing active/completed task ID. |
| Backdoor Bypass Routes | Comprehensive security test suite (`test_remediation_security.py`) asserts no unauthenticated or bypass routes exist. |

---

## 14. Frontend Operator Experience (WHY / WHAT / GOVERNANCE / ACTION)

Implemented in [`devops-ai-agent-m1.html`](file:///home/sdash/devops-jarvis/devops-ai-agent-m1.html) and served via [`web/index.html`](file:///home/sdash/devops-jarvis/web/index.html):

```
┌──────────────────────────────────────────────────────────────────────────────┐
│ INCIDENT DETAIL · High Error Rate on nginx Workload                          │
│ [CRITICAL] [OPEN]  Workload: nginx · Namespace: development                  │
├──────────────────────────────────────────────────────────────────────────────┤
│ ✦ WHY — Root-Cause Analysis (AI Diagnostic Reasoning)      [Confidence: 92%] │
│ Category: OOM — Workload nginx suffered OOMKilled crash                      │
│ Explanation: Container exceeded its cgroup memory limit under peak load.     │
│ Supporting Evidence: #e-9821a (k8s: BackOff), #e-9821b (log: exit code 137)  │
│ Affected Resources: deployment/nginx, pod/nginx-7c8584857b-k92               │
├──────────────────────────────────────────────────────────────────────────────┤
│ ✦ WHAT — Remediation Proposal (Untrusted Diagnostic Bridge)      [PROPOSED]  │
│ Action Type: RESTART · Target: nginx (development) · Reversible: Yes         │
│ Scope: deployment/nginx                                                      │
│ Rationale: Clears memory leak pressure and restores healthy replica state.   │
├──────────────────────────────────────────────────────────────────────────────┤
│ ✦ GOVERNANCE — M1 Deterministic Safety Evaluation                            │
│ Risk: ● LOW RISK (Development namespace)                                     │
│ Policy: ALLOW (Bounded remediation action)                                   │
│ Approval: AUTOMATED (Pre-approved for low-risk non-prod)                      │
│ Simulation & Rollback: VERIFIED READY (Snapshot captured)                    │
├──────────────────────────────────────────────────────────────────────────────┤
│ ✦ ACTION — Governed Execution                                                │
│ [ Evaluate & Execute Remediation ]                                           │
│                                                                              │
│ Outcome: SUCCEEDED · Task ID: c1f7a08b                                       │
│ ✓ Simulation Passed · ✓ Patch Applied to Minikube · ✓ Pods Ready (1/1)       │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## 15. Verification & Test Metrics

The implementation is verified across 5 specialized test suites:
1. **`tests/test_remediation_bridge.py`** (9 tests): Validates translation, rejection of arbitrary shell/kubectl commands, cross-tenant isolation, command injection protection, and invariant that confidence never grants authorization.
2. **`tests/test_remediation_service.py`** (10 tests): Validates all 7 core operational scenarios:
   - Scenario A: Low risk remediation succeeds autonomously.
   - Scenario B: High risk remediation halts at approval gate.
   - Scenario C: Critical risk remediation blocked by governance gate.
   - Scenario D: Unsupported action rejected at bridge.
   - Scenario E: Cross-tenant proposal evaluation rejected.
   - Scenario F: Simulation failure halts execution before cluster mutation.
   - Scenario G: Duplicate evaluation submission is strictly idempotent.
   - Approval resumption and rejection lifecycle hooks.
3. **`tests/test_remediation_api.py`** (6 tests): Validates authentication, 404 handling, cross-tenant isolation, proposal listing, and live evaluation endpoint against real Minikube.
4. **`tests/test_remediation_security.py`** (6 tests): Validates zero ActionSchema creation from RCA, shell/kubectl blocking, cross-tenant blocking, policy bypass immunity, absence of backdoor endpoints, and query parameter bypass immunity.
5. **`tests/test_remediation_e2e.py`** (1 test): Full operational loop from event ingestion $\rightarrow$ correlation $\rightarrow$ incident $\rightarrow$ RCA $\rightarrow$ proposal $\rightarrow$ intent $\rightarrow$ M1 evaluation $\rightarrow$ Minikube execution $\rightarrow$ pod verification $\rightarrow$ incident metadata update $\rightarrow$ idempotent second call.
6. **`test_m1_remediation_browser.py`**: Full browser E2E test in Chromium validating interactive UI execution and outcome rendering.

### Comprehensive Test Suite Status:
```
396 passed, 1 warning in 11.54s
0 failures, 0 regressions
```

---

## 16. Invariant Verification Checklist

- [x] RCA output strictly bounded to `IntentSchema` (never `ActionSchema`).
- [x] No direct execution from RCA engine.
- [x] M1 control plane remains sole execution authority.
- [x] Two-stage risk engine enforced for all remediations.
- [x] Policy engine (OPA) enforced for all remediations.
- [x] Human approval mandatory for high/critical risk.
- [x] Simulation required prior to live cluster mutation.
- [x] ExecutionController executes via existing KubernetesExecutor.
- [x] Post-execution verification required before success status.
- [x] Automatic rollback on execution/verification failure.
- [x] Durable PostgreSQL persistence across approval boundaries.
- [x] Strict tenant isolation at all layers.
- [x] Audit trail records incident, proposal, and task linkage.
- [x] Parent incident metadata updated post-remediation.
- [x] Incident resolution decoupled from remediation success (requires telemetry proof).
- [x] Duplicate evaluation submissions are idempotent.
- [x] Reference baseline `devops-ai-agent-v2.1.html` unmodified.
- [x] Live UI exposes WHY, WHAT, GOVERNANCE, and ACTION.
- [x] Zero regressions across M1 and M2 test baseline.

---

## 17. Path to M2 Phase 5: Closed-Loop Autonomous Self-Healing

With Phase 4 complete, DevOps Jarvis has established the controlled proposal and execution bridge. The final phase of Milestone 2 is **M2 Phase 5: Closed-Loop Autonomous Self-Healing**:
1. **Automated Telemetry Verification:** Continuous observability monitoring of post-remediation metrics (error rates, crash counts, latency).
2. **Automated Incident Closure:** Transitioning incident status from `OPEN` to `RESOLVED` only when telemetry proves recovery for a sustained observation window.
3. **Flapping & Recurrence Detection:** Suppressing repeated automated remediations if root cause recurs within a cooldown window.
4. **Autonomous Policy Thresholds:** Allowing pre-authorized low-risk remediations to execute autonomously during on-call off-hours under strict budget constraints.
