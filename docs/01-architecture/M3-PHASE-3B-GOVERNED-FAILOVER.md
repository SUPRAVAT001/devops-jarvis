# DevOps Jarvis — M3 Phase 3B: Governed Workload Failover & Cross-Cluster Remediation
## Deterministic, Zero-LLM Autonomous Failover Through the M1 Control Plane

**Document Version:** 1.0.0
**Phase Status:** Complete & Verified
**Milestone:** M3 Phase 3B
**Architecture Classification:** Deterministic Governed Execution — Cross-Cluster Failover

---

## 1. Executive Summary & Core Architectural Invariants

DevOps Jarvis Milestone 3 Phase 3B introduces **governed cross-cluster workload failover** — the ability to autonomously relocate a stateless Kubernetes workload from a failing cluster to a healthy target cluster, subject to full M1 governance: intent parsing, risk assessment, policy evaluation, optional human approval, deterministic simulation, and verified execution.

### Core Architectural Invariants

> **Routing is NOT authorization.**
> **Routing is NOT risk.**
> **Routing is NOT execution.**
>
> A `RoutingDecision` says *where traffic could go*. It does NOT authorize, deploy, or modify anything.
> All infrastructure mutation flows exclusively through the M1 Orchestration → Execution Controller → K8sExecutor pipeline.

> **Zero LLM involvement in failover action construction.**
> The entire `PROPOSED → EXECUTED` lifecycle uses deterministic algorithms only. No model generates or selects actions.

> **Stateless workloads only.**
> `StatefulSet`, `DaemonSet`, `Job`, `CronJob`, `PersistentVolume`, and `PersistentVolumeClaim` workloads are rejected at proposal creation. Stateful failover introduces data-consistency risks that require separate human-designed migration procedures.

> **No automatic source deletion.**
> Phase 3B exclusively deploys the workload to the target cluster. Draining or deleting the source workload is never performed autonomously — this is a deliberate safety invariant preventing dual-write data corruption and runaway cascades.

> **Audit trail for every transition.**
> Every state change — from `PROPOSED` through `SUCCEEDED` or terminal rejection — is recorded in the structured audit log with tenant_id, proposal_id, cluster IDs, and a diff-free message summary. No credentials, secrets, or kubeconfig material appear in audit records.

---

## 2. Architecture Diagram

```
                    +-------------------------------+
                    |  M3 Phase 3A Routing Engine   |
                    |  RoutingDecision (read-only)   |
                    +---------------+---------------+
                                    | routing_decision_id
                                    v
+---------------------------------------------------------------------+
|                     RemediationService                              |
|                                                                     |
|   create_failover_proposal()                                        |
|   +------------------------------------------------------------+   |
|   |  validate tenant isolation              (FailoverError)    |   |
|   |  validate source cluster authorized     (FailoverError)    |   |
|   |  validate target cluster authorized     (FailoverError)    |   |
|   |  validate workload kind is stateless    (FailoverError)    |   |
|   |  validate no persistent storage         (FailoverError)    |   |
|   |  validate target cluster is HEALTHY     (FailoverError)    |   |
|   |  validate target has no critical incident (FailoverError)  |   |
|   |  validate loop protection (cooldown / max attempts)        |   |
|   |  validate policy (cross-region, cross-cloud)               |   |
|   |  -> persist WorkloadFailoverProposal(status=PROPOSED)      |   |
|   +------------------------------------------------------------+   |
|                                                                     |
|   evaluate_failover()                                               |
|   +------------------------------------------------------------+   |
|   |  idempotency guard (return existing if non-PROPOSED)       |   |
|   |  RemediationBridge.validate_failover()                     |   |
|   |  RemediationBridge.translate_failover() -> IntentSchema    |   |
|   |  M1OrchestrationService.process(intent) ----------------> |   |
|   |    +- DeterministicPlanner       -> DeploymentAction       |   |
|   |    +- RiskEngine                 -> RiskAssessment         |   |
|   |    +- PolicyEngine               -> PolicyDecision         |   |
|   |    +- [ApprovalService]          -> ApprovalRequest?       |   |
|   |    +- SimulationService          -> SimulationResult       |   |
|   |    +- ExecutionController -> K8sExecutor -> ExecutionResult|   |
|   |  Map OrchestrationResult -> FailoverProposalStatus         |   |
|   |  -> FailoverLoopProtection.record_failover()               |   |
|   |  -> persist updated proposal                               |   |
|   |  -> return FailoverEvaluationResult                        |   |
|   +------------------------------------------------------------+   |
+---------------------------------------------------------------------+
```

---

## 3. Domain Model

### 3.1 WorkloadIdentity

```python
class WorkloadIdentity(BaseModel):
    name: str        # DNS-label validated, max 63 chars
    namespace: str   # DNS-label validated
    kind: str        # Must be in STATELESS_WORKLOAD_KINDS
    labels: dict[str, str] = {}
    has_persistent_storage: bool = False   # Rejected if True
    replicas: int | None = None
    image_tag: str | None = None
    image_repository: str | None = None
```

**Validation invariants:**
- `name` and `namespace` must match `^[a-z0-9]([-a-z0-9]*[a-z0-9])?$` (DNS-label safe)
- `kind` must be in `STATELESS_WORKLOAD_KINDS` (`Deployment`, `ReplicaSet`)
- `has_persistent_storage=True` is a hard rejection

### 3.2 WorkloadKind — Supported vs Prohibited

| Kind | Status | Reason |
|---|---|---|
| `Deployment` | Supported | Stateless, declarative replica management |
| `ReplicaSet` | Supported | Stateless, self-healing pod set |
| `StatefulSet` | Rejected | Requires ordered, durable storage coordination |
| `DaemonSet` | Rejected | Node-specific daemon; cross-cluster semantics undefined |
| `Job` / `CronJob` | Rejected | Stateful execution semantics |
| `PersistentVolume` / `PVC` | Rejected | Storage backend failover is out of scope |
| `Database` | Rejected | Stateful with durability requirements |

### 3.3 FailoverProposalStatus — State Machine

```
PROPOSED
  +-> VALIDATED         (bridge validation passed)
        +-> RISK_ASSESSED
              +-> POLICY_CHECKED
                    +-> AWAITING_APPROVAL -> APPROVED -> SIMULATING
                    +-> SIMULATING
                          +-> SIMULATION_PASSED
                                +-> EXECUTING
                                      +-> VERIFYING
                                            +-> SUCCEEDED

Terminal Failure States:
  PROPOSED       -> REJECTED            (validation failed)
  RISK_ASSESSED  -> REJECTED            (risk blocked)
  POLICY_CHECKED -> POLICY_REJECTED     (policy blocked)
  SIMULATING     -> SIMULATION_FAILED
  EXECUTING      -> EXECUTION_FAILED
  VERIFYING      -> VERIFICATION_FAILED
  EXECUTING      -> ROLLBACK_IN_PROGRESS -> ROLLED_BACK | ROLLBACK_FAILED
```

---

## 4. Validation Pipeline — `create_failover_proposal()`

Proposal creation is a **pure validation step**. No infrastructure is modified. Validation runs in this strict order:

| # | Check | Error Type | Detail |
|---|---|---|---|
| 1 | Tenant isolation | `TenantIsolationError` | source_cluster, target_cluster, and routing_decision must all share the same tenant_id |
| 2 | Source cluster authorized | `UnauthorizedSourceError` | Source cluster must belong to the calling tenant |
| 3 | Target cluster authorized | `UnauthorizedTargetError` | Target cluster must belong to the calling tenant |
| 4 | Workload kind is stateless | `StatefulWorkloadRejectedError` | Only `Deployment` and `ReplicaSet` are permitted |
| 5 | No persistent storage | `PersistentStorageRejectedError` | `has_persistent_storage=True` is permanently rejected |
| 6 | Target cluster health | `UnhealthyTargetError` | Target must be `HEALTHY` (not DEGRADED, UNHEALTHY, or UNAVAILABLE) |
| 7 | Target has no critical incident | `CriticalIncidentTargetError` | Active critical incidents on target block failover |
| 8 | Loop protection | `FailoverLoopError` | Cooldown period or max-attempts window enforced |
| 9 | Cross-region policy | `PolicyViolationError` | Configurable; cross-region failover may require explicit override |
| 10 | Cross-cloud policy | `PolicyViolationError` | Configurable; cross-cloud failover may require human approval |

All errors are typed subclasses of `FailoverError` for explicit, pattern-matchable handling.

---

## 5. Execution Pipeline — `evaluate_failover()`

After proposal creation, `evaluate_failover()` drives the workload through the complete M1 governed pipeline.

### 5.1 Idempotency Guard

If the proposal is not in `PROPOSED` status when `evaluate_failover()` is called, the existing result is returned immediately. This ensures duplicate API calls, retries after crashes, and concurrent callers receive a deterministic, non-duplicated response.

### 5.2 Bridge Translation — `RemediationBridge.translate_failover()`

```python
# Bridge maps WorkloadFailoverProposal -> IntentSchema (translation only, no model)
intent = IntentSchema(
    request_id=task_id,
    tenant_id=tenant_id,
    user_id="system",
    action="deploy",
    service=workload.name,
    version=image_tag or "latest",
    environment=target_cluster.environment,
    cluster_id=target_cluster.cluster_id,
    cluster_name=target_cluster.name,
    replicas=workload.replicas or 1,
)
```

The bridge is **translation-only** — no action selection, no risk evaluation, no model inference.

### 5.3 M1 Orchestration Pipeline

```
IntentSchema
  ->  DeterministicPlanner   -> DeploymentAction, ExecutionPlan (with rollback)
  ->  RiskEngine             -> RiskAssessment (level, requires_approval, block)
  ->  PolicyEngine           -> PolicyDecision (ALLOW / REQUIRE_APPROVAL / BLOCK)
  ->  [ApprovalService]      -> ApprovalRequest (if HIGH risk / production env)
  ->  SimulationService      -> SimulationResult (dry-run validation)
  ->  ExecutionController    -> validates image allowlist, namespace policy
  ->  KubernetesExecutor     -> ExecutionResult (SUCCEEDED / FAILED)
```

### 5.4 Result Mapping

| OrchestrationResult Condition | FailoverProposalStatus |
|---|---|
| Execution `SUCCEEDED` | `SUCCEEDED` |
| Approval required | `AWAITING_APPROVAL` |
| Risk `block=True` | `REJECTED` |
| Policy `BLOCK` | `POLICY_REJECTED` |
| Simulation failed | `SIMULATION_FAILED` |
| Execution `FAILED` | `EXECUTION_FAILED` |

### 5.5 Post-Success Feedback Loop

On `SUCCEEDED`:
1. **Loop protection registration** — records the failover in `FailoverLoopProtection` to enforce cooldown and max-attempt windows.
2. **Audit record** — structured `failover_succeeded` entry with tenant, proposal, source/target cluster IDs, task ID. No credentials.
3. **Feedback signal** — records the completed failover in routing history for future candidate scoring adjustments.

---

## 6. FailoverLoopProtection

Prevents runaway failover cascades where a flapping cluster repeatedly triggers failover attempts in a short window.

```python
class FailoverLoopProtection:
    cooldown_seconds: int         # Default: 300 (5 minutes)
    max_attempts_in_window: int   # Default: 3 per (tenant, namespace, workload, source)
```

Tracks attempts per `(tenant_id, namespace, workload_name, source_cluster_id)` tuple. Rejects proposal creation if a cooldown is active or the attempt window is exhausted.

---

## 7. Security Architecture

### 7.1 Tenant Isolation

Every object is scoped to `tenant_id`. The service validates that `source_cluster.tenant_id`, `target_cluster.tenant_id`, and `routing_decision.tenant_id` all match before any pipeline step. Cross-tenant access raises `TenantIsolationError` immediately.

### 7.2 No Credential Exposure in Audit

`WorkloadFailoverProposal.metadata` runs through `scrub_credentials()` which strips any keys matching `token`, `password`, `kubeconfig`, `secret`, `key`, or `credential` before persistence.

### 7.3 Target Lock After Approval

The `ExecutionContext` locks `cluster_id` and `cluster_name` at plan construction time. An adversarial mutation of the target between approval and execution is structurally impossible — the executor uses the locked context, not a re-resolved lookup.

### 7.4 No Shell / kubectl Execution

The pipeline uses the Kubernetes Python client exclusively. There is no `subprocess`, no `os.system`, no shell injection surface.

### 7.5 No LLM in the Execution Decision Path

`DeterministicPlanner` uses `if/elif` decision trees over typed domain objects — no API calls, no model inference, no dynamic code execution. LLM involvement is strictly limited to the M2 RCA layer, absent entirely from M3 failover.

### 7.6 Idempotency via Keyed Locking

The idempotency key is derived from `(tenant_id, task_id, action_id)`. A duplicate `evaluate_failover()` call on a non-PROPOSED proposal is short-circuited before the M1 pipeline is entered.

---

## 8. API Surface

| Method | Path | Description |
|---|---|---|
| `POST` | `/api/v1/failover/propose` | Create a governed failover proposal |
| `POST` | `/api/v1/failover/{proposal_id}/evaluate` | Evaluate proposal through M1 pipeline |
| `GET` | `/api/v1/failover/{proposal_id}` | Get a failover proposal by ID |
| `GET` | `/api/v1/failover` | List failover proposals for the authenticated tenant |

### Request — `POST /api/v1/failover/propose`

```json
{
  "source_cluster_id": "cluster-abc",
  "routing_decision_id": "decision-xyz",
  "workload": {
    "name": "nginx",
    "namespace": "apps",
    "kind": "Deployment",
    "replicas": 3,
    "image_repository": "nginx",
    "image_tag": "1.27"
  },
  "triggering_incident_id": null,
  "reason_codes": ["CLUSTER_UNREACHABLE"]
}
```

`tenant_id` and `user_id` are extracted from the Bearer JWT — never from the request body.

### Response — `POST /api/v1/failover/{proposal_id}/evaluate`

```json
{
  "proposal_id": "779391a6-...",
  "tenant_id": "tenant-live",
  "status": "SUCCEEDED",
  "source_cluster_id": "cluster-src",
  "target_cluster_id": "cluster-tgt",
  "eligible": true,
  "task_id": "failover-779391a6-46767b",
  "risk_level": "LOW",
  "requires_approval": false,
  "approval_id": null,
  "rejection_reason": null,
  "actions": [],
  "message": "Failover reached state: SUCCEEDED."
}
```

---

## 9. Test Coverage

### Unit Test Suite

| Suite | Count | Status |
|---|---|---|
| `test_failover_security.py` (24 security invariants) | 24 | All passing |
| Existing M1/M2/M3 regression tests | 708 | All passing |
| **Total** | **732** | **732 passed, 3 skipped, 0 failed** |

### Security Invariants Covered

| Test | Security Property |
|---|---|
| test_security_1 | Tenant isolation — cross-tenant proposals rejected |
| test_security_2 | Unauthorized target cluster rejected |
| test_security_3 | Unauthorized source cluster rejected |
| test_security_4 | Unsupported workload kind rejected |
| test_security_5 | StatefulSet rejected |
| test_security_6 | PersistentVolume workload rejected |
| test_security_7 | Unhealthy target cluster rejected |
| test_security_8 | Critical incident on target rejected |
| test_security_9 | Cross-region policy enforced |
| test_security_10 | Cross-cloud policy enforced |
| test_security_11 | Production environment requires human approval |
| test_security_12 | CRITICAL risk level blocks execution |
| test_security_13 | Plan/intent mismatch causes rejection |
| test_security_14 | Target cluster locked at approval time |
| test_security_15 | Simulation receives same target as execution |
| test_security_16 | Target-aware idempotency |
| test_security_17 | Failover loop protection (cooldown enforced) |
| test_security_18 | No direct K8s mutation from routing layer |
| test_security_19 | No shell/kubectl execution path |
| test_security_20 | No LLM in execution decision path |
| test_security_21 | No credentials exposed in audit |
| test_security_22 | Audit contains only safe metadata |
| test_security_23 | Crash recovery preserves target lock |
| test_security_24 | Duplicate evaluation is idempotent |

### Live Integration Test Result

```
+------------------------------------------------------------+
|  M3 Phase 3B: Governed Workload Failover — Live Test       |
+------------------------------------------------------------+
  Registered: source-cluster-live (dev) and target-cluster-live (staging)
  Routing decision: decision-live-1 -> cluster-tgt-live

  [STEP 1] Proposal: 779391a6-ec4d-4184-84a6-795d48253981
           Status: PROPOSED  [PASSED]

  [STEP 2] Evaluating through M1 control plane...
           Final Status: SUCCEEDED
           Task ID: failover-779391a6-46767b  [PASSED]

  [STEP 3] Duplicate evaluation...
           Same proposal_id and task_id returned  [PASSED]

  All assertions passed — M3 Phase 3B pipeline verified.
+------------------------------------------------------------+
```

---

## 10. Implementation Files

| File | Role |
|---|---|
| `src/jarvis/domain/failover.py` | Domain models: `WorkloadIdentity`, `WorkloadFailoverProposal`, `FailoverProposalStatus`, `WorkloadKind` |
| `src/jarvis/remediation/service.py` | `RemediationService.create_failover_proposal()` and `evaluate_failover()` |
| `src/jarvis/remediation/bridge.py` | `RemediationBridge.validate_failover()` and `translate_failover()` |
| `src/jarvis/remediation/failover_repository.py` | `InMemoryFailoverProposalRepository` |
| `src/jarvis/remediation/loop_protection.py` | `FailoverLoopProtection` — cooldown and cascade guard |
| `src/jarvis/api/app.py` | REST API: propose, evaluate, list endpoints |
| `tests/unit/remediation/test_failover_security.py` | 24 mandatory security invariant tests |

---

## 11. What is Explicitly Out of Scope (Phase 3B)

| Capability | Status | Rationale |
|---|---|---|
| Source workload deletion / drain | Not implemented | Human decision; dual-write risk |
| Stateful workload failover | Not implemented | Requires storage migration plan |
| DNS / load balancer cutover | Not implemented | Phase 3C routing plane |
| Multi-step sequential failover | Not implemented | Phase 3D orchestration |
| Automatic rollback on metric regression | Not implemented | Phase 4 feedback loop |
| Persistent storage for proposal history | In-memory only | Phase 3D storage hardening |

---

## 12. Design Decisions

### Why `workload` not `workload_identity` in the API?

The API field is `workload` for ergonomic consistency. The domain model retains `WorkloadIdentity` to signal it is a read-only identity descriptor, not an action target.

### Why is the routing decision only a foreign key?

The `RoutingDecision` is a recommendation, not authorization. The proposal re-validates the selected cluster at creation time, ensuring stale or superseded routing decisions cannot authorize execution against a cluster that has since failed or been disabled.

### Why are loop protection limits in-memory?

Phase 3B is single-process. Production multi-replica deployments must replace `FailoverLoopProtection` with a Redis-backed implementation using atomic increment/TTL operations. The interface supports this substitution.

### Why not use the M2 `RemediationProposal` model?

The M2 model is tightly coupled to the incident-RCA-action-set pipeline. Workload failover has distinct pre-conditions (routing decision, workload identity, source/target clusters) and a different state machine. Reuse would have introduced complex conditional branching violating single responsibility.
