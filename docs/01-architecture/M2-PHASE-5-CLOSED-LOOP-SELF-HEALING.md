# M2 Phase 5 — Closed-Loop Autonomous Self-Healing

**Status:** Complete & Green  
**Author:** DevOps Jarvis Core Team  
**Date:** October 2026  
**Checkpoint:** M2 Phase 5 Implementation  

---

## 1. Executive Objective

The objective of M2 Phase 5 is to establish a deterministic, governed **Closed-Loop Self-Healing System** for Kubernetes infrastructure. Prior to Phase 5, the remediation proposal execution verified only that Kubernetes accepted a patch and that immediate pod readiness checks succeeded. 

Phase 5 enforces the fundamental architectural invariant:

$$\text{Remediation SUCCESS} \neq \text{Incident RESOLVED}$$

Remediation execution success indicates only that the requested infrastructure action was applied. The parent operational incident remains in state `OBSERVING_RECOVERY` until independent, post-remediation operational telemetry demonstrates sustained recovery across a configured observation window without recurring fault signatures.

If the workload fails to recover or if a recurrence is detected repeatedly, the system enforces strict remediation loop protection (flapping prevention), halts autonomous attempts, and deterministically transitions the incident to `ESCALATED`.

---

## 2. High-Level Architecture

The end-to-end operational loop spans the M2 observability and diagnostic plane and the deterministic M1 control plane:

```
                  ┌────────────────────────────────────────┐
                  │          OBSERVABILITY INGRESS         │
                  │ (OperationalEvent Ingress & Normalizer)│
                  └───────────────────┬────────────────────┘
                                      │
                                      ▼
                  ┌────────────────────────────────────────┐
                  │           CORRELATION ENGINE           │
                  │   (Temporal & Topological Synthesis)   │
                  └───────────────────┬────────────────────┘
                                      │
                                      ▼
                  ┌────────────────────────────────────────┐
                  │            INCIDENT CREATION           │
                  │    (Evidence Graph & Deduplication)    │
                  └───────────────────┬────────────────────┘
                                      │
                                      ▼
                  ┌────────────────────────────────────────┐
                  │               AI RCA ENGINE            │
                  │(Diagnostic Hypotheses & Remediation)   │
                  └───────────────────┬────────────────────┘
                                      │
                                      ▼
                  ┌────────────────────────────────────────┐
                  │          REMEDIATION PROPOSAL          │
                  │    (Untrusted Structured Proposal)     │
                  └───────────────────┬────────────────────┘
                                      │
                                      ▼
                  ┌────────────────────────────────────────┐
                  │           REMEDIATION BRIDGE           │
                  │ (Translates Proposal to IntentSchema)  │
                  └───────────────────┬────────────────────┘
                                      │
                                      ▼
                  ┌────────────────────────────────────────┐
                  │           M1 CONTROL PLANE             │
                  │   Deterministic Planner                │
                  │   Two-Stage Risk Engine                │
                  │   Policy Engine (OPA)                  │
                  │   Approval Gate / Autonomous Policy    │
                  │   Simulation & Pre-staged Rollback     │
                  │   ExecutionController (Kubernetes)     │
                  │   Action Verification (Ready Pods)     │
                  └───────────────────┬────────────────────┘
                                      │
                                      ▼
┌────────────────────────────────────────────────────────────────────────┐
│                        PHASE 5 CLOSED LOOP                             │
│                                                                        │
│   1. Remediation SUCCEEDED -> Incident transitions to                  │
│      `OBSERVING_RECOVERY` (NOT `RESOLVED`).                            │
│   2. Durable `RecoveryObservation` state initialized in PostgreSQL.    │
│   3. Sustained Observation Window countdown initiated.                 │
│   4. Deterministic `RecoveryEvaluator` queries real telemetry:        │
│      - Kubernetes Workload Readiness (Replicas & Pods)                 │
│      - No recurring restart increments                                 │
│      - No active warning/error events                                  │
│      - No recurrence fingerprint match                                 │
│   5. Loop Protection & Anti-Flapping Policy:                           │
│      - Max 3 remediation attempts per incident cycle                   │
│      - Cooldown deadline between executions                            │
│   6. Terminal Outcome:                                                 │
│      - Recovery Sustained -> Incident `RESOLVED`                       │
│      - Recurrence / Flapping Limit Exceeded -> Incident `ESCALATED`   │
└────────────────────────────────────────────────────────────────────────┘
```

---

## 3. Incident & Recovery State Machine

### 3.1 State Diagram

```
       [OPEN]
         │
         ▼
   [INVESTIGATING] ◄─────────────────────────────────────────────┐
         │                                                       │
         ▼                                                       │
[REMEDIATION_PROPOSED]                                           │
         │                                                       │
         ▼                                                       │
[REMEDIATION_EXECUTING]                                          │
         │                                                       │
         ▼ (Action Verified on K8s)                              │
[OBSERVING_RECOVERY] ──────────────────────────────────┐         │
         │                                             │         │
         ├─── Telemetry Healthy & Window Elapsed       │         │
         │         │                                   │         │
         │         ▼                                   │         │
         │    [RESOLVED]                               │         │
         │                                             │         │
         └─── Recurrence Detected / Workload Unhealthy │         │
                   │                                   │         │
                   ▼                                   ▼         │
         [Check Attempt Limit]                    [Cooldown]     │
                   │                                             │
                   ├── Attempt < 3 ──────────────────────────────┘
                   │   (Eligible for Next Governed Remediation)
                   │
                   └── Attempt >= 3
                       (Loop Protection Exhausted)
                             │
                             ▼
                        [ESCALATED]
```

### 3.2 State Definitions

| State | Scope | Description |
|---|---|---|
| `OPEN` | Incident | Incident synthesized by correlation engine; awaiting diagnostic analysis. |
| `INVESTIGATING` | Incident | RCA engine currently performing deterministic pattern matching and hypothesis formulation. |
| `OBSERVING_RECOVERY` | Incident | Remediation action succeeded on infrastructure; waiting for sustained telemetry observation. |
| `RESOLVED` | Incident | Sustained recovery verified: observation window elapsed, workload healthy, no recurring faults. |
| `ESCALATED` | Incident | Remediation attempts exhausted or unrecoverable recurrence detected; operator review required. |
| `OBSERVING` | RecoveryObservation | Active observation period in progress. |
| `RECOVERING` | RecoveryObservation | Telemetry healthy so far, but observation window has not yet elapsed. |
| `RECOVERED` | RecoveryObservation | Workload healthy across complete observation window. |
| `STILL_FAILING` | RecoveryObservation | Workload remains degraded or error events continue post-remediation. |
| `RECURRENCE_DETECTED` | RecoveryObservation | Material recurrence of triggering fault fingerprint observed. |
| `ESCALATED` | RecoveryObservation | Maximum remediation attempts reached; self-healing halted. |

---

## 4. Deterministic Recovery Evaluation Algorithm

Evaluation is performed entirely deterministically by `RecoveryEvaluator` without LLM intervention:

1. **Window Assessment:**
   $$\text{elapsed} = \max(0, \text{now} - \text{started\_at})$$
   $$\text{remaining} = \max(0, \text{deadline} - \text{now})$$
   $$\text{is\_window\_elapsed} = (\text{now} \ge \text{deadline})$$

2. **Kubernetes Workload State Evaluation:**
   - Queries Kubernetes Deployment via `read_namespaced_deployment_status`.
   - Inspects `spec.replicas`, `status.ready_replicas`, and `status.available_replicas`.
   - Inspects pod container statuses for crash conditions (`CrashLoopBackOff`, `OOMKilled`, `Error`).
   - If `ready_replicas >= spec_replicas` and no crashes, `workload_healthy = True`.

3. **Telemetry & Recurrence Inspection:**
   - Queries `OperationalEventRepository` for tenant events occurring after `started_at` targeting the workload/namespace.
   - Compares event messages against baseline fault indicators (`oom`, `crash`, `backoff`, `connection refused`, `panic`).
   - Checks composite recurrence fingerprint.
   - If a matching fault signature is observed post-remediation: $\text{recurrence\_detected} = \text{True}$.

4. **Deterministic Outcome Classification:**
   - If $\text{recurrence\_detected}$: return `RECURRENCE_DETECTED`.
   - If not $\text{workload\_healthy}$ or new error events present: return `STILL_FAILING`.
   - If $\text{workload\_healthy}$ and $\text{is\_window\_elapsed}$: return `RECOVERED`.
   - If $\text{workload\_healthy}$ and not $\text{is\_window\_elapsed}$: return `RECOVERING`.

---

## 5. Recurrence Fingerprinting & Flapping Protection

### 5.1 Recurrence Fingerprint Formula

The recurrence fingerprint uniquely identifies the fault pattern across infrastructure boundaries:

$$\text{Seed} = \text{tenant\_id} : \text{environment} : \text{namespace} : \text{workload} : \text{service} : \text{category} : \text{signature}$$
$$\text{Recurrence Fingerprint} = \text{SHA256}(\text{Seed})[0..24]$$

### 5.2 Remediation Loop Protection

To prevent infinite failure-remediation-failure cycles:
- **Maximum Attempts:** Default $3$ remediation attempts per incident cycle (configurable via `RecoveryConfig`).
- **Remediation Cooldown:** Default $60$ seconds minimum delay between consecutive remediation actions.
- **Backoff:** Optional exponential multiplier for repeated remediation actions.
- **Escalation Trigger:** When $\text{attempt\_number} \ge \text{max\_attempts}$ and recurrence is detected, the incident transitions to `ESCALATED`. No further remediation proposals can be executed autonomously.

---

## 6. Bounded Autonomous Execution Policy

Autonomous execution is gated strictly through deterministic policy rules. Diagnostic AI confidence **never** authorizes execution:

An automated remediation proposal is eligible for autonomous execution **only if ALL 11 conditions are satisfied**:

1. `enabled`: Global autonomous self-healing is active.
2. `environment`: Target environment is in `allowed_environments` (e.g. `development`, `staging`).
3. `namespace`: Target namespace is not prohibited (`kube-system`, `production-critical`).
4. `action`: Action verb is in `allowed_actions` (`{"restart", "rollback", "scale", "deploy"}`).
5. `reversibility`: Remediation proposal declares `reversibility == "reversible"`.
6. `risk`: Risk level assessed by M1 RiskEngine is `LOW` (never `HIGH` or `CRITICAL`).
7. `policy`: OPA PolicyEngine evaluation returns `ALLOW`.
8. `fault_category`: Fault category matches known deterministic templates (`OOM`, `APPLICATION_CRASH`).
9. `cooldown`: Observation cooldown deadline has expired.
10. `attempt_limit`: Current attempt count does not exceed `max_remediation_attempts`.
11. `simulation`: Deterministic simulation passes with pre-staged rollback snapshot.

---

## 7. Concurrency & Persistence Model

### 7.1 Database Table Schema (`recovery_observations`)

```sql
CREATE TABLE recovery_observations (
    observation_id VARCHAR(64) PRIMARY KEY,
    incident_id VARCHAR(64) NOT NULL REFERENCES incidents(incident_id) ON DELETE CASCADE,
    tenant_id VARCHAR(36) NOT NULL,
    proposal_id VARCHAR(64) NOT NULL,
    task_id VARCHAR(64) NOT NULL,
    status VARCHAR(32) NOT NULL,
    attempt_number INT NOT NULL DEFAULT 1,
    max_attempts INT NOT NULL DEFAULT 3,
    observation_window_seconds INT NOT NULL DEFAULT 300,
    cooldown_seconds INT NOT NULL DEFAULT 60,
    started_at TIMESTAMPTZ NOT NULL,
    deadline TIMESTAMPTZ NOT NULL,
    cooldown_deadline TIMESTAMPTZ,
    recurrence_fingerprint VARCHAR(64) NOT NULL,
    expected_recovery_signals JSON NOT NULL DEFAULT '[]',
    baseline_evidence JSON NOT NULL DEFAULT '[]',
    post_remediation_evidence JSON NOT NULL DEFAULT '[]',
    last_evaluated_at TIMESTAMPTZ,
    evaluation_summary TEXT,
    recovered_at TIMESTAMPTZ,
    escalated_at TIMESTAMPTZ,
    escalation_reason TEXT,
    metadata JSON NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX ix_recovery_observations_tenant ON recovery_observations(tenant_id);
CREATE INDEX ix_recovery_observations_incident ON recovery_observations(incident_id);
CREATE INDEX ix_recovery_observations_status ON recovery_observations(status);
```

### 7.2 Row-Level Concurrency Protection

All evaluation and transition operations acquire row-level locks in PostgreSQL:

```python
stmt = select(RecoveryObservationModel).where(
    RecoveryObservationModel.incident_id == incident_id,
    RecoveryObservationModel.tenant_id == tenant_id,
).with_for_update()
```

If concurrent evaluation requests arrive, only one transaction wins the lock. Subsequent evaluations observe terminal state (`RECOVERED` or `ESCALATED`) and return idempotent cached results.

---

## 8. REST APIs

| Method | Endpoint | Description | Governance |
|---|---|---|---|
| `GET` | `/api/v1/incidents/{incident_id}/recovery` | Fetches active observation state, window status, expected signals, and attempts. | Tenant isolated, Operator role required. |
| `POST` | `/api/v1/incidents/{incident_id}/recovery/evaluate` | Deterministically evaluates workload and telemetry; transitions to `RESOLVED` or `ESCALATED`. | Tenant isolated, Operator role required. |
| `GET` | `/api/v1/incidents/{incident_id}/escalation` | Fetches escalation status, attempts exhausted count, and audit reason. | Tenant isolated, Operator role required. |

### 8.1 Anti-Bypass Invariants

There are **NO** bypass endpoints:
- No `/api/v1/incidents/{id}/force-resolve`
- No `/api/v1/incidents/{id}/force-remediate`
- No `/api/v1/incidents/{id}/skip-recovery`
- No `/api/v1/incidents/{id}/disable-loop-protection`

Any resolution requires sustained telemetry verification; any escalation requires manual review.

---

## 9. Verification & Test Evidence

### 9.1 Test Suite Breakdown

- **Total Tests:** 426 passed, 0 failed, 1 warning (deprecation).
- **Unit Tests (`tests/unit/recovery/`):**
  - `test_evaluator.py`: 5 passed (Kubernetes healthy/unhealthy, recurrence detection, window expiration, telemetry signals).
  - `test_loop_protection.py`: 5 passed (attempt bounding, cooldown enforcement, fingerprint stability).
  - `test_autonomous_policy.py`: 5 passed (11 safety gates, production approval requirement, high risk blocks).
  - `test_recovery_repository.py`: 3 passed (CRUD, tenant isolation, row-locking).
- **Integration Tests:**
  - `test_recovery_api.py`: 7 passed (API validation, anti-bypass 404s, evaluate endpoints).
  - `test_closed_loop_self_healing.py`: 3 passed (sustained recovery, flapping escalation, idempotency).
  - `test_closed_loop_live_e2e.py`: 2 passed (live Minikube execution, PostgreSQL observation, live sustained recovery, live flapping escalation).
- **Browser Playwright QA (`test_m2_phase5_browser.py`):**
  - Live Chromium execution against real API server.
  - Verified UI rendering of Invariant Banner, Stage Bar, RECOVERY panel, OUTCOME banner.
  - Zero console errors, zero uncaught exceptions.
  - Screenshot captured: `artifacts/m2_phase5_closed_loop_recovery.png`.

---

## 10. Known Limitations & Next Milestone

1. **Observation Window Automation:** Current local testing triggers evaluations deterministically via cron/worker/API. In production, a distributed background scheduler (e.g. Celery / Temporal / Kubernetes CronJob) will continuously evaluate expiring observation windows.
2. **Next Milestone:** Milestone 3 (Multi-Cluster & Production Hardening): Multi-cluster orchestration, Prometheus/Datadog metric ingress adapters, and operator feedback loop.
