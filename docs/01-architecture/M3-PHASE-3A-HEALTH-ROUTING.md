# DevOps Jarvis — M3 Phase 3A: Cluster Health & Routing Intelligence
## Autonomous Multi-Cluster Feedback Foundation

**Document Version:** 1.0.0  
**Phase Status:** Complete & Verified  
**Milestone:** M3 Phase 3A  
**Architecture Classification:** Deterministic Telemetry Evaluation & Candidate Routing  

---

## 1. Executive Summary & Core Architectural Invariants

DevOps Jarvis Milestone 3 Phase 3A establishes the **deterministic feedback and routing intelligence layer** across authorized Kubernetes clusters. It introduces continuous cluster health evaluation across four deterministic states (`HEALTHY`, `DEGRADED`, `UNHEALTHY`, `UNAVAILABLE`) and produces a transparent, explainable routing recommendation (`RoutingDecision`) without executing infrastructure changes.

### Core Architectural Invariant

> **Cluster routing is NOT authorization.**  
> **Cluster routing is NOT risk.**  
> **Cluster routing is NOT policy.**  
> **Cluster routing is NOT execution.**

The control plane pipeline preserves bounded autonomy:

```
Cluster Telemetry & Provider Probes
               ↓
    ClusterHealthSnapshot
               ↓
     RoutingCandidate Pool
               ↓
 Deterministic RoutingDecision
               ↓
       Existing RiskEngine
               ↓
      Existing PolicyEngine
               ↓
        Existing Approval
               ↓
       Existing Simulation
               ↓
   Existing ExecutionController
               ↓
   Existing KubernetesExecutor
```

### Prohibited Behaviors Enforced in M3 Phase 3A

1. **RoutingEngine MUST NOT execute Kubernetes operations:** Zero calls to Kubernetes mutation APIs, `DeploymentAction`, `ExecutionController.execute`, or `KubernetesExecutor` mutation methods.
2. **Zero Shell / Subprocess / Kubectl Invocations:** Enforced via comprehensive AST analysis in `tests/unit/cluster/test_routing_engine.py`.
3. **Zero LLM Routing:** Routing decisions are strictly deterministic, rule-based, explainable, and reproducible. LLM confidence is never used as authorization or routing logic.
4. **Zero Credential Exposure:** Credential material, raw kubeconfig paths, and tokens are never stored in snapshots, decisions, or returned in API responses.
5. **No Autonomous Workload Migration:** This phase produces a *recommendation* only; it does not perform automated failover, DNS switching, load balancer changes, or workload replication.

---

## 2. Cluster Health Snapshot Model

The domain model [`ClusterHealthSnapshot`](file:///home/sdash/devops-jarvis/src/jarvis/domain/cluster.py) captures a structured, append-only record of a cluster's operational state:

```python
class ClusterHealthSnapshot(BaseModel):
    snapshot_id: str
    cluster_id: str
    tenant_id: str
    provider: str
    environment: str
    region: str
    timestamp: datetime
    health_status: ClusterHealthStatus
    api_latency_ms: float
    availability: float
    capacity_summary: CapacitySummary
    active_incident_count: int
    active_critical_incident_count: int
    recent_failure_count: int
    recent_recovery_count: int
    error_rate: float | None = None
    workload_health_summary: dict[str, Any]
    reason_codes: list[str]
    message: str
    metadata: dict[str, Any]
```

### Deterministic Health States & Configured Thresholds

Health state evaluation uses configurable thresholds ([`ClusterHealthThresholds`](file:///home/sdash/devops-jarvis/src/jarvis/domain/cluster.py)) to prevent magic numbers:

| State | Evaluation Rule | Threshold |
| :--- | :--- | :--- |
| **`UNAVAILABLE`** | Kubernetes API unreachable or connection failure | Availability = 0.0 |
| **`UNHEALTHY`** | Active critical incident, severe latency, recurrence flapping, or high error rate | Latency > 2000ms, Critical Incidents ≥ 1, Error Rate ≥ 20%, Flapping = True |
| **`DEGRADED`** | Elevated latency, active warning incidents, or moderate error rate | Latency > 500ms, Active Incidents ≥ 2, Recent Failures ≥ 1, Error Rate ≥ 5% |
| **`HEALTHY`** | All operational telemetry within normal baselines | Latency ≤ 500ms, Critical Incidents = 0, Active Incidents < 2 |

---

## 3. Provider-Neutral Health Collector

[`ClusterHealthCollector`](file:///home/sdash/devops-jarvis/src/jarvis/cluster/health.py) provides a single evaluator for Minikube, AWS EKS, Google GKE, and Azure AKS. It contains **zero** cloud-provider conditional branches (`if provider == ...`).

Instead, provider health probes are executed through the established [`ClusterClientFactory.health_check()`](file:///home/sdash/devops-jarvis/src/jarvis/cluster/client_factory.py) protocol.

### Capacity Foundation & Truthful Unknown State

Current cloud providers report `supports_metrics=False`. The collector enforces truthful capacity reporting via [`CapacityStatus.CAPACITY_UNKNOWN`](file:///home/sdash/devops-jarvis/src/jarvis/domain/cluster.py):

- Capacity status is explicitly set to `capacity_unknown`.
- Allocatable CPU, memory, and pod units remain `None` rather than fabricating synthetic values.
- Normalized `capacity_score` defaults to a neutral 1.0 (or 0.8 baseline) without skewing routing decisions.

---

## 4. Persistent Health Snapshots & Routing History

PostgreSQL persistence is managed via Alembic migration `c3d4e5f6a7b8` and SQLAlchemy models in [`src/jarvis/db/models.py`](file:///home/sdash/devops-jarvis/src/jarvis/db/models.py):

### `cluster_health_snapshots` Table
- **Append-only history:** Historical snapshots are never mutated or deleted on new collections.
- **Indexes:**
  - `ix_cluster_health_snapshots_tenant_cluster_ts` on `(tenant_id, cluster_id, timestamp DESC)`
  - `ix_cluster_health_snapshots_tenant_ts` on `(tenant_id, timestamp DESC)`

### `cluster_routing_decisions` Table
- **Auditable routing ledger:** Records every routing recommendation, candidate evaluations, scores, and reason codes.
- **Indexes:**
  - `ix_cluster_routing_decisions_tenant_ts` on `(tenant_id, decision_timestamp DESC)`
  - `ix_cluster_routing_decisions_tenant_env_ts` on `(tenant_id, requested_environment, decision_timestamp DESC)`

Both [`PostgresClusterHealthRepository`](file:///home/sdash/devops-jarvis/src/jarvis/cluster/health.py) and [`PostgresRoutingHistoryRepository`](file:///home/sdash/devops-jarvis/src/jarvis/cluster/routing.py) enforce strict tenant scoping on all reads and writes.

---

## 5. Deterministic Routing Pipeline

The [`RoutingEngine`](file:///home/sdash/devops-jarvis/src/jarvis/cluster/routing.py) evaluates authorized clusters through a multi-stage filtering and scoring pipeline:

```
1. Fetch tenant-scoped clusters (strict tenant isolation)
               ↓
2. Exclusion Filters:
   - Administrative enabled check (excludes disabled)
   - Environment match check (development vs staging vs production)
   - Geographic region filter (if requested)
   - Required provider capabilities check (scale, rollback, etc.)
   - Health status filter (excludes UNAVAILABLE and UNHEALTHY)
               ↓
3. Deterministic Candidate Scoring:
   - Health Status Score (HEALTHY: 1.0, DEGRADED: 0.5)
   - Latency Score: 1.0 - min(latency_ms / 1000.0, 1.0)
   - Capacity Score: from CapacitySummary
   - Reliability Score: derived from failure and recovery ratios
   - Incident Penalty: active incident count * 0.15
   - Composite Score: weighted formula
               ↓
4. Deterministic Ranking & Tie Breaking:
   - Sort by composite_score DESC
   - Deterministic tie-breaker: cluster_id ASC
               ↓
5. Emit RoutingDecision with structured Reason Codes
```

### Outcome States
- **`SELECTED`**: Preferred cluster identified with highest composite score.
- **`NO_ELIGIBLE_CLUSTER`**: No cluster met all constraints or all were unhealthy/unavailable.
- **`AMBIGUOUS_ROUTING`**: Reserved when tie-breaking is administratively restricted.

---

## 6. Structured Reason Codes

Free-form text explanations are supplemented by structured, machine-parsable enum codes ([`RoutingReasonCode`](file:///home/sdash/devops-jarvis/src/jarvis/domain/cluster.py)):

| Code | Type | Meaning |
| :--- | :--- | :--- |
| `SELECTED` | Selection | Primary cluster recommended for deployment |
| `ELIGIBLE` | Invariant | Cluster passed all governance and environment filters |
| `HEALTHY` | Signal | API response and incident baselines within thresholds |
| `DEGRADED` | Signal | Cluster usable but experiencing elevated latency or warnings |
| `LOW_LATENCY` | Score | Fast round-trip API responsiveness |
| `HIGH_LATENCY` | Penalty | High round-trip latency penalized composite score |
| `AVAILABLE_CAPACITY` | Score | Node allocatable resources verified |
| `CAPACITY_UNKNOWN` | Foundation | Truthful reporting when cluster metrics server is absent |
| `REGION_MATCH` | Filter | Satisfied specific geographic placement constraint |
| `TIE_BREAKER_CLUSTER_ID` | Resolution | Equal scores resolved deterministically by cluster identifier |
| `TENANT_MISMATCH` | Exclusion | Cluster belongs to a different tenant |
| `CLUSTER_DISABLED` | Exclusion | Cluster administratively disabled |
| `ENVIRONMENT_MISMATCH` | Exclusion | Cluster environment does not match target request |
| `REGION_NOT_ALLOWED` | Exclusion | Cluster region does not match constraint |
| `UNAVAILABLE` | Exclusion | Cluster API unreachable |
| `UNHEALTHY` | Exclusion | Cluster in severe incident or flapping state |
| `ACTIVE_CRITICAL_INCIDENT` | Exclusion | Cluster experiencing active Sev-Critical incident |
| `RECURRENCE_FLAPPING` | Exclusion | Cluster oscillating between recovery and recurrence |
| `NO_ELIGIBLE_CLUSTER` | Outcome | Zero candidates qualified for routing |

---

## 7. Telemetry Feedback Integration (M2 to M3)

M3 Phase 3A integrates existing Milestone 2 models without creating shadow telemetry systems:

1. **M2 Incident Feedback (`jarvis.domain.incident.Incident`):**
   - Active critical incidents (`severity == EventSeverity.CRITICAL`) immediately transition cluster health to `UNHEALTHY` and exclude it from candidate selection.
   - Non-critical active incidents apply a deterministic penalty (`incident_penalty = count * 0.15`) reducing priority.
2. **M2 Closed-Loop Recovery Feedback (`jarvis.domain.recovery.RecoveryObservation`):**
   - Observations with `RecoveryStatus.RECURRENCE_DETECTED` flag recovery flapping and transition the cluster to `UNHEALTHY`.
   - Repeated failures (`STILL_FAILING`, `ESCALATED`) increment `recent_failure_count` and degrade cluster reliability scores.
   - Verified sustained recoveries (`RECOVERED`) increment `recent_recovery_count` and restore normal candidate scoring.

---

## 8. REST API Endpoints

The control plane exposes tenant-scoped, non-mutating evaluation endpoints in [`src/jarvis/api/app.py`](file:///home/sdash/devops-jarvis/src/jarvis/api/app.py):

| Method | Path | Summary | Scoping |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/v1/clusters/health` | List current health snapshots for tenant clusters | Scoped to authenticated tenant |
| `GET` | `/api/v1/clusters/{cluster_id}/health` | Latest health snapshot or historical timeline | Scoped to tenant + cluster |
| `POST` | `/api/v1/routing/evaluate` | Evaluate deterministic routing recommendation | Scoped to tenant + environment |

### Sample Evaluation Response (`POST /api/v1/routing/evaluate`)
```json
{
  "decision_id": "810b8195-95ae-4c05-934c-46997b8aeb1e",
  "tenant_id": "default-tenant",
  "requested_environment": "development",
  "status": "SELECTED",
  "selected_cluster_id": "3f6f1bed-7945-47e1-a061-a13d25f2a062",
  "candidate_cluster_ids": [
    "3f6f1bed-7945-47e1-a061-a13d25f2a062",
    "f33ed5a4-a900-4b8a-a792-f54c79b6f180"
  ],
  "decision_reasons": [
    "SELECTED",
    "ELIGIBLE",
    "HEALTHY",
    "LOW_LATENCY",
    "CAPACITY_UNKNOWN"
  ],
  "decision_timestamp": "2026-10-02T13:24:23.995123+00:00",
  "candidates": [
    {
      "cluster_id": "3f6f1bed-7945-47e1-a061-a13d25f2a062",
      "tenant_id": "default-tenant",
      "environment": "development",
      "region": "local",
      "provider": "minikube",
      "health_status": "HEALTHY",
      "composite_score": 0.9548,
      "reason_codes": ["ELIGIBLE", "HEALTHY", "LOW_LATENCY", "CAPACITY_UNKNOWN"],
      "eligible": true
    },
    {
      "cluster_id": "f33ed5a4-a900-4b8a-a792-f54c79b6f180",
      "tenant_id": "default-tenant",
      "environment": "staging",
      "region": "local",
      "provider": "minikube",
      "health_status": "HEALTHY",
      "composite_score": 0.0,
      "reason_codes": ["ENVIRONMENT_MISMATCH"],
      "eligible": false
    }
  ]
}
```

---

## 9. Verification & Test Suite Summary

### 1. Automated Test Suite (664 Tests Passing)
- **Unit Tests:**
  - `tests/unit/cluster/test_health_snapshot.py` (10 tests)
  - `tests/unit/cluster/test_routing_engine.py` (8 tests)
  - `tests/unit/cluster/test_health_and_routing_persistence.py` (10 tests)
  - `tests/unit/api/test_routing_api.py` (4 tests)
  - `tests/unit/cluster/test_multi_cloud_routing.py` (1 test)
- **Integration Tests:**
  - `tests/integration/test_live_cluster_health_and_routing.py` (1 live scenario test covering 5 sequential cases)
- **Security & AST Safety:**
  - Full AST tree parse of `jarvis.cluster.routing` verifying zero execution calls, zero subprocesses, zero kubectl, and zero LLM imports.
- **Suite Baseline:**
  - Previous: 630 passed, 3 skipped, 1 warning.
  - Current: **664 passed**, 3 skipped, 1 warning, **0 failures, 0 regressions**.

### 2. Live Local Scenario Verification
Executed on real local Minikube cluster:
- **Scenario 1:** Cluster A (HEALTHY) vs Cluster B (DEGRADED) -> Cluster A deterministically selected.
- **Scenario 2:** Reversing health state (A UNAVAILABLE, B HEALTHY) -> Cluster B deterministically selected; A excluded.
- **Scenario 3:** Both clusters equally healthy -> Deterministic tie-breaker by `cluster_id` ascending.
- **Scenario 4:** Both clusters disabled -> `NO_ELIGIBLE_CLUSTER` returned.
- **Scenario 5:** Zero infrastructure mutations verified across all evaluations.

### 3. Multi-Cloud Mock Verification
Mocking connections across all 4 providers:
- Minikube (`local://`)
- AWS EKS (`https://*.eks.amazonaws.com`)
- Google GKE (`https://container.googleapis.com/...`)
- Azure AKS (`https://*.azmk8s.io:443`)
Evaluated simultaneously through the exact same provider-neutral interface with zero cloud-specific conditional logic.

### 4. Browser QA Suite
Executed Playwright automation tests:
- `test_m3_phase1_browser.py`: 0 console errors, 0 uncaught exceptions.
- `test_m2_phase5_browser.py`: 0 console errors, 0 uncaught exceptions.
- `devops-ai-agent-m1.html` and `web/index.html`: TARGET SELECTION recommendation panel verified.
- `devops-ai-agent-v2.1.html`: Preserved untouched.

---

## 10. Non-Goals & Architectural Boundaries

M3 Phase 3A explicitly does **NOT**:
1. Implement autonomous workload migration or cross-cluster failover.
2. Modify DNS records or load balancer routing rules.
3. Migrate Kafka or Temporal tasks between clusters.
4. Execute cross-cluster state or database replication.
5. Provision new cloud infrastructure or clusters.
6. Use machine learning, reinforcement learning, or LLM heuristics for routing selection.
