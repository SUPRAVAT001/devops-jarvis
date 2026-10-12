# M5 Phase 3 — Dependency-Aware Impact & Blast-Radius Safety Intelligence

**Status:** COMPLETE & GREEN  
**Milestone:** M5 Phase 3  
**Timestamp:** October 2026

---

## 1. Overview

M5 Phase 3 adds a real-time **Dependency Safety Intelligence** subsystem to DevOps Jarvis. Before any governed remediation action can target a workload, the system deterministically assesses the full multi-tier dependency graph, classifies a blast-radius advisory, surfaces upstream and downstream health signals, and runs post-execution dependency verification to detect unexpected cascading degradation.

This phase strictly maintains the M1 safety boundary: the `DependencySafetyAnalyzer` and `RecoveryEvaluator` are **read-only advisory services** — they produce structured context for operators and the risk engine, but they cannot mutate cluster state, approve actions, or bypass `PolicyEngine` or `RiskEngine`.

---

## 2. Architecture Components

### 2.1 Domain Model (`src/jarvis/domain/dependency_safety.py`)

- **`DependencyHealthStatus`** — Enum: `HEALTHY`, `DEGRADED`, `UNHEALTHY`, `STALE`, `UNKNOWN`.
- **`DependencyNodeRef`** — Typed reference to an upstream or downstream dependency node with health, criticality, depth, and relationship type.
- **`CriticalDependencyPath`** — Identified critical path from target to a critical node, with full traversal `nodes` list and `criticality_reason`.
- **`DependencySafetyContext`** — Full advisory context including:
  - Direct and transitive upstream dependencies
  - Direct and transitive downstream dependents
  - Blast-radius classification and score
  - Critical dependency paths
  - Affected namespaces and clusters
  - Upstream / downstream / target health summaries
  - Recent changes and temporal correlations
  - Staleness and unknown topology markers
- **`DependencyVerificationResult`** — Post-execution result including pass/fail, unexpected degradation flag, per-dependency evidence, and failure list.

### 2.2 Blast-Radius Analyzer (`src/jarvis/graph/impact.py`)

Advisory classification tiers (non-binding, strictly informational):

| Classification | Meaning |
|---|---|
| `ISOLATED` | Target affected only; no transitive dependencies |
| `NAMESPACE` | Dependent workloads within the same namespace |
| `CLUSTER` | Dependent workloads across multiple namespaces in the same cluster |
| `MULTI_CLUSTER` | Dependents span multiple clusters |
| `UNKNOWN` | Graph topology is incomplete or unindexed |

Scores computed as a normalized `[0.0, 1.0]` blast radius score based on directly/transitively affected node counts.

### 2.3 Dependency Safety Service (`src/jarvis/graph/safety.py`)

- Assembles `DependencySafetyContext` using the PostgreSQL engineering context graph.
- BFS traversal (cycle-safe with visited set) for upstream dependencies and downstream dependents up to configurable depth.
- Critical path detection: nodes marked with criticality properties trigger path recording.
- Health interpolation: current health scores loaded from `HealthIntelligenceRepository` and joined with context nodes.
- Stale telemetry invariant: observations older than 15 minutes are explicitly marked `STALE`.
- Unknown topology invariant: nodes not in the graph are truthfully marked `UNKNOWN`, never fabricated.
- Strict tenant isolation: all queries scoped to `tenant_id`.

### 2.4 Post-Execution Dependency Verification (`src/jarvis/recovery/evaluator.py`)

Extended `RecoveryEvaluator` with `verify_dependencies()`:

1. **Target health check**: Live workload state probed via `workload_checker`.
2. **Upstream dependency check**: All direct upstream dependencies verified against live checker.
3. **Downstream degradation detection**: Pre-execution baseline `health_status` compared against post-execution live state. Unexpected degradation (`HEALTHY → DEGRADED/UNHEALTHY`) flagged with `unexpected_degradation=True`.
4. **Structured failures list**: Each failure prefixed `"Unexpected degradation: ..."` for deterministic parsing.

### 2.5 Dependency-Aware Risk Integration (`src/jarvis/risk/engine.py`)

`RiskEngine.plan_risk()` extended with:
- `DependencySafetyContext` ingestion from `DependencySafetyService`
- Blast-radius escalation: `NAMESPACE` → medium risk floor; `CLUSTER` → high risk floor; `MULTI_CLUSTER` → critical risk floor.
- Upstream degradation trigger: DEGRADED upstream dependency escalates risk.
- Non-binding advisory: risk level recommendations fed to `PolicyEngine`; engine retains final decision authority.

### 2.6 Dependency-Aware Simulation (`src/jarvis/execution/simulation.py`)

`SimulationEngine` extended with:
- Pre-flight dependency safety context assembly.
- Blast-radius advisory embedded in simulation result.
- Affected dependency lists (`affected_dependencies`, `affected_downstream`) in simulation payload.
- Required post-execution verification checklist attached to simulation result.

### 2.7 REST API (`src/jarvis/api/app.py`)

New tenant-scoped read-only endpoints:

```
GET  /api/v1/engineering-context/safety/{workload_name}
     ?namespace=<ns>&cluster_id=<cluster>
     → DependencySafetyContextResponse

POST /api/v1/engineering-context/safety/verify
     body: { workload_name, namespace, action_id }
     → DependencyVerificationResultResponse
```

Both endpoints enforce `get_authenticated_context` tenant isolation. Zero mutation.

---

## 3. Frontend Integration (`web/index.html`)

### 3.1 Incident Inspector (Incidents Screen)

When an incident is selected and `selectLiveIncident()` is called:
- `getDependencySafetyContext(workloadName, namespace, clusterId)` is called automatically.
- **M5.3 DEPENDENCY SAFETY INTELLIGENCE** panel renders below the incident detail with:
  - Blast-radius badge, upstream/downstream health badges
  - Transitive dependency count, dependency depth, blast score
  - Direct upstream and downstream resource lists with health chips
  - Taxonomy badges: OBSERVED, DERIVED, REQUIRED CHECK, ADVISORY
  - CRITICAL DEPENDENCY PATHS section with traversal chain
  - ADVISORY WARNINGS section
  - **"Verify Live Dependencies"** action button

### 3.2 Engineering Context Inspector (Engineering Context Screen)

When `inspectWorkloadContext(name, namespace, clusterId)` is called from the topology table:
- Loads both `getWorkloadContext` and `getDependencySafetyContext` in parallel.
- Renders the **Dependency Safety Intelligence (M5.3)** card in the inspector panel.
- Blast-radius badge in inspector header updates from `selectedDependencySafety`.

### 3.3 Post-Execution Verification Panel

After `verifyLiveDependencies()` call:
- **Post-Execution Dependency Verification** section renders with:
  - VERIFIED PASS / FAILED status
  - Target, upstream, downstream health status badges
  - Unexpected Degradation flag
  - Verification evidence table

---

## 4. Safety Boundaries & Invariants

| Invariant | Enforcement |
|---|---|
| Zero direct cluster mutation | `DependencySafetyService`, `RecoveryEvaluator` have no Kubernetes executor imports |
| Strict tenant isolation | All DB queries scoped to `tenant_id`; cross-tenant data not accessible |
| Unknown topology truthfulness | Absent nodes reported as `UNKNOWN`, never fabricated |
| Stale telemetry detection | Observations older than 15 minutes marked `STALE` |
| Advisory classification only | Blast-radius advisory cannot approve actions or bypass `RiskEngine` |
| Secret scrubbing | `change_description` and properties redacted of tokens, passwords, API keys |

---

## 5. Verification & Test Coverage

| Test Suite | Coverage |
|---|---|
| `tests/unit/domain/test_dependency_safety_domain.py` | Domain model validation, edge cases |
| `tests/unit/risk/test_dependency_aware_risk.py` | Risk engine blast-radius escalation |
| `tests/unit/execution/test_dependency_aware_simulation.py` | Simulation with dependency context |
| `tests/unit/recovery/test_dependency_verification.py` | Post-execution verification: pass, upstream degradation, unknown telemetry |
| `tests/unit/api/test_dependency_safety_api.py` | API endpoint auth, tenant isolation, verify endpoint |
| `tests/integration/test_m5_3_dependency_safety_e2e.py` | Full live PostgreSQL + FastAPI E2E |
| `scripts/verify_m5_3_live.py` | Live Minikube + Postgres verification |
| `scripts/test_browser_m5_3.py` | Playwright browser QA (0 console errors, 0 failed requests) |

**Test Baseline:** 993 passed, 3 skipped, 0 failed, 1 warning

---

## 6. Browser QA Evidence

Screenshots captured at `docs/project/`:

- `m5_3_01_dependency_safety_panel.png` — Incident inspector with full M5.3 safety panel
- `m5_3_02_post_verification_passed.png` — Post-execution verification PASS screen
- `m5_3_03_engineering_context_safety.png` — Engineering Context inspector with M5.3 safety card

---

## 7. Future M5 Phases

- **M5 Phase 4 — Cross-Cluster & Multi-Environment Change Intelligence**: Correlating staging rollouts with production incident risk across fleet clusters, providing predictive cross-environment change intelligence while preserving tenant isolation and bounded autonomy.
