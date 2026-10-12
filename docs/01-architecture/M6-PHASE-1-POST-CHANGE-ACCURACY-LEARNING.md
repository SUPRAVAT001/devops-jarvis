# M6: Continuous Learning, Post-Change Telemetry Verification & Prediction Accuracy
## Architectural Design Specification & Low-Level Design (LLD)

**Status:** PROPOSED ARCHITECTURAL DESIGN SPECIFICATION (Read-Only Blueprint)  
**Milestone:** Milestone 6 (Continuous Learning & Post-Change Engineering Verification)  
**Document ID:** `M6-PHASE-1-POST-CHANGE-ACCURACY-LEARNING`  
**Authoritative Safety Contract:** [LLD v1.1](file:///home/sdash/devops-jarvis/docs/01-architecture/LLD-v1.1.md), [HLD v1.0](file:///home/sdash/devops-jarvis/docs/01-architecture/HLD.md)  
**Predecessor Milestone:** [M5 Phase 5 (Predictive Change Risk)](file:///home/sdash/devops-jarvis/docs/01-architecture/M5-PHASE-5-PREDICTIVE-CHANGE-RISK.md)  
**Date:** October 2026  

---

## 1. Executive Summary

Milestone 5 successfully established the predictive half of operational intelligence: before any planned infrastructure change is simulated or executed, DevOps Jarvis synthesizes an auditable, tenant-isolated **`PreChangeAssessment`** detailing cryptographic container image provenance, predicted dependency blast radius, inter-environment drift, and historical failure recurrences.

However, an intelligent autonomous platform cannot stop at static forecasting. To prevent drift, hubris, and compounding errors, the control plane must close the feedback loop between **pre-change expectations** and **post-change reality**:

> *"How accurate was our pre-change forecast? Did the blast radius exceed predictions? Did an unexpected upstream dependency degrade? Did the workload maintain stability across the post-execution observation window, and what should organizational memory learn from this outcome?"*

**Milestone 6 (Continuous Learning, Post-Change Telemetry Verification & Prediction Accuracy)** introduces an auditable, deterministic, multi-window evaluation engine. M6 systematically collects post-deployment telemetry across defined observation horizons (e.g. $T+5\text{m}$, $T+15\text{m}$, $T+1\text{h}$), normalizes observed impact against the original `PreChangeAssessment`, computes explainable prediction accuracy and calibration scores, and updates organizational memory—all without altering the authoritative execution or risk gates.

---

## 2. Motivation & Operational Problem Statement

Without a closed feedback loop between prediction and post-execution reality, automated systems suffer from four critical operational blind spots:

| Blind Spot | Operational Failure Scenario | M6 Architectural Solution |
|---|---|---|
| **Uncalibrated Optimism** | A service is predicted to have `ISOLATED` blast radius, but post-change telemetry reveals 3 downstream services experienced latency spikes. | M6 compares predicted vs observed blast radius, records a prediction divergence, and lowers future confidence on similar topology subgraphs. |
| **False-Negative Recurrence** | A change is tagged `LOW_CONCERN`, but 12 minutes post-execution the pods enter an OOMKilled loop identical to an incident from 3 months ago. | M6 correlates post-execution telemetry with historical incident signatures, logging an unpredicted failure pattern to organizational memory. |
| **Silent Success Masking** | An operator deploys a high-concern change that unexpectedly succeeds without incident. | M6 records successful mitigation and calibration data, preventing false-alarm fatigue in future assessments. |
| **Untracked Telemetry Drift** | Telemetry metrics degrade silently over a 60-minute window post-change, long after initial deployment checks passed. | Multi-window observation ($T+5\text{m}$, $T+15\text{m}$, $T+1\text{h}$) captures sustained stability rather than point-in-time illusion. |

---

## 3. Current M5.5 Baseline

The verified baseline entering Milestone 6 includes:
- **Core Governance Plane (M1)**: `IntentSchema` $\to$ `DeterministicPlanner` $\to$ `RiskEngine` $\to$ `OPA Policy` $\to$ `SimulationService` $\to$ `ApprovalService` $\to$ `ExecutionController` $\to$ `KubernetesExecutor` $\to$ `RollbackAction`.
- **Closed-Loop Self-Healing (M2)**: `RecoveryEvaluator`, `RemediationLoopProtection`, observation windows, autonomous rollback.
- **Incident Memory (M4.2)**: `PostMortemLearningRecord`, `IncidentTimeline`, `IncidentEvidenceSnapshot`, similarity search.
- **Health Intelligence (M4.3)**: `WorkloadHealthScore`, drift detection, capacity headroom.
- **Context Graph (M5.1–M5.4)**: `ContextNode`, `ContextEdge`, `ChangeRecord`, cycle-safe BFS dependency safety, cross-environment drift, cryptographic OCI image digest provenance (`sha256:<64 hex>`).
- **Pre-Change Engineering Intelligence (M5.5)**: `PreChangeAssessment` aggregate root persisted in PostgreSQL (`pre_change_assessments`), integrated into `RiskEngine.assess_plan()` and `SimulationService.simulate()`.
- **Repository Verification**: 1118 unit and integration tests passing, 3 skipped (cloud credentials), 1 warning, 0 failures, 16 baseline Minikube pods with zero unauthorized mutations.

---

## 4. Milestone 6 Goals

1. **Deterministic Telemetry Comparison**: Formulate mathematical, explainable comparisons between predicted impact (blast radius, dependency health, artifact provenance, concern) and observed telemetry.
2. **Multi-Window Observation Horizons**: Track post-change telemetry across bounded temporal windows ($T+5\text{m}$ immediate stability, $T+15\text{m}$ dependency propagation, $T+60\text{m}$ sustained equilibrium).
3. **Decoupled Success vs Accuracy**: Explicitly differentiate deployment execution outcome (SUCCEEDED vs FAILED/ROLLED_BACK) from prediction accuracy (ACCURATE vs DIVERGENT/FALSE_NEGATIVE).
4. **Epistemic Integrity**: Preserve `OBSERVED`, `CORRELATED`, `INFERRED`, `UNKNOWN`, and `STALE` states. Never convert missing telemetry into a perfect accuracy score.
5. **Organizational Memory Grounding**: Enrich M4.2 `PostMortemLearningRecord` and M4 incident memory with prediction accuracy metrics and lessons learned.
6. **Strict Multi-Tenancy**: Maintain tenant isolation across all observations, accuracy scores, calibration logs, and queries.

---

## 5. Non-Goals (Explicit Exclusions)

To maintain architectural safety, Milestone 6 explicitly excludes:
- **Autonomous Rollback Modification**: M6 evaluates post-change outcomes analytically. It does **not** trigger rollbacks directly. Rollbacks remain governed exclusively by M1/M2 `ExecutionController` and `SelfHealingService`.
- **Direct RiskEngine Mutation**: M6 does **not** allow post-change accuracy scores to dynamically rewrite `RiskEngine` rules or override risk policies at runtime.
- **Stochastic / Black-Box Machine Learning**: No non-deterministic neural networks, black-box regressions, or generative LLMs for computing accuracy or calibration scores. All scoring algorithms must be closed-form, deterministic arithmetic.
- **Autonomous Promotion**: M6 does **not** automatically promote workloads across environments based on high accuracy scores.
- **Bypassing Human Approval**: Historical high prediction accuracy never reduces a `HIGH` or `CRITICAL` risk change to autonomous execution.

---

## 6. Architecture & System Context

```
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                       PRE-CHANGE INTELLIGENCE (M5.5)                                   │
│                                                                                                        │
│   Context Graph ──┐                                                                                    │
│   Health Intel  ──┼──► PreChangeAssessmentService ──► PreChangeAssessment (Persisted)                │
│   Artifact Digest ┘                                             │                                      │
└─────────────────────────────────────────────────────────────────┼──────────────────────────────────────┘
                                                                  │
                                                                  ▼
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                       GOVERNED EXECUTION (M1)                                          │
│                                                                                                        │
│   Plan ──► RiskEngine ──► Policy ──► Simulation ──► Approval ──► Execution ──► Verification (M2)      │
└───────────────────────────────────────────────────────────────────────────────┬────────────────────────┘
                                                                                │
                                                                                ▼
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                  M6 CONTINUOUS LEARNING & EVALUATION PLANE                             │
│                                                                                                        │
│                                           Execution Completion Event                                   │
│                                                       │                                                │
│                                                       ▼                                                │
│                                     PostChangeTelemetryCollector                                       │
│                                       ├── T+5m  (Immediate Stability)                                  │
│                                       ├── T+15m (Dependency Impact)                                    │
│                                       └── T+60m (Sustained Equilibrium)                                │
│                                                       │                                                │
│                                                       ▼                                                │
│                                        PredictionAccuracyEvaluator                                     │
│                                 (Deterministic Comparison & Calibration)                               │
│                                                       │                                                │
│                                ┌──────────────────────┴──────────────────────┐                         │
│                                ▼                                             ▼                         │
│                      PostChangeVerification                        CalibrationRecord                   │
│                    (Telemetry & Deviations)                    (Accuracy & Feedback)                   │
│                                │                                             │                         │
│                                └──────────────────────┬──────────────────────┘                         │
│                                                       │                                                │
│                                                       ▼                                                │
│                                           Organizational Memory (M4.2)                                 │
│                                            (PostMortemLearningRecord)                                  │
└────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

---

## 7. End-to-End Data Flow

```mermaid
sequenceDiagram
    autonumber
    participant Exec as ExecutionController
    participant Verif as TelemetryVerifier (M2)
    participant Collector as PostChangeTelemetryCollector (M6)
    participant Evaluator as PredictionAccuracyEvaluator (M6)
    participant Repo as PostgresPostChangeRepository (M6)
    participant Memory as PostIncidentLearningService (M4)

    Exec->>Verif: Action Executed (task_id, action_id)
    Verif-->>Exec: Initial Verification Passed (healthy)
    Exec->>Collector: schedule_post_change_observation(task_id, action_id, assessment_id)
    
    Note over Collector: Wait horizon T+5m
    Collector->>Collector: collect_telemetry_snapshot(T+5m)
    Collector->>Evaluator: evaluate_horizon(T+5m, assessment, snapshot_5m)
    Evaluator->>Repo: save_verification_record(window="5m")

    Note over Collector: Wait horizon T+15m
    Collector->>Collector: collect_telemetry_snapshot(T+15m)
    Collector->>Evaluator: evaluate_horizon(T+15m, assessment, snapshot_15m)
    Evaluator->>Repo: save_verification_record(window="15m")

    Note over Collector: Wait horizon T+60m
    Collector->>Collector: collect_telemetry_snapshot(T+60m)
    Collector->>Evaluator: evaluate_horizon(T+60m, assessment, snapshot_60m)
    Evaluator->>Evaluator: compute_aggregate_accuracy_score()
    Evaluator->>Repo: save_calibration_record()
    Evaluator->>Memory: record_prediction_outcome(assessment_id, calibration)
```

---

## 8. Proposed Domain Contracts

All domain contracts are defined using Pydantic v2 with `extra="forbid"`, strict typing, and tenant scoping.

### 8.1 `ObservationWindowHorizon` (Enum)
```python
class ObservationWindowHorizon(StrEnum):
    """Temporal evaluation horizons for post-change telemetry."""
    IMMEDIATE_5M = "5m"      # Immediate deployment settling, crashloops, OOMs
    PROPAGATION_15M = "15m"  # Downstream dependency propagation, queue latency
    EQUILIBRIUM_60M = "60m"  # Sustained traffic equilibrium and memory leak checks
```

### 8.2 `PredictionAccuracyTier` (Enum)
```python
class PredictionAccuracyTier(StrEnum):
    """Categorical classification of prediction calibration."""
    EXACT_CALIBRATION = "EXACT_CALIBRATION"        # Predicted blast & outcome match observations
    CONSERVATIVE_OVERESTIMATE = "OVERESTIMATE"    # Predicted high risk, but change had minimal impact
    CRITICAL_UNDERESTIMATE = "UNDERESTIMATE"      # Predicted low risk, but change triggered broad degradation
    INCONCLUSIVE_TELEMETRY = "INCONCLUSIVE"        # Telemetry was missing, stale, or incomplete
```

### 8.3 `ObservedWorkloadTelemetry`
```python
class ObservedWorkloadTelemetry(BaseModel):
    """Point-in-time telemetry snapshot for a target or dependent workload."""
    model_config = ConfigDict(extra="forbid")

    workload_name: str
    namespace: str
    environment: str
    is_healthy: bool
    observed_replicas: int
    ready_replicas: int
    crash_loop_count: int
    restart_count: int
    container_image_digest: str | None = None
    cpu_utilization_ratio: float | None = None
    memory_utilization_ratio: float | None = None
    error_rate_5xx_percent: float | None = None
    p95_latency_ms: float | None = None
    telemetry_observed_at: datetime
    is_stale: bool = False
    is_unknown: bool = False
```

### 8.4 `PostChangeVerification`
```python
class PostChangeVerification(BaseModel):
    """
    Observed post-execution state compared against a specific evaluation horizon.
    """
    model_config = ConfigDict(extra="forbid")

    verification_id: str = Field(default_factory=lambda: str(uuid4()))
    tenant_id: str
    assessment_id: str
    action_id: str
    task_id: str
    workload_name: str
    target_environment: str
    horizon: ObservationWindowHorizon
    
    # Observed Infrastructure Telemetry
    target_telemetry: ObservedWorkloadTelemetry
    affected_dependencies_telemetry: list[ObservedWorkloadTelemetry] = Field(default_factory=list)
    observed_blast_radius: BlastRadiusClassification
    
    # Discrepancy Detections
    digest_divergence_detected: bool = False
    unpredicted_dependency_failures: list[str] = Field(default_factory=list)
    unpredicted_downstream_degradations: list[str] = Field(default_factory=list)
    unexpected_crashloops: int = 0
    
    # Execution vs Prediction Reality
    deployment_execution_succeeded: bool
    rollback_occurred: bool = False
    is_telemetry_complete: bool = True
    uncertainty_reasons: list[str] = Field(default_factory=list)
    
    evaluated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
```

### 8.5 `PredictionAccuracyScore`
```python
class PredictionAccuracyScore(BaseModel):
    """
    Quantitative mathematical assessment of how well PreChangeAssessment predicted reality.
    """
    model_config = ConfigDict(extra="forbid")

    accuracy_score_id: str = Field(default_factory=lambda: str(uuid4()))
    tenant_id: str
    assessment_id: str
    
    # Component Accuracies (0.0 = total discrepancy, 1.0 = exact prediction)
    blast_radius_accuracy: float = Field(ge=0.0, le=1.0)
    dependency_health_accuracy: float = Field(ge=0.0, le=1.0)
    provenance_accuracy: float = Field(ge=0.0, le=1.0)
    stability_forecast_accuracy: float = Field(ge=0.0, le=1.0)
    
    # Composite Score
    overall_accuracy_score: float = Field(ge=0.0, le=1.0)
    accuracy_tier: PredictionAccuracyTier
    calibration_drift: float = Field(description="Signed deviation: positive = overestimated risk, negative = underestimated risk")
    
    # Explanatory Notes
    deviation_summary: str
    key_deviations: list[str] = Field(default_factory=list)
    computed_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
```

### 8.6 `CalibrationRecord`
```python
class CalibrationRecord(BaseModel):
    """
    Durable calibration entry linking pre-change prediction to post-change learning.
    """
    model_config = ConfigDict(extra="forbid")

    calibration_id: str = Field(default_factory=lambda: str(uuid4()))
    tenant_id: str
    workload_name: str
    environment: str
    assessment_id: str
    accuracy_score: PredictionAccuracyScore
    historical_pattern_id: str | None = None
    learning_record_id: str | None = None
    operator_feedback_notes: str | None = None
    advisory_recommendation: str
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
```

---

## 9. Persistence Model & Database Design

To ensure zero impact on runtime execution while preserving full auditability, M6 data is stored in dedicated, tenant-partitioned PostgreSQL tables.

### 9.1 Table: `post_change_verifications`
```sql
CREATE TABLE post_change_verifications (
    verification_id VARCHAR(64) PRIMARY KEY,
    tenant_id VARCHAR(36) NOT NULL,
    assessment_id VARCHAR(64) NOT NULL REFERENCES pre_change_assessments(assessment_id) ON DELETE CASCADE,
    action_id VARCHAR(64) NOT NULL,
    task_id VARCHAR(64) NOT NULL,
    workload_name VARCHAR(128) NOT NULL,
    target_environment VARCHAR(64) NOT NULL,
    horizon VARCHAR(16) NOT NULL,
    deployment_succeeded BOOLEAN NOT NULL,
    rollback_occurred BOOLEAN NOT NULL DEFAULT FALSE,
    observed_blast_radius VARCHAR(32) NOT NULL,
    is_telemetry_complete BOOLEAN NOT NULL DEFAULT TRUE,
    verification_json JSONB NOT NULL,
    evaluated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX ix_pcv_tenant_workload ON post_change_verifications (tenant_id, workload_name);
CREATE INDEX ix_pcv_assessment_horizon ON post_change_verifications (assessment_id, horizon);
CREATE INDEX ix_pcv_tenant_evaluated_at ON post_change_verifications (tenant_id, evaluated_at DESC);
```

### 9.2 Table: `prediction_accuracy_records`
```sql
CREATE TABLE prediction_accuracy_records (
    calibration_id VARCHAR(64) PRIMARY KEY,
    tenant_id VARCHAR(36) NOT NULL,
    assessment_id VARCHAR(64) NOT NULL UNIQUE REFERENCES pre_change_assessments(assessment_id) ON DELETE CASCADE,
    workload_name VARCHAR(128) NOT NULL,
    environment VARCHAR(64) NOT NULL,
    overall_accuracy FLOAT NOT NULL,
    calibration_drift FLOAT NOT NULL,
    accuracy_tier VARCHAR(32) NOT NULL,
    accuracy_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX ix_par_tenant_workload ON prediction_accuracy_records (tenant_id, workload_name);
CREATE INDEX ix_par_accuracy_tier ON prediction_accuracy_records (tenant_id, accuracy_tier);
```

---

## 10. Prediction vs Observation Mapping Model

The evaluator performs direct, deterministic comparisons across four orthogonal dimensions:

```
┌─────────────────────────────────┬─────────────────────────────────┬─────────────────────────────────┐
│ Metric Dimension                │ Pre-Change Expectation (M5.5)   │ Observed Reality (M6 Telemetry) │
├─────────────────────────────────┼─────────────────────────────────┼─────────────────────────────────┤
│ 1. Artifact Provenance          │ Target Image Digest (sha256...) │ K8s Container Status Digest     │
│ 2. Blast Radius                 │ Predicted (ISOLATED/NAMESPACE..)│ Pods Impacted Across Cluster    │
│ 3. Dependency Health            │ Predicted Unhealthy Dependencies│ Upstream / Downstream Restarts  │
│ 4. Workload Stability           │ Forecast Concern Level & Score  │ 5xx Error Spikes & CrashLoops   │
└─────────────────────────────────┴─────────────────────────────────┴─────────────────────────────────┘
```

---

## 11. Accuracy & Calibration Mathematical Model

Accuracy scoring is deterministic, bounded in $[0.0, 1.0]$, and penalizes unexpected regressions more severely than conservative overestimates:

### 11.1 Component Scores
1. **Provenance Accuracy ($A_{prov}$)**:
   $$A_{prov} = \begin{cases} 1.0 & \text{if } D_{observed} == D_{expected} \\ 0.0 & \text{if } D_{observed} \neq D_{expected} \text{ (Digest Divergence)} \\ 0.8 & \text{if digest unverified but tag identical} \end{cases}$$

2. **Blast Radius Accuracy ($A_{blast}$)**:
   Let rank order be $\text{ISOLATED} (1) < \text{NAMESPACE} (2) < \text{CLUSTER} (3) < \text{MULTI\_CLUSTER} (4)$:
   $$\Delta_{blast} = \text{Rank}(B_{observed}) - \text{Rank}(B_{predicted})$$
   $$A_{blast} = \begin{cases} 1.0 & \text{if } \Delta_{blast} = 0 \\ 0.7 & \text{if } \Delta_{blast} < 0 \text{ (Conservative overestimate)} \\ \max(0.0, 1.0 - 0.4 \times \Delta_{blast}) & \text{if } \Delta_{blast} > 0 \text{ (Dangerous underestimate)} \end{cases}$$

3. **Dependency Health Accuracy ($A_{dep}$)**:
   $$A_{dep} = 1.0 - \min\left(1.0, 0.25 \times N_{\text{unpredicted degraded dependencies}}\right)$$

4. **Stability Forecast Accuracy ($A_{stab}$)**:
   $$A_{stab} = \begin{cases} 1.0 & \text{if stable and concern } \le \text{MODERATE} \\ 1.0 & \text{if failed/rolled back and concern } \ge \text{ELEVATED} \\ 0.6 & \text{if stable but concern was CRITICAL (overestimate)} \\ 0.0 & \text{if crashloop/failed but concern was LOW (underestimate)} \end{cases}$$

### 11.2 Composite Score & Calibration Drift
$$A_{overall} = 0.35 \times A_{blast} + 0.25 \times A_{dep} + 0.20 \times A_{prov} + 0.20 \times A_{stab}$$

$$\text{Calibration Drift} = S_{predicted\_risk} - S_{observed\_risk}$$

Where:
- $S_{predicted\_risk} \in [0.05, 0.90]$ is the predicted concern ratio derived from `ForecastConcernLevel` (INFORMATIONAL=0.05, LOW=0.15, MODERATE=0.40, ELEVATED=0.70, CRITICAL=0.90).
- $S_{observed\_risk} \in [0.05, 1.0]$ is the observed operational impact ratio synthesized from observed post-change telemetry:
  $$S_{observed\_risk} = \max\left(S_{stability}, S_{blast}, S_{dependency}\right)$$
  - $S_{stability}$: 0.85 if rollback or execution failed; $\min(0.85, 0.70 + 0.05 \times \text{crashloops})$ if crashlooping; 0.50 if unhealthy; 0.05 if healthy.
  - $S_{blast}$: 0.05 for ISOLATED; 0.35 for NAMESPACE; 0.70 for CLUSTER; 0.95 for MULTI_CLUSTER.
  - $S_{dependency}$: $\min(0.90, 0.05 + 0.20 \times N_{\text{degraded deps}})$.

> **Architectural Amendment Note (M6 Phase 2 Correctness Audit):**  
> The original preliminary draft equation `Calibration Drift = Concern Score - (1.0 - A_{overall})` conflated prediction error $(1.0 - A_{overall})$ with observed risk. Under that draft, when a high-risk failure was accurately forecast ($A_{overall} = 1.0$), prediction error was zero, falsely yielding $+0.90$ (OVERESTIMATE) for an accurate prediction of catastrophic failure. The corrected closed-form formula $S_{predicted\_risk} - S_{observed\_risk}$ strictly preserves directional calibration: positive drift indicates true risk overestimation, negative drift indicates risk underestimation, and balanced drift ($|\text{drift}| \le 0.25$) with high accuracy ($A_{overall} \ge 0.85$) represents `EXACT_CALIBRATION`.

### 11.3 Multi-Horizon Evaluation Policy
- When all 3 observation horizons ($T+5\text{m}$, $T+15\text{m}$, $T+60\text{m}$) are complete, the evaluation is classified as `FULL_MULTI_HORIZON` with canonical weights $[0.20, 0.30, 0.50]$.
- When fewer than 3 horizons are evaluated, the evaluation is explicitly labeled `PROVISIONAL` in deviation summaries and advisory recommendations, normalized across observed windows.
- If telemetry for any horizon is missing, unknown, or stale (`is_telemetry_complete = False`), the calibration tier is strictly `INCONCLUSIVE`.

---

## 12. Organizational Memory Integration (M4.2)

When an evaluation completes across all observation windows:
1. If the change was **accurate and successful**: M6 records a positive calibration entry, reinforcing confidence in the workload's topology subgraph.
2. If the change triggered an **incident or rollback**: M6 links the `PostChangeVerification` directly to the incident's `PostMortemLearningRecord`, adding the pre-change prediction to the post-mortem timeline under `IncidentTimelineEventType.LEARNING_RECORDED`.
3. If an **unpredicted failure** occurred: A `lessons_learned` bullet is automatically proposed for human review in organizational memory:
   > *"Pre-change assessment predicted ISOLATED blast radius, but change triggered downstream latency degradation in service 'order-processor'. Recommend expanding context graph topology."*

---

## 13. Governance Boundaries & Non-Bypass Invariants

1. **Sole Risk Authority**: `RiskEngine` remains the sole authority for `RiskLevel`. High historical prediction accuracy **cannot** downgrade a future production deployment.
2. **Sole Simulation Authority**: `SimulationService` remains the sole dry-run engine.
3. **Sole Verification Authority**: Existing `RecoveryEvaluator` determines whether an action passed execution. M6 only evaluates the *accuracy of the prior prediction*.
4. **Advisory Learning Only**: M6 produces historical evidence. It never modifies live Kubernetes resources or triggers autonomous promotions.

---

## 14. Security & Multi-Tenant Isolation

1. **Tenant Filtering**: Every SQL query and API endpoint enforces `tenant_id` at the database index level (`WHERE tenant_id = :tenant_id`).
2. **Cross-Tenant Rejection**: Querying an assessment or verification record belonging to another tenant returns `404 Not Found`.
3. **No Secret Ingestion**: Telemetry collectors scrub all environment variables, secret keys, bearer tokens, and kubeconfigs before building `ObservedWorkloadTelemetry`.

---

## 15. Failure Modes & Graceful Degradation

| Failure Mode | Degraded Behavior | Safety Guarantee |
|---|---|---|
| **Prometheus / Telemetry Unavailable** | `is_telemetry_complete = False`, `accuracy_tier = INCONCLUSIVE`. | Never assumes 100% accuracy; logs missing telemetry warning. |
| **PreChangeAssessment Deleted/Missing** | Post-change verification logs warning; cannot compute accuracy score. | Execution and recovery proceed unaffected. |
| **Rollback Occurred During Rollout** | Evaluator inspects rollback cause, evaluates whether pre-change forecast flagged risk. | Accurately credits forecast if risk was elevated; flags underestimate if forecast was low. |
| **Worker Process Crash During Observation** | Background task checkpointed in database; resumes at next window. | Idempotent updates keyed by `(assessment_id, horizon)`. |

---

## 16. Observability of the Learning Pipeline

The M6 pipeline exposes internal Prometheus metrics:
- `jarvis_m6_evaluations_total{status="completed|failed|inconclusive"}`
- `jarvis_m6_prediction_accuracy_score{workload="..."}`
- `jarvis_m6_calibration_drift{environment="..."}`
- `jarvis_m6_telemetry_missing_total{reason="..."}`

---

## 17. Future REST API & Web Console Surface (Phase 4)

### 17.1 Endpoints
- `GET /api/v1/learning/verifications?workload_name=...`
- `GET /api/v1/learning/verifications/{verification_id}`
- `GET /api/v1/learning/calibration/{workload_name}`
- `GET /api/v1/learning/accuracy-trends?environment=production`

### 17.2 Web Console
- **"Post-Change Telemetry & Accuracy" Panel** in `web/index.html`:
  - Visual side-by-side comparison: **What Jarvis Predicted** vs **What Actually Happened**.
  - Calibration accuracy badge (e.g. `94% ACCURATE · EXACT CALIBRATION`).
  - Deviation breakdown chips (`Blast Radius: Matched`, `Dependencies: +1 Unpredicted Degradation`).
  - Timeline graph comparing $T+5\text{m}$, $T+15\text{m}$, $T+60\text{m}$ health metrics.

---

## 18. Phased Implementation Breakdown

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        M6 IMPLEMENTATION PHASES                         │
├─────────────────────────────────────────────────────────────────────────┤
│ PHASE 1: Domain Models, Persistence & Alembic Migrations                │
│          • Implement domain schemas in src/jarvis/domain/learning.py     │
│          • Create Alembic migration for verification & calibration      │
│          • Implement PostgresPostChangeRepository                       │
│                                                                         │
│ PHASE 2: Post-Change Telemetry Collector & Accuracy Evaluation Service   │
│          • Build PostChangeTelemetryCollector & AccuracyEvaluator       │
│          • Implement deterministic scoring and calibration algorithms   │
│          • Comprehensive unit tests for component scores & edge cases   │
│                                                                         │
│ PHASE 3: Integration with Recovery Pipeline & Organizational Memory     │
│          • Hook into ExecutionController / SelfHealingService completion│
│          • Enrich PostMortemLearningRecord with accuracy metrics        │
│          • Integration tests with live PostgreSQL and Minikube          │
│                                                                         │
│ PHASE 4: REST API Endpoints & Web Console Visualization                 │
│          • Add /api/v1/learning/... API endpoints                       │
│          • Build comparison cards & calibration graphs in web/index.html│
│          • Playwright browser QA and live zero-mutation verification    │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## 19. Testing Strategy

1. **Unit Tests**:
   - Component accuracy calculations (blast radius, dependency unhealth, provenance match).
   - Calibration drift sign correctness (positive = overestimate, negative = underestimate).
   - Incomplete and stale telemetry handling (`is_telemetry_complete=False`).
   - Tenant isolation across models and score repositories.
2. **Integration Tests**:
   - Planned Change $\to$ Execution $\to$ Post-Change Verification ($T+5\text{m}$) $\to$ PostgreSQL Persistence.
   - Verification with simulated unexpected downstream degradation.
3. **Live Verification**:
   - Zero-mutation checks on live Minikube cluster (16 pods before and after).
   - Live PostgreSQL persistence of verification records.

---

## 20. Live Verification Strategy

A dedicated non-destructive script `scripts/verify_m6_live.py`:
1. Record Minikube baseline pod count (16 pods).
2. Seed pre-change assessment for deployment action.
3. Simulate post-change telemetry collection at $T+5\text{m}$.
4. Verify accuracy evaluator computes deterministic score and calibration drift.
5. Verify cross-tenant isolation (Tenant B cannot read Tenant A calibration).
6. Verify pod count remains exactly 16 pods.

---

## 21. Risks & Tradeoffs

| Risk | Mitigation |
|---|---|
| **Telemetry Delay / Flap** | $T+5\text{m}$ may capture temporary container startup latency. Mitigation: Multi-horizon evaluation ($T+15\text{m}$, $T+60\text{m}$) confirms true equilibrium. |
| **Database Bloat from Snapshots** | Telemetry snapshots stored as structured JSONB. Mitigation: Implement 90-day retention pruning for verification records. |
| **Confirmation Bias in Self-Evaluation** | System might grade itself too leniently. Mitigation: Asymmetric penalty function where unpredicted failures heavily penalize the score ($0.0$). |

---

## 22. Future Extensions (M7 Preview)

1. **Progressive Canary Intelligence**: Evaluating accuracy across intermediate rollout stages (10% $\to$ 25% $\to$ 50% $\to$ 100%).
2. **Federated Multi-Cluster Calibration**: Cross-comparing accuracy scores across AWS EKS, Google GKE, and Azure AKS clusters.
3. **PostgreSQL Row-Level Security (RLS)**: Native database-level tenant isolation hardening.

---

## 23. Open Architectural Questions

1. **Observation Window Scheduling**: Should windows be polled via background cron tasks (`schedule` tool / Celery) or triggered asynchronously by the control-loop worker?
   * *Proposed Answer*: Use existing `ControlLoopWorker` and `AsyncEventQueue` (M4.1) for deterministic scheduling.
2. **Evaluation Window Duration**: Are 5m, 15m, and 60m optimal for all workloads?
   * *Proposed Answer*: Default to 5m, 15m, 60m with optional tenant configuration overrides.
3. **Retention Policy**: Should verification snapshots be retained indefinitely or pruned after 90 days?
   * *Proposed Answer*: Retain `PredictionAccuracyScore` permanently (lightweight); prune raw telemetry snapshots after 90 days.

---

## 24. Milestone 6 Completion Criteria Checklist

- [ ] **Phase 1**: Domain models in `src/jarvis/domain/learning.py` and Alembic migrations created.
- [ ] **Phase 1**: Persistence repository in `src/jarvis/learning/repository.py` implemented.
- [ ] **Phase 2**: `PredictionAccuracyEvaluator` service implemented with deterministic component scoring.
- [ ] **Phase 2**: Unit test suite covering component scoring, calibration, and edge cases passing.
- [ ] **Phase 3**: Integration with `ExecutionController` completion hook and M4.2 incident memory.
- [ ] **Phase 3**: Multi-window verification tests passing with live PostgreSQL.
- [ ] **Phase 4**: REST APIs exposed under `/api/v1/learning/...`.
- [ ] **Phase 4**: Web console UI panel rendering prediction vs reality in `web/index.html`.
- [ ] **Phase 4**: Playwright browser QA passing with 0 console errors.
- [ ] **Verification**: Full pytest suite passing with zero regressions and zero Kubernetes mutations.
