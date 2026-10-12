# M4 Phase 3 — Continuous Health Intelligence, Drift Detection & Resource Intelligence

## 1. Executive Summary

DevOps Jarvis is designed as an autonomous, governed engineering control system, not a passive chatbot.
In **M4 Phase 3**, the platform introduces a continuous, deterministic intelligence layer responsible for:
- Continuous Workload Health Scoring across clusters, namespaces, and workloads.
- Pure Deterministic Desired-State vs. Observed-State Drift Detection.
- Resource Pressure & Capacity Headroom Monitoring.
- Trend Intelligence & Anomaly Signal Generation.
- Incident Candidate Promotion through deterministic priority evaluation.
- Strictly Advisory Historical Memory Integration.
- End-to-end integration into the autonomous SRE control loop without bypassing safety boundaries.

---

## 2. Core Architectural Invariants & Safety Boundaries

```
Telemetry / Cluster Adapter (Read-Only)
  → HealthIntelligenceService (Scan & Score)
  → WorkloadHealthScore [0.0, 1.0]
  → DriftDetector (Spec vs Status)
  → CapacityHeadroom & ResourcePressure
  → Trend & Anomaly Evaluators
  → HealthFindingPrioritizer (Score 0-100)
  → IncidentCandidate Evaluation
  → ControlLoopQueue (HEALTH_FINDING_DETECTED / DRIFT_FINDING_DETECTED)
  → ControlLoopWorker (Gate: severity >= error)
  → ObservabilityService (Ingest OperationalEvent)
  → CorrelationEngine (Correlate into Incident)
  → Incident Lifecycle (INVESTIGATING → RCA → Remediation Proposal)
  → Safety Pipeline (RiskEngine → PolicyEngine → ApprovalEngine → SimulationEngine → ExecutionController)
```

### Mandatory Invariant Checklist
1. **Observation-Only**: The Health Intelligence engine possesses zero mutation capability. It contains no `kubectl exec`, no shell execution, no `subprocess`, and no direct infrastructure mutation endpoints.
2. **Health Finding ≠ Incident**: A health finding is an objective observation of degraded state or divergence. It becomes an incident candidate only when deterministic priority thresholds are exceeded.
3. **Incident Candidate ≠ Confirmed Incident**: Incident candidates are emitted as control loop events to be ingested by `ObservabilityService` and evaluated by `CorrelationEngine`. The health engine never creates incidents directly.
4. **Pure Deterministic Drift Detection**: Drift detection compares desired specifications (spec) with observed status. Heuristics, probabilities, and LLM outputs cannot determine drift or health scores.
5. **No Self-Scaling from Headroom**: Capacity headroom observations never trigger automatic scaling. Low headroom produces findings that route through the governed incident and remediation pipeline.
6. **Historical Memory is Strictly Advisory**: Prior incident patterns inform operators and RCA as advisory context. Memory records cannot authorize actions or bypass safety gates.
7. **Strict Multi-Tenant Isolation**: Every database table, domain model, API endpoint, and queue message enforces `tenant_id`. Cross-tenant queries are structurally impossible.
8. **Unknown Remains UNKNOWN**: When cluster metrics or node conditions are missing or ambiguous, capacity headroom remains `UNKNOWN` rather than guessing.

---

## 3. Deterministic Workload Health Scorer

Workload health is scored deterministically on a scale of `[0.0, 1.0]`, where `1.0` represents optimal health and `0.0` represents complete failure.

### Penalty Formulation
```
Score = 1.0 - (AvailabilityPenalty + CrashLoopPenalty + OOMPenalty + PendingPenalty + RestartPenalty)
```
Bounded within `[0.0, 1.0]`.

| Condition | Penalty Calculation | Max Deduction |
| :--- | :--- | :--- |
| **Availability Shortfall** | `(1.0 - (ready_replicas / desired_replicas)) * 0.50` | `0.50` |
| **CrashLoopBackOff Pods** | `min(crash_loop_pods * 0.20, 0.40)` | `0.40` |
| **OOMKilled Pods** | `min(oom_killed_pods * 0.25, 0.50)` | `0.50` |
| **Stuck Pending Pods** | `min(pending_pods * 0.15, 0.30)` | `0.30` |
| **Restart Surges** | `min((total_restarts / 10) * 0.10, 0.20)` | `0.20` |

Each deduction generates an explainable `contributing_factor` string, guaranteeing complete operational transparency without black-box inference.

---

## 4. Pure Deterministic Drift Detector

The drift detection engine compares authoritative Kubernetes desired spec against observed runtime status:

### Drift Classifications
1. **Replica Drift (`replica_drift`)**:
   - `desired_replicas != observed_replicas`
   - Magnitude: `|desired - observed| / max(desired, 1)`
   - Severity:
     - 0 ready out of desired > 0 → `CRITICAL`
     - Ready < 50% of desired → `HIGH`
     - Ready < desired → `MEDIUM`
2. **Image Drift (`image_drift`)**:
   - `desired_image != observed_image`
   - Detects unmanaged tag overrides, failed rollouts, or unauthorized deployments.
   - Severity: `HIGH`
3. **Resource Limit Drift (`resource_limit_drift`)**:
   - Compares CPU/memory requests and limits between desired template and running container statuses.
   - Severity: `MEDIUM` (or `HIGH` if limits removed).
4. **Configuration & Label Drift (`config_drift`)**:
   - Compares expected labels and annotations against observed metadata.
   - Severity: `LOW` or `MEDIUM`.

---

## 5. Resource Pressure & Capacity Headroom

### Classification Taxonomy
- `HEALTHY_HEADROOM`: All ready nodes available, CPU and memory headroom > 20%.
- `LOW_HEADROOM`: Headroom between 10% and 20%, or unready nodes present.
- `CRITICAL_HEADROOM`: Headroom < 10%, or zero ready nodes available.
- `UNKNOWN`: Missing metrics adapter data, unparseable allocatable resources, or 0 registered nodes.

Safety Margin: Threshold defaults to 20% margin. Under pressure, findings are promoted for SRE attention rather than triggering unmonitored scaling.

---

## 6. Trend Intelligence & Anomaly Signals

- **Linear Rate of Change**: Computed across rolling observation windows (default 5-minute to 1-hour samples).
- **Statistical Anomaly Detection**:
  - Evaluation against baseline historical distributions using Z-score thresholding (> 3.0 standard deviations) or IQR outlier fences.
- **Invariant**: An anomaly signal is strictly an **evidence signal**, never an autonomous root cause determination.

---

## 7. Incident Candidate Promotion & Control Loop Integration

The `HealthFindingPrioritizer` computes a deterministic 0-100 composite priority score:
- Base severity weight (Critical: 40, Error: 25, Warning: 15, Info: 5)
- Category impact weight (CrashLoop: 20, Unavailable: 25, Drift: 15, Pressure: 15)
- Workload degradation weight (`(1.0 - health_score) * 20`)

### Promotion Gate
Findings with `priority_score >= 60.0` or explicit `severity == "critical"` are promoted to `IncidentCandidate`.

```
HealthFinding (Candidate)
  → Enqueue ControlLoopEvent(HEALTH_FINDING_DETECTED)
  → ControlLoopWorker._handle_health_finding_detected
  → Ingest OperationalEvent into ObservabilityService
  → Enqueue ControlLoopEvent(OPERATIONAL_EVENT_RECEIVED)
  → CorrelationService.correlate_event
  → Durable Incident created in PostgreSQL
```

---

## 8. Historical Memory Advisory Integration

The health intelligence service interfaces with M4 Phase 2 organizational memory through `HistoricalMemoryAdvisoryService`:
- Safe lookup of similar past incidents for the affected workload and failure symptoms.
- Result includes `status: "POSSIBLE_HISTORICAL_PATTERN"` or `"NO_HISTORICAL_PATTERN"`.
- Mandatory advisory disclaimer attached to every advisory payload:
  > *"Historical memory is strictly advisory. It cannot authorize or execute mutations, nor bypass safety boundaries."*

---

## 9. REST API Reference

All endpoints are mounted under `/api/v1/health-intelligence/` and require valid JWT Bearer authentication.

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `POST` | `/api/v1/health-intelligence/scan` | Trigger on-demand health scan (returns 202 Accepted, enqueues worker event) |
| `GET` | `/api/v1/health-intelligence/scans` | List recent scan cycles with summary finding counts |
| `GET` | `/api/v1/health-intelligence/workload-scores` | Query composite workload health scores and contributing factors |
| `GET` | `/api/v1/health-intelligence/findings` | Query active health findings, filterable by severity and kind |
| `GET` | `/api/v1/health-intelligence/drift` | Query detected specification drift across workloads |
| `GET` | `/api/v1/health-intelligence/capacity` | Query cluster and namespace capacity headroom snapshots |

---

## 10. Database Schema (PostgreSQL)

Created via Alembic migration `b3c4d5e6f7a8_create_m4_phase3_health_intelligence_tables.py`:
- `health_scan_results`: Header record for scan cycles.
- `workload_health_scores`: Composite scores and contributing factors per workload.
- `health_findings`: Structured health observations and anomaly signals.
- `drift_findings`: Desired vs observed divergence records.
- `resource_pressures`: Node and namespace utilisation measurements.
- `capacity_headroom`: Schedulable margins and headroom classifications.

All tables enforce `tenant_id` indexes and foreign keys linking findings to `scan_id`.
