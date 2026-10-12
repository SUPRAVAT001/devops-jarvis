# M7: Governed Progressive Delivery & SRE Canary Mission Control
## Architectural Design Specification & Low-Level Design (LLD)

**Status:** APPROVED (M7 Phase 1 Implemented & Verified; Phase 2 Awaiting Authorization)  
**Milestone:** Milestone 7 (Governed Progressive Delivery & SRE Canary Mission Control)  
**Document ID:** `M7-GOVERNED-PROGRESSIVE-DELIVERY-CANARY`  
**Authoritative Safety Contract:** [LLD v1.1](file:///home/sdash/devops-jarvis/docs/01-architecture/LLD-v1.1.md), [HLD v1.0](file:///home/sdash/devops-jarvis/docs/01-architecture/HLD.md)  
**Predecessor Milestones:** [M1 Governed Execution](file:///home/sdash/devops-jarvis/docs/01-architecture/LLD-v1.1.md), [M4.1 Work Queue](file:///home/sdash/devops-jarvis/src/jarvis/control_loop/queue.py), [M4.2 Incident Memory](file:///home/sdash/devops-jarvis/src/jarvis/memory/repository.py), [M5.5 Pre-Change Risk](file:///home/sdash/devops-jarvis/docs/01-architecture/M5-PHASE-5-PREDICTIVE-CHANGE-RISK.md), [M6 Continuous Learning](file:///home/sdash/devops-jarvis/docs/01-architecture/M6-PHASE-1-POST-CHANGE-ACCURACY-LEARNING.md)  
**Revision Date:** October 2026  

---

## 1. Executive Summary & Authoritative Principles

### 1.1 Project North Star & Operating Model
The North Star of DevOps Jarvis is:
> **Performing the end-to-end responsibilities of a DevOps/SRE/Platform team on production infrastructure, with controlled human governance.**

DevOps Jarvis operates strictly under a single, deterministic, closed-loop operating model:
$$\text{Understand Intent} \longrightarrow \text{Plan} \longrightarrow \text{Validate} \longrightarrow \text{Assess Risk} \longrightarrow \text{Simulate} \longrightarrow \text{Obtain Required Approval} \longrightarrow \text{Execute (Governed Actuator)} \longrightarrow \text{Observe} \longrightarrow \text{Verify} \longrightarrow \text{Recover} \longrightarrow \text{Learn}$$

Operational autonomy is **never unbounded**. All actions remain strictly governed by policy, deterministic risk evaluation, human authorization gates, and lease-backed idempotency.

### 1.2 Historical Checkpoint Context
As of this specification, DevOps Jarvis has completed Milestones M1 through M5.5 and M6 Phases 1–4:
- **M1**: Governed execution plane, task state machine, and single actuator (`ExecutionController`).
- **M2**: Autonomous incident correlation and closed-loop self-healing.
- **M3**: Multi-cluster execution routing and cloud IAM credential safety.
- **M4**: Durable operational work queue (`PostgresOperationalWorkQueue`), incident memory (`PostgresIncidentMemoryStore`), and health intelligence.
- **M5**: Graph-based topology safety, cycle-safe blast radius analysis, cryptographic digest provenance, and pre-change predictive risk (`PreChangeAssessment`).
- **M6**: Post-change multi-horizon verification ($T+5\text{m}, T+15\text{m}, T+60\text{m}$), 4-dimensional prediction accuracy scoring, calibration drift tracking, and organizational memory integration.
- **Historical Test Checkpoint**: Full suite reported at 1,227 passed, 3 skipped, 2 warnings (historical checkpoint fact; not claimed as independently reproduced during this architecture revision).
- **Database Schema**: Alembic head revision `f4a5b6c7d8e9`.
- **Active Cluster Baseline**: Minikube with 16 baseline pods (including 2 staging test fixtures in `ImagePullBackOff`). Read-only inspection verifies **zero Ingress resources and zero IngressClasses** currently configured.
- **Cloud Integration**: Three cloud integration test suites requiring explicit opt-in credentials.

### 1.3 The Operational Problem Statement
DevOps Jarvis features sophisticated pre-change risk intelligence (M5.5) and post-change accuracy learning (M6). However, the infrastructure actuator (`KubernetesExecutor` invoked via `ExecutionController`) currently executes deployments as an **all-at-once, single-step mutation**:
- When a deployment action is executed, 100% of the workload's pods are updated simultaneously via a Kubernetes rolling update.
- If a new container image suffers from subtle runtime defects (e.g., memory leaks, database connection pool starvation, elevated p95 latency, intermittent 5xx responses), live user traffic experiences immediate degradation across the entire fleet before post-change verification ($T+5\text{m}$) or reactive recovery can intervene.
- In enterprise SRE, mission-critical production services require **Governed Progressive Delivery**:
  - Deploying a canary workload instance alongside the stable baseline.
  - Shifting live traffic in controlled, verifiable stages (e.g., 10% $\to$ 25% $\to$ 50% $\to$ 100%).
  - Evaluating live comparative telemetry differentials between canary and baseline under deterministic policy.
  - Automatically aborting degraded rollouts and restoring routing before user impact widens.
  - Providing SRE operators with an interactive Mission Control cockpit to inspect verified routing, review comparative telemetry, and manually supervise promotions or aborts.

### 1.4 Scope & Boundary of this Document
- **Status:** **PROPOSED — AWAITING APPROVAL**.
- **No Implementation:** This document establishes the architectural, interface, safety, and telemetry contracts for M7. No application code, database schema migrations, API endpoints, or UI templates are modified in this task.
- **No Inventions:** Unverified capabilities (such as NGINX Ingress controllers) are explicitly treated as pluggable candidate adapters requiring runtime validation, not assumed present.
- **No Unsupported Claims:** M7 explicitly rejects marketing claims of "guaranteed zero downtime" or "instantaneous zero blast radius". All guarantees are rigorously defined with their governing conditions and explicit limitations.

---

## 2. Architectural Authorities & The Single Governed Actuator

A critical design requirement of DevOps Jarvis is maintaining strict separation of concerns and preserving established architectural authorities. M7 **does not** introduce competing control paths.

```text
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                       PRE-CHANGE INTELLIGENCE                                          │
│   Planner  ──►  RiskEngine (Sole Risk Authority)  ──►  SimulationService (Sole Simulation Authority)   │
│                                           │                                                            │
│                                           ▼                                                            │
│                         ApprovalService (Sole Approval Authority)                                      │
└───────────────────────────────────────────┬────────────────────────────────────────────────────────────┘
                                            │
                                            ▼
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                  M7 PROGRESSIVE CANARY ORCHESTRATION                                   │
│   CanaryOrchestrationService (State Machine, Stage Timer & Dwell Coordinator)                          │
│   CanaryEvaluator (Deterministic Stage Decision Engine: SAFE, PAUSE, SUPERVISE, ABORT, INCONCLUSIVE)   │
│   TrafficRoutingAdapter (Pluggable Routing Abstraction & Capability Validator)                        │
└───────────────────────────────────────────┬────────────────────────────────────────────────────────────┘
                                            │ Dispatches Typed Actions
                                            ▼
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                 EXECUTION CONTROLLER (M1 SOLE ACTUATOR)                                │
│   ExecutionController.execute(request, approval, cluster)                                              │
│   - Enforces cluster/namespace/image whitelists, max replicas, lease locks, idempotency               │
│   - Routes to KubernetesExecutor / CloudActuators                                                      │
└───────────────────────┬────────────────────────────────────────────────┬───────────────────────────────┘
                        │                                                │
                        ▼                                                ▼
┌───────────────────────────────────────────────┐ ┌──────────────────────────────────────────────────────┐
│           POST-RECOVERY & OUTCOMES            │ │             POST-CHANGE LEARNING (M6)                │
│   RecoveryEvaluator (Sole Recovery Authority) │ │   PostChangeVerification (T+5m, T+15m, T+60m)        │
│   PostgresOperationalEventRepository          │ │   PredictionAccuracyEvaluator (Sole Accuracy Auth)   │
│   IncidentMemoryStore (M4.2 Sole Memory Path) │ │   CalibrationDriftAnalyzer (Sole Calibration Auth)   │
└───────────────────────────────────────────────┘ └──────────────────────────────────────────────────────┘
```

### 2.1 Preservation of Existing Authorities
| Authority Component | Existing Responsibility | M7 Role & Invariant |
| :--- | :--- | :--- |
| **`RiskEngine`** | Sole change-risk authority. | Evaluates initial canary plan risk and assesses overall progressive delivery blast radius. Canary evaluation does **not** redefine overall change risk. |
| **`SimulationService`** | Sole non-mutating simulation authority. | Validates manifests, dry-runs deployment actions, and simulates routing mutations prior to execution. |
| **`ApprovalService`** | Sole human-approval authority. | Enforces mandatory human approval gates for critical stages (e.g., production promotions $\ge 50\%$). Progressive delivery cannot bypass approval gates. |
| **`ExecutionController`** | **Sole governed infrastructure actuator.** | **Every** progressive delivery infrastructure change (deploying canary, modifying routing weights, promoting primary, tearing down canary) **must** dispatch through `ExecutionController.execute()`. `canary_controller.py` must never directly call Kubernetes APIs or cloud SDKs. |
| **`RecoveryEvaluator`** | Sole deployment and recovery outcome authority. | Determines whether a canary abort or post-promotion rollback successfully restored workload health. `CanaryEvaluator` evaluates stage health, but `RecoveryEvaluator` decides operational recovery. |
| **`IncidentMemoryStore` (M4.2)** | Authoritative organizational memory. | Persists operational runbooks and completed rollout post-mortems. No parallel memory store is created. |
| **`PredictionAccuracyEvaluator` (M6)** | Sole post-change prediction accuracy authority. | Evaluates pre-change risk prediction accuracy at $T+5\text{m}, T+15\text{m}, T+60\text{m}$ following final rollout completion or abort. |

### 2.2 Execution Path for Progressive Delivery Actions
Progressive rollout steps are modeled as typed, governed actions within the `ActionSchema` contract:
1. `kubernetes.deploy_canary_workload`: Provisions the shadow/canary Deployment (`<workload>-canary`) with matching labels and initial zero or minimal replicas.
2. `kubernetes.configure_traffic_routing`: Directs `TrafficRoutingAdapter` to set traffic distribution weights (e.g., 90% stable, 10% canary) on the verified routing provider.
3. `kubernetes.promote_canary_workload`: Updates the stable primary Deployment to the new container image/spec and waits for rollout readiness.
4. `kubernetes.abort_canary_workload`: Immediately resets routing to 100% stable, scales canary Deployment replicas to 0, and purges canary resources.

`ExecutionController` validates each action against namespace whitelists, cluster constraints, idempotency keys, and active worker leases before delegating execution to the underlying infrastructure driver.

---

## 3. Real and Verifiable Traffic Routing Abstraction

### 3.1 The Fallacy of Replica-Ratio Traffic Splitting
In standard Kubernetes, a `Service` distributes traffic across matching pods using round-robin or random `iptables`/`IPVS` endpoints. While running 1 canary pod and 9 stable pods provides a **10% capacity share**, it **does not guarantee 10% traffic routing**:
- HTTP/2, gRPC, and HTTP keep-alive persistent connections route hundreds of requests over a single TCP stream to whichever pod received the initial connection.
- Client connection pooling and sticky sessions skew traffic dramatically toward or away from canary pods.
- Low-replica workloads (e.g., 2 stable pods) cannot achieve a 10% split via replica ratios (1 canary + 2 stable = 33% traffic).

Therefore, M7 establishes a strict epistemic rule:
> **Replica-ratio weighting is strictly a development and capacity approximation. It must NEVER be presented to operators or audit logs as an exact or guaranteed traffic split percentage.**

### 3.2 Pluggable Routing Capability Model
M7 defines a formal `TrafficRoutingAdapter` abstraction with explicit capability declaration:

```python
class RoutingCapability(str, Enum):
    REAL_WEIGHTED_TRAFFIC_SPLITTING = "real_weighted_traffic_splitting"
    REPLICA_RATIO_APPROXIMATION = "replica_ratio_approximation"
    UNSUPPORTED = "unsupported"

class RoutingVerificationStatus(str, Enum):
    VERIFIED = "verified"
    UNVERIFIED = "unverified"
    DRIFT_DETECTED = "drift_detected"
    FAILED = "failed"

class TrafficRoutingAdapter(ABC):
    """Abstract interface for progressive delivery traffic management."""

    @abstractmethod
    def get_capability(self, cluster: str, namespace: str, workload: str) -> RoutingCapability:
        """Inspect environment and return the supported routing capability."""
        pass

    @abstractmethod
    def validate_preflight(self, context: RolloutContext) -> PreflightValidationResult:
        """Verify prerequisites (e.g., Ingress controller present, CRD installed, Service selector valid)."""
        pass

    @abstractmethod
    def apply_routing(self, context: RolloutContext, target_weight: int) -> RoutingApplyResult:
        """Apply requested routing configuration (0-100%). Dispatched via ExecutionController."""
        pass

    @abstractmethod
    def verify_routing(self, context: RolloutContext, target_weight: int) -> RoutingVerificationResult:
        """Query data plane or ingress resource to confirm requested weight is actively applied."""
        pass

    @abstractmethod
    def teardown_routing(self, context: RolloutContext) -> RoutingTeardownResult:
        """Reset routing to 100% stable and remove canary routing rules."""
        pass
```

### 3.3 Routing Adapters & Cluster Verification
1. **`NginxIngressCanaryAdapter` (Candidate Real Weighted Provider)**:
   - Configures an Ingress resource with annotations:
     - `nginx.ingress.kubernetes.io/canary: "true"`
     - `nginx.ingress.kubernetes.io/canary-weight: "<target_weight>"`
   - **Repository & Cluster Fact:** Read-only inspection of the active Minikube cluster confirms that **0 Ingress resources and 0 IngressClasses exist**. Therefore, NGINX Ingress is documented as an **unverified candidate adapter**. It cannot be assumed active without runtime preflight verification.
2. **`ReplicaRatioApproximationAdapter` (Development & Capacity Approximation Only)**:
   - Adjusts canary and stable replica counts to approximate capacity share (e.g., 1 canary, 3 stable for target 25%).
   - Explicitly records `capability = REPLICA_RATIO_APPROXIMATION` in all rollout state records, API responses, and UI elements.
   - Disallowed in environments where policy mandates `REAL_WEIGHTED_TRAFFIC_SPLITTING`.
3. **`UnsupportedRoutingAdapter` (Fail-Closed Default)**:
   - Returned when no compatible routing mechanism is discovered.
   - If a requested rollout specifies a traffic split that the cluster cannot provide, the system **refuses to start the rollout**, transitioning to `FAILED_PREFLIGHT_ROUTING_UNSUPPORTED`.

### 3.4 Preflight, Post-Apply Verification & Reconciliation
- **Preflight Check:** Before any canary pod is scheduled, `validate_preflight()` verifies:
  - The routing controller/IngressClass exists and is healthy.
  - The primary workload has a functioning `Service` and existing routing ingress.
  - The target percentage is valid ($0 \le W \le 100$).
- **Post-Apply Verification:** After applying a weight change:
  - The adapter inspects the live resource (e.g., reads back Ingress annotations or queries ingress controller endpoints).
  - Telemetry probes verify that canary endpoints are receiving non-zero HTTP requests before dwell observation starts.
- **Reconciliation & Worker Crash Recovery:**
  - If a worker crashes midway through routing mutation, the surviving worker reads the persisted `canary_rollouts` record.
  - If state is `ROUTING_CONFIGURING`, the worker executes `verify_routing()`. If the live cluster state diverges from the desired stage weight, the worker dispatches a reconciling `configure_traffic_routing` action through `ExecutionController`.

---

## 4. Deterministic Stage Evaluation Contract

Stage health evaluation is strictly rule-based, deterministic, and auditable. AI or statistical black-box models are **forbidden** from making promotion or abort decisions.

### 4.1 Evaluation Inputs
Every stage evaluation cycle requires:
1. **Telemetry Freshness:** Metric timestamps must be within the freshness window:
   $$t_{now} - t_{metric} \le \tau_{fresh} \quad (\text{default: } 60\text{ seconds})$$
   If $t_{now} - t_{metric} > \tau_{fresh}$, metrics are marked `STALE`.
2. **Sample Sufficiency:** Minimum valid telemetry samples collected during the observation window:
   $$N_{samples} \ge N_{min} \quad (\text{default: } 10\text{ samples for Dev/Staging, } 30\text{ for Prod})$$
3. **Comparability:** Stable baseline and canary metrics must span the identical time interval, originate from the same cluster/namespace, and reflect live traffic flow.
4. **Workload Health Evidence:** Live pod phase, container restart counts, readiness probe status, and `CrashLoopBackOff` events.

### 4.2 Metric Differentials & Mathematical Formulations
Stage evaluation explicitly differentiates between **percentage points** (absolute arithmetic difference) and **relative percentage changes**:

#### 1. Error Rate Difference ($\Delta_{err}$ — Percentage Points)
$$\Delta_{err} = \text{Err}_{canary} - \text{Err}_{baseline} = \left(\frac{5xx_{canary}}{\text{Req}_{canary}} \times 100\right) - \left(\frac{5xx_{baseline}}{\text{Req}_{baseline}} \times 100\right)$$
- *Example:* If baseline error rate is $0.2\%$ and canary error rate is $1.5\%$, $\Delta_{err} = +1.3\text{ percentage points (pp)}$.

#### 2. p95 Latency Degradation ($\Delta_{lat}$ — Relative Percentage)
$$\Delta_{lat} = \frac{\text{p95}_{canary} - \text{p95}_{baseline}}{\text{p95}_{baseline}} \times 100\%$$
- *Example:* If baseline p95 latency is $100\text{ms}$ and canary p95 latency is $130\text{ms}$, $\Delta_{lat} = \frac{130 - 100}{100} \times 100\% = +30.0\%$.

#### 3. Workload Health Degradation
$$\text{CrashLoops}_{canary} = \sum \text{PodCrashLoopEvents}_{canary} > 0$$
$$\Delta_{\text{restarts}} = \text{Restarts}_{canary} - \text{Restarts}_{baseline} > 0$$

### 4.3 Proposed Default Thresholds & Policy Configuration
The following default thresholds are proposed, subject to explicit governed policy configuration (`RolloutPolicyConfig`):
- **Error Rate Breach:** $\Delta_{err} > 1.0\text{ pp}$.
- **Latency Breach:** $\Delta_{lat} > 25.0\%$.
- **Workload Failure:** Any canary pod entering `CrashLoopBackOff`, `OOMKilled`, or failing readiness probes after initial startup.

### 4.4 Filtering Transient Spikes vs. Sustained Breaches
To prevent a single noisy telemetry scrape from triggering an unnecessary abort while ensuring prompt reaction to catastrophic failures:
- **Instant Abort Conditions (Severe Failure):**
  - Canary pod `CrashLoopBackOff` or `OOMKilled`.
  - Massive error rate surge: $\Delta_{err} \ge 5.0\text{ pp}$ on any single scrape with $N \ge 20$ requests.
- **Sustained Breach Conditions (Performance Degradation):**
  - Requires $K$ consecutive breached evaluation cycles out of $M$ samples (default: $K=3$ consecutive cycles of $15\text{s}$ interval).
  - A single transient spike ($K=1$) transitions evaluation to `PAUSE_COLLECT_MORE`, resetting dwell timer backoff, but does not abort immediately.
  - If the metric recovers below threshold on subsequent cycles, rollout returns to `STAGE_OBSERVING`.

### 4.5 Stage Decision Contract
The `CanaryEvaluator` produces exactly one of five deterministic decisions:

```python
class StageDecision(str, Enum):
    SAFE_TO_PROGRESS = "safe_to_progress"
    PAUSE_COLLECT_MORE = "pause_collect_more"
    REQUIRE_SUPERVISION = "require_supervision"
    ABORT_AND_RECOVER = "abort_and_recover"
    INCONCLUSIVE = "inconclusive"
```

1. **`SAFE_TO_PROGRESS`**:
   - Dwell window elapsed ($t \ge t_{dwell}$).
   - Sample sufficiency met ($N \ge N_{min}$).
   - Telemetry fresh ($t_{now} - t \le \tau_{fresh}$) and comparable.
   - All metric differentials strictly below thresholds ($\Delta_{err} \le 1.0\text{ pp}$, $\Delta_{lat} \le 25\%$).
   - Zero container crashloops or restarts.
   - Routing verification active and confirmed.
2. **`PAUSE_COLLECT_MORE`**:
   - Dwell window in progress, OR transient spike detected awaiting multi-sample confirmation, OR sample count approaching $N_{min}$.
3. **`REQUIRE_SUPERVISION`**:
   - Stage reached a configured human approval gate (e.g., production $\ge 50\%$).
   - Or maximum observation window reached ($2 \times t_{dwell}$) without sufficient traffic.
4. **`ABORT_AND_RECOVER`**:
   - Sustained threshold breach ($K \ge 3$), OR instant severe failure (crashloop, OOM, $\Delta_{err} \ge 5.0\text{ pp}$).
   - Dispatches governed canary abort through `ExecutionController`.
5. **`INCONCLUSIVE`**:
   - Telemetry missing, Prometheus/Kubernetes API unreachable, metrics `STALE`, or baseline and canary traffic incomparable.

### 4.6 Epistemic Invariants
- **`UNKNOWN != SAFE`**: The absence of telemetry data or monitoring failure must **never** be interpreted as healthy.
- **`STALE != FRESH`**: Outdated metrics can never satisfy stage completion criteria.
- **`TIMER_EXPIRY != SAFE`**: Timer expiration alone **never** authorizes stage progression. Progression strictly mandates verified positive evidence.

---

## 5. Stage Progression and Dwell Semantics

### 5.1 Rollout Stages
The standard governed progressive delivery pipeline follows four distinct stages:
1. **Stage 1 (10% Target):** Initial smoke canary. Validates container startup, database schema compatibility, and basic request handling.
2. **Stage 2 (25% Target):** Expanded canary. Validates concurrency stability and preliminary latency distributions.
3. **Stage 3 (50% Target):** Half-traffic parity. Validates workload stability under heavy production load. (Mandatory human gate in production).
4. **Stage 4 (100% Full Promotion):** Updating the primary Deployment spec to the new image, waiting for rolling update completion, and safely decommissioning the canary deployment and routing rules.

### 5.2 Configurable Dwell Windows
Observation dwell windows define the **minimum observation time** before stage progression can be evaluated:
- **Development:** $180\text{ seconds}$ (3 minutes).
- **Staging:** $180\text{ seconds}$ (3 minutes).
- **Production:** $600\text{ seconds}$ (10 minutes).
- Windows are configurable per tenant and workload via `RolloutPolicyConfig`.

### 5.3 Progression Precondition Checklist
A stage **cannot advance** unless all seven preconditions evaluate to `TRUE`:
- [ ] 1. Minimum dwell window timer elapsed ($t_{elapsed} \ge t_{dwell}$).
- [ ] 2. Sample count threshold satisfied ($N_{samples} \ge N_{min}$).
- [ ] 3. Telemetry confirmed `FRESH` ($t_{now} - t_{metric} \le 60\text{s}$).
- [ ] 4. Telemetry confirmed `COMPARABLE` between baseline and canary.
- [ ] 5. Routing verification confirmed active on data plane (`status == VERIFIED`).
- [ ] 6. Telemetry evaluation returned `SAFE_TO_PROGRESS`.
- [ ] 7. All required governance approvals granted by `ApprovalService`.

### 5.4 Low-Traffic & Insufficient Evidence Handling
In environments or services with low request rates:
- If $t_{elapsed} \ge t_{dwell}$ but $N_{samples} < N_{min}$, the rollout **does not advance**.
- It enters `PAUSED_COLLECTING` state and extends the observation window by $1 \times t_{dwell}$.
- If after $2 \times t_{dwell}$ samples remain insufficient ($N < N_{min}$), the rollout transitions to `AWAITING_SUPERVISION`.
- The system alerts the SRE operator: *"Insufficient live traffic to verify canary health ($N=4$ requests, required $N_{min}=30$). Human authorization required to proceed or abort."*
- **Under no circumstances does the rollout silently advance on an expired timer.**

---

## 6. Durable Rollout State Model & Governed Recovery

### 6.1 Rollout Lifecycle State Machine

The reconciled progressive delivery state machine defines **18 distinct states** organized into 7 operational phases, resolving the historical draft inconsistency between claimed and listed counts:
1. **Initial (1):** `CREATED`
2. **Pre-Deployment (2):** `PREFLIGHT_VALIDATING`, `AWAITING_APPROVAL`
3. **Infrastructure & Routing (3):** `CANARY_DEPLOYING`, `ROUTING_CONFIGURING`, `ROUTING_VERIFYING`
4. **Observation & Evaluation (4):** `STAGE_OBSERVING`, `STAGE_EVALUATING`, `PAUSED_COLLECTING`, `AWAITING_SUPERVISION`
5. **Progression & Promotion (2):** `ELIGIBLE_PROGRESSION`, `PROMOTING`
6. **Abort & Governed Recovery (2):** `ABORT_INITIATED`, `RECOVERING`
7. **Terminal Outcomes (4):** `COMPLETED`, `ABORTED`, `FAILED_PREFLIGHT`, `FAILED_INTERVENTION_REQUIRED`

Every state serves a necessary, non-redundant purpose in the crash-recovery lease loop.

```mermaid
stateDiagram-v2
    [*] --> CREATED
    CREATED --> PREFLIGHT_VALIDATING
    PREFLIGHT_VALIDATING --> FAILED_PREFLIGHT : Validation Failed
    PREFLIGHT_VALIDATING --> AWAITING_APPROVAL : High Risk / Prod Gate
    PREFLIGHT_VALIDATING --> CANARY_DEPLOYING : Preflight Passed / Approved
    AWAITING_APPROVAL --> CANARY_DEPLOYING : Human Approved
    AWAITING_APPROVAL --> ABORTED : Rejected

    CANARY_DEPLOYING --> ROUTING_CONFIGURING : Canary Pods Ready
    CANARY_DEPLOYING --> ABORT_INITIATED : Pod Startup Failed
    
    ROUTING_CONFIGURING --> ROUTING_VERIFYING
    ROUTING_VERIFYING --> STAGE_OBSERVING : Routing Verified
    ROUTING_VERIFYING --> ABORT_INITIATED : Routing Verification Failed

    STAGE_OBSERVING --> STAGE_EVALUATING : Dwell Interval Tick
    STAGE_EVALUATING --> STAGE_OBSERVING : In Progress / Healthy
    STAGE_EVALUATING --> PAUSED_COLLECTING : Transient Spike / Low Samples
    STAGE_EVALUATING --> AWAITING_SUPERVISION : Low Traffic Timeout / Gate
    STAGE_EVALUATING --> ELIGIBLE_PROGRESSION : All Criteria Passed
    STAGE_EVALUATING --> ABORT_INITIATED : Threshold Breached / CrashLoop

    PAUSED_COLLECTING --> STAGE_OBSERVING : Recovered
    PAUSED_COLLECTING --> ABORT_INITIATED : Sustained Breach
    AWAITING_SUPERVISION --> ELIGIBLE_PROGRESSION : Operator Overrode
    AWAITING_SUPERVISION --> ABORT_INITIATED : Operator Aborted

    ELIGIBLE_PROGRESSION --> ROUTING_CONFIGURING : Next Stage (25%, 50%)
    ELIGIBLE_PROGRESSION --> PROMOTING : Final Stage (100%)
    
    PROMOTING --> COMPLETED : Primary Updated & Canary Pruned
    PROMOTING --> ABORT_INITIATED : Promotion Rollout Failed

    ABORT_INITIATED --> RECOVERING : Routing Reset & Canary Scale 0
    RECOVERING --> ABORTED : RecoveryEvaluator Confirms Baseline Healthy
    RECOVERING --> FAILED_INTERVENTION_REQUIRED : RecoveryEvaluator Failed

    FAILED_PREFLIGHT --> [*]
    COMPLETED --> [*]
    ABORTED --> [*]
    FAILED_INTERVENTION_REQUIRED --> [*]
```

### 6.2 State Transition Guards & Illegal Transitions
Every state transition is guarded by explicit precondition checks:

| Source State | Target State | Required Transition Guard | Illegal Transitions |
| :--- | :--- | :--- | :--- |
| `CREATED` | `PREFLIGHT_VALIDATING` | Valid `tenant_id`, workload exists in inventory, cluster client healthy. | Any direct jump to `CANARY_DEPLOYING` or `COMPLETED`. |
| `PREFLIGHT_VALIDATING` | `CANARY_DEPLOYING` | `validate_preflight() == SUCCESS`, `RiskEngine` assessment complete, required approvals present. | Direct transition without preflight. |
| `STAGE_OBSERVING` | `ELIGIBLE_PROGRESSION` | $t \ge t_{dwell}$, $N \ge N_{min}$, $\Delta_{err} \le 1.0\text{ pp}$, $\Delta_{lat} \le 25\%$, no crashloops. | Advancing while metrics are `STALE`, `UNKNOWN`, or $N < N_{min}$. |
| `STAGE_EVALUATING` | `ABORT_INITIATED` | Sustained breach ($K \ge 3$) OR instant severe failure OR operator manual abort. | Moving to `COMPLETED` when breached. |
| `ABORT_INITIATED` | `RECOVERING` | Governed abort action dispatched through `ExecutionController`. | Jumping directly to `ABORTED` before verification. |
| `RECOVERING` | `ABORTED` | `RecoveryEvaluator.verify()` confirms 100% traffic on baseline, 0 canary pods, baseline healthy. | Marking aborted while traffic is still routed to degraded canary. |
| `RECOVERING` | `FAILED_INTERVENTION_REQUIRED` | `RecoveryEvaluator.verify()` reports baseline degradation or routing reset failure. | Any automatic retry without alerting operator. |

### 6.3 Worker Restart, Duplicate Delivery & Lease Management
Rollout orchestration executes as durable background jobs using `PostgresOperationalWorkQueue`:
- **Worker Leases:** Every stage evaluation tick acquires a lease with a 60-second heartbeat. If a worker crashes, the lease expires and a peer worker resumes from the persisted database state.
- **Idempotency Tokens:** Every action request dispatched to `ExecutionController` includes a deterministic `idempotency_key` (e.g., `canary-<rollout_id>-stage-<stage_num>-route-<weight>`). Duplicate queue deliveries cannot cause duplicate infrastructure mutations.
- **Partial Infrastructure Mutation Handling:**
  - If a worker crashes while applying routing, the resuming worker reads the live cluster state.
  - If the canary deployment exists but routing was not applied, it reconciles by verifying the canary pod readiness before re-attempting routing.
  - If routing is partially configured (e.g., Ingress updated but canary pod failed), the worker initiates governed abort.

### 6.4 The Governed Recovery Sequence (Why Scaling to 0 Is Not Enough)
Assuming that "scaling canary replicas to 0 is an instant zero-impact rollback" is an **operational anti-pattern**:
- If traffic routing rules still direct 10% of traffic to the canary service, scaling the canary pods to 0 causes the ingress controller to return **HTTP 502 Bad Gateway** or blackhole 10% of user traffic!
- Therefore, M7 defines a strict, 5-step **Governed Recovery Sequence**:
  1. **Step 1 (Routing Teardown):** Dispatch `configure_traffic_routing(weight=0)` via `ExecutionController` to return 100% of traffic to the stable baseline immediately.
  2. **Step 2 (Routing Verification):** Verify that the Ingress/routing configuration is active and zero requests are reaching canary endpoints.
  3. **Step 3 (Workload Teardown):** Scale canary Deployment replicas to 0, and subsequently delete canary pods and services.
  4. **Step 4 (Baseline Verification):** Invoke `RecoveryEvaluator.evaluate()` to independently verify that the baseline Deployment is healthy, ready replicas equal desired replicas, and error rates are nominal.
  5. **Step 5 (Audit & Memory):** Transition state to `ABORTED`, log full telemetry evidence to `PostgresOperationalEventRepository`, and index the recovery in `IncidentMemoryStore`.
  - If Step 4 fails (the stable baseline itself was corrupted), the rollout transitions to `FAILED_INTERVENTION_REQUIRED` and immediately pages human SRE on-call.

### 6.5 Explicit System Guarantees vs. Non-Guarantees
To prevent unsupported claims, M7 formally specifies what is guaranteed, conditional, and unguaranteed:
- **Strictly Guaranteed:**
  - Infrastructure mutations occur exclusively through `ExecutionController`.
  - Zero bypass of human approval gates.
  - Fail-closed behavior on missing or stale telemetry (`UNKNOWN != SAFE`).
  - Idempotent action execution with lease-backed crash recovery.
- **Conditional Guarantees:**
  - *True weighted traffic splitting:* Guaranteed **only** when a validated real routing provider (e.g., NGINX Ingress) is present and verified. If only replica-ratio approximation is available, capacity sharing is provided, not exact traffic splitting.
  - *Zero blast radius:* Conditioned on client behavior; clients using long-lived HTTP/2 streams without connection rebalancing may experience disproportionate canary exposure.
- **Explicitly Non-Guaranteed:**
  - The system **cannot guarantee zero downtime** if underlying cluster nodes crash, external cloud dependencies fail, DNS fails, or the baseline deployment itself suffers pre-existing degradation.

---

## 7. M6 Continuous Learning & M4.2 Memory Integration

M7 does **not** create a competing learning, calibration, or memory engine. It strictly feeds completed outcomes into the authoritative M6 and M4.2 pipelines.

```text
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                       M7 PROGRESSIVE EXECUTION                                         │
│   CanaryRollout (Stages: 10% → 25% → 50% → 100% or Abort)                                              │
│   - Runtime Stage Telemetry: Evaluates comparative differentials during the change.                    │
│   - Outcome: ExecutionResult (SUCCESS, ABORTED, FAILED)                                                │
└───────────────────────────────────────────┬────────────────────────────────────────────────────────────┘
                                            │ Feeds into
                                            ▼
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                              M6 POST-CHANGE VERIFICATION & ACCURACY (SOLE AUTH)                        │
│   Schedules Verification Horizons: T+5m, T+15m, T+60m                                                  │
│   PredictionAccuracyEvaluator:                                                                         │
│   - Compares PreChangeAssessment (M5.5) with actual post-change outcomes                               │
│   - Computes multi-dimensional accuracy: Provenance, Blast Radius, Dependency Health, Workload Stability│
│   CalibrationDriftAnalyzer:                                                                            │
│   - Tracks Brier score and calibration drift across rolling historical windows                         │
└───────────────────────────────────────────┬────────────────────────────────────────────────────────────┘
                                            │ Persists into
                                            ▼
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                M4.2 ORGANIZATIONAL MEMORY (SOLE PATH)                                  │
│   PostgresIncidentMemoryStore / PostgresOperationalEventRepository                                     │
│   - Indexes rollout outcomes and telemetry signatures for future similarity retrieval                 │
└────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

### 7.1 Distinguishing Operational Evaluation from Learning
M7 enforces clear boundaries between rollout-stage evaluation and post-change learning:
1. **Stage-Time Operational Evaluation (M7 Runtime):**
   - High-frequency, real-time comparison (every 15–30s) during the rollout execution.
   - Purpose: Determine whether to proceed to the next stage or trigger immediate abort.
2. **Deployment & Recovery Outcome (M1/M7 Actuator):**
   - Final status of the execution task: `COMPLETED`, `ABORTED`, or `FAILED`.
3. **Post-Change Verification (M6 Horizons):**
   - Scheduled durable verification at $T+5\text{m}, T+15\text{m}, T+60\text{m}$ after the final outcome.
   - Purpose: Verify long-term workload stability, absence of delayed memory leaks, and dependency health.
4. **Prediction Accuracy & Calibration (M6 Learning Authority):**
   - Evaluates whether the pre-change risk forecast accurately predicted the deployment outcome.
   - **Epistemic Invariant:** A successfully completed rollout **does not automatically mean** the pre-change forecast was accurate (e.g., if forecast predicted high risk due to dependency failure, but dependencies were never exercised). Conversely, an aborted rollout **does not automatically mean** every prediction dimension was inaccurate.
5. **Organizational Memory (M4.2 Path):**
   - Indexes verified rollout metrics and abort patterns into `IncidentMemoryStore` to enrich future change simulations.

---

## 8. API Security, Governance & Schema Contract

### 8.1 API Endpoints Specification
All progressive delivery endpoints reside under `/api/v1/canary` and require authentication and tenant context:

| Method | Endpoint Path | Description | Access / Governance |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/v1/canary/rollouts` | Create and request progressive rollout for a workload. | Authenticated SRE; requires valid `task_id` and pre-change assessment. |
| `GET` | `/api/v1/canary/rollouts` | List paginated rollouts for authenticated tenant. | Authenticated tenant; bounded pagination (`limit` $\le 50$, `cursor`). |
| `GET` | `/api/v1/canary/rollouts/{rollout_id}` | Retrieve full rollout state, stages, and comparative metrics. | Tenant isolation: returns `404 Not Found` if cross-tenant. |
| `POST` | `/api/v1/canary/rollouts/{rollout_id}/promote` | Request stage promotion (manual override or approved gate). | Requires `SRE_OPERATOR` role; verified via `ApprovalService`. |
| `POST` | `/api/v1/canary/rollouts/{rollout_id}/pause` | Pause rollout observation and halt auto-progression. | Requires `SRE_OPERATOR` role; sets state to `PAUSED_COLLECTING`. |
| `POST` | `/api/v1/canary/rollouts/{rollout_id}/abort` | Request immediate governed canary abort and recovery. | Requires `SRE_OPERATOR` role; dispatches via `ExecutionController`. |

### 8.2 Security, Tenant Isolation & Governance Boundaries
- **Authentication:** All requests must include a valid Bearer token (JWT / API Key) validated by FastAPI security dependencies.
- **Tenant Isolation:**
  - `tenant_id` is extracted strictly from the authenticated token context.
  - All database queries and queue messages filter by `tenant_id`.
  - Cross-tenant requests return **`404 Not Found`** rather than `403 Forbidden` to prevent leaking the existence of other tenants' rollout IDs.
- **Idempotency:** `POST` mutations require an `Idempotency-Key` header. Duplicate submissions within 24 hours return the cached execution result.
- **Bounded Pagination:** `GET /api/v1/canary/rollouts` enforces `limit = min(limit, 50)` to prevent memory exhaustion.
- **Input Validation:** All payloads are validated using strict Pydantic schemas rejecting extraneous fields.
- **Audit Trails:** Every operator action (`promote`, `pause`, `abort`) creates an immutable audit record containing `operator_id`, `timestamp`, `reason`, `requested_weight`, and `verified_weight`.

---

## 9. SRE Canary Mission Control UI Architecture

### 9.1 Live Mission Control Cockpit (`web/index.html`)
The Mission Control web console provides an enterprise-grade cockpit for real-time progressive delivery observability:

```text
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│  DEVOPS JARVIS  ::  SRE CANARY MISSION CONTROL  [checkout-service]                                     │
├────────────────────────────────────────────────────────────────────────────────────────────────────────┤
│  ROLLOUT: ro-9821-prod    ENV: production    STATE: STAGE_OBSERVING    ROUTING: NGINX Ingress (VERIFIED)│
│                                                                                                        │
│  STAGE PROGRESSION                                                                                     │
│  [ Stage 1: 10% ] ──► [ Stage 2: 25% (ACTIVE) ] ──► [ Stage 3: 50% (GATED) ] ──► [ Stage 4: 100% ]     │
│       COMPLETED              DWELL: 04:12 / 10:00           PENDING APPROVAL            PENDING         │
├────────────────────────────────────────────────────────────────────────────────────────────────────────┤
│  TRAFFIC ALLOCATION                                                                                    │
│  Requested: 25.0%   |   Verified Data Plane: 25.0%   |   Provider: NginxIngressCanaryAdapter           │
│  [████████████████████████████████████████████░░░░░░░░░░░░░░] Stable: 75% | Canary: 25%               │
├────────────────────────────────────────────────────┬───────────────────────────────────────────────────┤
│  CANARY TELEMETRY COMPARISON                       │  BASELINE (STABLE v1.4.2)                         │
│  Metric Freshness: 12s ago [FRESH]                 │  Metric Freshness: 12s ago [FRESH]                │
│  Sample Count: 142 requests (Min: 30) [SUFFICIENT] │  Sample Count: 428 requests                       │
│                                                    │                                                   │
│  • Error Rate (5xx): 0.14%                         │  • Error Rate (5xx): 0.12%                        │
│    Differential: +0.02 pp (Threshold: 1.00 pp) [OK]│                                                   │
│  • Latency (p95): 88 ms                            │  • Latency (p95): 84 ms                           │
│    Differential: +4.7% (Threshold: 25.0%)      [OK]│                                                   │
│  • Workload Health: 0 restarts, 0 crashloops   [OK]│  • Workload Health: 0 restarts, 0 crashloops   [OK]│
├────────────────────────────────────────────────────┴───────────────────────────────────────────────────┤
│  GOVERNED OPERATOR ACTIONS                                                                             │
│  [ PROMOTE TO 50% ]          [ PAUSE OBSERVATION ]          [ ⚠ INSTANT GOVERNED ABORT ]                │
└────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

### 9.2 Epistemic UI Badges & Transparency
The UI must transparently communicate data veracity to operators:
- **`LIVE_VERIFIED` (Green):** Telemetry is fresh ($< 60\text{s}$), sample count exceeds $N_{min}$, and routing is verified on the data plane.
- **`CAPACITY_APPROXIMATION` (Amber):** Routing uses replica ratios. The UI explicitly states: *"Traffic split is a capacity approximation, not exact traffic weighting."*
- **`STALE_TELEMETRY` (Amber Warning):** Telemetry is older than 60 seconds; auto-progression is locked.
- **`INCONCLUSIVE` (Red Warning):** Telemetry is missing or sample count is insufficient; manual operator inspection required.
- **`UNVERIFIED_ROUTING` (Red Alert):** Requested routing configuration could not be verified on the cluster.

### 9.3 Demotion of Static Mock Prototype Tabs
The existing web console (`web/index.html`) currently contains 17 navigation tabs, including 7 early static/mock prototype tabs (`pipelines`, `containers`, `logs`, `monitoring`, `automation`, `security`, `integrations`).
- **Architectural Decision:** To eliminate operator confusion and present an audit-grade interface, these 7 static prototype tabs are moved into a collapsible **"Reference Models / Prototypes"** section in the navigation menu.
- The primary navigation is reserved exclusively for live, verified SRE operational modules:
  - `Overview`
  - `Tasks & Executions`
  - `Topology & Dependencies`
  - `Telemetry & Health`
  - `Incidents & RCA`
  - `Prediction Accuracy (M6)`
  - `Canary Mission Control (M7)`

---

## 10. Failure Modes, Detection & Governed Mitigations

The following matrix defines the exhaustive failure modes, detection criteria, safe states, and mitigation paths for M7:

| # | Failure Mode | Detection Mechanism | Safe System State | Permitted Action | Recovery Behavior | Human Intervention Required? |
| :- | :--- | :--- | :--- | :--- | :--- | :- |
| **1** | **Unsupported Traffic Routing** | `TrafficRoutingAdapter.get_capability()` returns `UNSUPPORTED`. | `FAILED_PREFLIGHT` | Reject rollout creation. | No cluster changes; report unsupported routing capability. | Yes (operator must configure supported router). |
| **2** | **Routing Verification Failure** | `verify_routing()` fails to confirm applied weight within 30s. | `ABORT_INITIATED` | Initiate governed recovery. | Reset routing to 100% stable; scale canary to 0. | No (automated abort). |
| **3** | **Insufficient Live Traffic** | $t \ge t_{dwell}$ but sample count $N < N_{min}$. | `PAUSED_COLLECTING` | Extend dwell window by $1 \times t_{dwell}$. | If still insufficient after $2 \times t_{dwell}$, transition to `AWAITING_SUPERVISION`. | Yes (if dwell timeout reached). |
| **4** | **Stale or Missing Metrics** | Telemetry timestamp $> 60\text{s}$ old or query returns `None`. | `AWAITING_SUPERVISION` | Halt progression; lock dwell timer. | Never auto-advance. Retry scrapes up to 3 times before alerting. | Yes (if telemetry remains down). |
| **5** | **Baseline/Canary Incompatibility** | Baseline workload deleted, unready, or has zero requests. | `ABORT_INITIATED` | Abort rollout; protect cluster. | Scale canary to 0; alert operator of corrupt baseline. | Yes. |
| **6** | **Sustained Threshold Breach** | $\Delta_{err} > 1.0\text{ pp}$ or $\Delta_{lat} > 25\%$ for $K \ge 3$ cycles. | `ABORT_INITIATED` | Trigger governed abort. | Execute 5-step recovery sequence; verify baseline with `RecoveryEvaluator`. | No (automated safe abort). |
| **7** | **Transient Metric Spike** | Single cycle threshold breach ($K=1$) during observation. | `PAUSED_COLLECTING` | Pause dwell timer; take next sample in 15s. | If recovered on next cycle, return to `STAGE_OBSERVING`. | No. |
| **8** | **Canary Workload Failure** | Canary pod `CrashLoopBackOff`, `OOMKilled`, or readiness failure. | `ABORT_INITIATED` | Instant governed abort. | Reset routing immediately; terminate failed pods. | No (automated safe abort). |
| **9** | **Worker Crash / Lease Expiry** | Work queue lease expires without heartbeat update. | `STAGE_OBSERVING` (Persisted) | Peer worker re-acquires lease. | Read persisted DB state; reconcile live cluster state; resume dwell. | No. |
| **10** | **Duplicate Event / Request** | Work queue delivers duplicate task; API receives repeated call. | Existing active state | Idempotency guard drops duplicate. | Return existing task status using cached `idempotency_key`. | No. |
| **11** | **Partial Routing Mutation** | Worker crashes after canary deploy but before routing apply. | `ROUTING_CONFIGURING` | Reconciling worker detects drift. | If canary is healthy, apply routing; if canary failed, abort. | No. |
| **12** | **Promotion Failure** | Updating primary Deployment to new image fails or times out. | `ABORT_INITIATED` | Roll back primary Deployment. | Roll back primary via `ExecutionController`; verify health via `RecoveryEvaluator`. | Yes (if primary fails rollback). |
| **13** | **Recovery Failure** | Baseline Deployment fails health check after canary teardown. | `FAILED_INTERVENTION_REQUIRED` | Lock all task mutations. | Freeze cluster namespace; dispatch urgent high-priority on-call alert. | **YES (URGENT P1 INCIDENT).** |
| **14** | **Missing Authorization / Approval** | Stage promotion attempted without required approval token. | `AWAITING_APPROVAL` | Block progression. | Log governance violation attempt; await valid approval. | Yes. |

---

## 11. Behavioral Acceptance Criteria

Milestone 7 acceptance is evaluated based on **verifiable behavioral contracts**, not arbitrary test counts:

### 11.1 Behavioral Contract 1: Routing Fidelity & Verification
- **AC-1.1:** The system must validate routing capabilities during preflight. If the cluster lacks a verified routing provider and policy forbids approximations, the rollout must fail preflight without scheduling pods.
- **AC-1.2:** When using replica-ratio approximations, the system must label the traffic distribution as `CAPACITY_APPROXIMATION` in all API responses and UI elements. It must never claim an exact percentage split.
- **AC-1.3:** Following every routing modification, the system must actively verify that the configuration was applied before starting the dwell observation timer.

### 11.2 Behavioral Contract 2: Actuator Singularity
- **AC-2.1:** Every progressive rollout action (`deploy_canary`, `configure_routing`, `promote_canary`, `abort_canary`) must execute through `ExecutionController.execute()`.
- **AC-2.2:** `canary_controller.py` must have zero direct calls to Kubernetes client libraries or cloud SDKs.
- **AC-2.3:** Bypassing `ExecutionController` validation (whitelists, leases, idempotency) must result in immediate architectural rejection.

### 11.3 Behavioral Contract 3: Deterministic Stage Decisions
- **AC-3.1:** A canary pod entering `CrashLoopBackOff` or `OOMKilled` must trigger an immediate transition to `ABORT_INITIATED` within 1 evaluation cycle.
- **AC-3.2:** A sustained error rate differential $\Delta_{err} > 1.0\text{ pp}$ across $K=3$ consecutive cycles must trigger automated abort.
- **AC-3.3:** A transient spike ($K=1$) must pause dwell progress without triggering an immediate abort.
- **AC-3.4:** Missing, unknown, or stale telemetry must yield `INCONCLUSIVE` or `AWAITING_SUPERVISION`. It must **never** evaluate to `SAFE_TO_PROGRESS`.
- **AC-3.5:** An expired dwell timer with sample count $N < N_{min}$ must never advance the rollout stage.

### 11.4 Behavioral Contract 4: Governed Recovery & Post-Change Learning
- **AC-4.1:** Aborting a canary rollout must execute the 5-step recovery sequence: route teardown $\to$ route verification $\to$ canary teardown $\to$ baseline verification via `RecoveryEvaluator` $\to$ audit logging.
- **AC-4.2:** Completed rollouts (whether promoted or aborted) must trigger the existing M6 post-change verification lifecycle at $T+5\text{m}, T+15\text{m}, T+60\text{m}$ through `PredictionAccuracyEvaluator`.
- **AC-4.3:** M7 must not introduce any parallel learning or memory repositories.

### 11.5 Behavioral Contract 5: API Security & Console UX
- **AC-5.1:** Cross-tenant API access attempts must return HTTP `404 Not Found`.
- **AC-5.2:** All operator mutations (`promote`, `pause`, `abort`) must require verified authentication and create immutable audit logs.
- **AC-5.3:** The Mission Control UI must display live telemetry freshness badges and distinguish verified data plane splits from capacity approximations.
- **AC-5.4:** The 7 static mock tabs in `web/index.html` must be placed in a collapsible "Reference Models" submenu, leaving the primary navigation focused on live SRE modules.

---

## 12. Unresolved Decisions & Implementation Prerequisites

Before M7 implementation can begin, the following prerequisites and technical decisions must be resolved and approved:

1. **Routing Provider Selection for Local Development:**
   - *Fact:* Minikube currently has 0 Ingresses and 0 IngressClasses.
   - *Decision:* Should the local development environment enable the Minikube Ingress addon (`minikube addons enable ingress`) to test `NginxIngressCanaryAdapter`, or should the initial phase test `ReplicaRatioApproximationAdapter` with explicit approximation semantics?
2. **Telemetry Provider for Local Testing:**
   - *Fact:* Prometheus is not currently running as an in-cluster pod on Minikube (verified: 16 pods total).
   - *Decision:* Define whether the local test harness will deploy a lightweight Prometheus fixture or use a mocked in-memory telemetry provider during automated test runs.
3. **Approval Policy Configuration Schema:**
   - *Decision:* Define whether stage promotion approval policies (e.g., "require approval for stage $\ge 50\%$ in prod") are declared as OPA Rego policies or within `RolloutPolicyConfig` database records.

---

## 13. Phased Implementation Roadmap & Status

- **Phase 1: Domain Models, Routing Abstraction Contracts, State Machine & Persistence Schema** — **COMPLETED & VERIFIED**
  - Implemented `src/jarvis/domain/canary.py`, `src/jarvis/canary/state_machine.py`, `src/jarvis/canary/policy.py`, `src/jarvis/canary/repository.py`.
  - Added Alembic migration `b4c5d6e7f8a9_create_m7_progressive_rollout_tables.py` (parent: `f4a5b6c7d8e9`).
  - Implemented 28 focused unit/integration tests verifying domain invariants, 18-state transitions, multi-tenancy, idempotency, and migration reversibility.
- **Phase 2: Actuator Actions, Routing Abstraction & Deterministic Comparative Telemetry** — **COMPLETED & VERIFIED**
  - Implemented 4 typed progressive delivery actions in `src/jarvis/domain/actions.py`, `src/jarvis/domain/task.py`, and `src/jarvis/domain/execution.py` (`DEPLOY_CANARY_WORKLOAD`, `CONFIGURE_TRAFFIC_ROUTING`, `PROMOTE_CANARY_WORKLOAD`, `ABORT_CANARY_WORKLOAD`).
  - Extended `ExecutionController` validation to enforce whitelists, tenant isolation, and security boundaries while preserving it as the sole governed actuator without creating parallel actuators.
  - Implemented pluggable `TrafficRoutingAdapter` in `src/jarvis/canary/routing.py` (`NginxIngressCanaryAdapter`, `ReplicaRatioApproximationAdapter`, `UnsupportedRoutingAdapter`, `RoutingAdapterRegistry`), enforcing fail-closed discovery on missing ingress controllers and distinguishing requested weight from verified weight.
  - Implemented `CanaryTelemetryCollector` and `ComparativeTelemetryEvidence` in `src/jarvis/canary/telemetry.py` with provenance, timestamps, sample counts, and epistemic fail-closed guards.
  - Implemented deterministic `CanaryEvaluator` in `src/jarvis/canary/evaluator.py` enforcing error rate delta (pp), relative p95 latency degradation (%), zero-baseline division guards, instant CrashLoop/restart aborts, severe error surge aborts, and 5-state decision contracts.
  - Added 22 focused Phase 2 tests (4 action validation tests, 6 routing tests, 5 telemetry tests, 7 evaluator tests), bringing canary suite to 50 passed tests.
- **Phase 3: Work Queue Integration & Governed State Coordinator** — **COMPLETED & VERIFIED**
  - Integrated rollout-stage scheduling and recovery jobs with existing `PostgresOperationalWorkQueue` and `ControlLoopWorker`.
  - Implemented `CanaryRolloutCoordinator` in `src/jarvis/canary/coordinator.py` to drive deterministic, idempotent observation cycles and evaluator decision mappings.
  - Implemented restart-safe, re-entrant 5-step governed recovery orchestration connecting `ExecutionController` and `RecoveryEvaluator`.
  - Resolved routing verification ambiguity: strictly separated requested configuration, applied data-plane state, verified weighted traffic splitting, and replica capacity approximation, with approximation explicitly blocked from progression in production.
  - Wired terminal lifecycle boundaries to existing M6 post-change verification (`PredictionAccuracyEvaluator`) and M4.2 operational memory indexing (`OperationalEvent`) without generating synthetic incidents during routine observation.
  - Added 16 focused Phase 3 tests (8 coordinator tests, 8 queue integration tests) and 7 recovery tests, bringing canary test suite to 66 passed tests and full project suite to 1,300 passed tests.
- **Phase 4: Authenticated REST APIs & SRE Canary Mission Control UI** — **COMPLETED & VERIFIED**
  - Implemented 9 authenticated `/api/v1/canary` REST endpoints with strict multi-tenant isolation, idempotency enforcement, Pydantic schemas, and state machine guards (`POST /rollouts`, `GET /rollouts`, `GET /rollouts/{id}`, `POST /rollouts/{id}/advance`, `POST /rollouts/{id}/pause`, `POST /rollouts/{id}/resume`, `POST /rollouts/{id}/abort`, `GET /rollouts/{id}/evaluations`, `GET /rollouts/{id}/transitions`).
  - Implemented 15 comprehensive API tests in `tests/unit/api/test_canary_api.py`, verifying authentication, tenant isolation (cross-tenant 404), active collisions (409), dwell guards, pause/resume, governed recovery enqueuing, bounded pagination, and secret redaction.
  - Built SRE Canary Mission Control UI in `web/index.html` (`V === 'canary'`) with Rollout Overview (10% → 25% → 50% → 100% stepper), Routing Verification (requested vs verified vs approximation status, fail-closed notes), Comparative Telemetry (delta pp, latency degradation %, sample counts, freshness/comparability guards), Decision Explanation (dwell status, precondition requirements), Recovery & Audit Trail, and Operational Controls.
  - Reorganized navigation: preserved all 7 static prototype tabs (`pipelines`, `containers`, `logs`, `monitoring`, `automation`, `security`, `integrations`) by grouping them into a collapsible `<details>` section ("REFERENCE MODELS / PROTOTYPES"), while keeping all live operational modules intact and adding Canary Mission Control to the primary Operations group.
  - Verified with Playwright automated browser QA in `scripts/test_browser_m7.py`: zero console errors, zero uncaught page exceptions, and 3 captured visual artifacts (`docs/project/m7_01_canary_mission_control.png`, `docs/project/m7_02_canary_detail_inspector.png`, `docs/project/m7_03_canary_telemetry_and_controls.png`).
  - Total test suite expanded to **1,315 passed, 3 skipped, 2 warnings** across the repository.
- **Phase 5: Verification, Browser QA & Formal Acceptance Audit** — **COMPLETED & VERIFIED**
  - Conducted rigorous 5-contract acceptance audit covering Routing Fidelity, Actuator Singularity, Deterministic Stage Decisions, Governed Recovery, and API Security & Console UX.
  - Implemented full 10-step lifecycle deterministic E2E integration tests in `tests/integration/test_m7_canary_e2e.py` (3/3 passed).
  - Identified and safely resolved 3 genuine defects: database event ID truncation (`DEFECT-M7-01`), recovery status persistence on abort (`DEFECT-M7-02`), and missing repository method alias (`DEFECT-M7-03`).
  - Executed automated browser QA via Playwright Chromium (`scripts/test_browser_m7.py`): verified zero console errors and zero uncaught page exceptions.
  - Full repository test suite expanded to **1,318 passed, 3 skipped, 2 warnings** (91/91 canary tests green).
  - Cluster integrity verified: Minikube running with 16 pods intact, 0 ingresses, 0 ingressclasses (0 unauthorized mutations). Alembic head verified at `b4c5d6e7f8a9`.

---

*Document Status: APPROVED — Milestone 7 (Phases 1–5) Fully Completed, Verified & Audited.*


