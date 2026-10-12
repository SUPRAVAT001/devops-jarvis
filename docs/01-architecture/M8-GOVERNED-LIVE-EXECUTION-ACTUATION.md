# M8: Governed Live Execution & Infrastructure Actuation
## Architectural Design Specification & Low-Level Design (LLD)

**Status:** PROPOSED ARCHITECTURE SPECIFICATION (AWAITING OPERATOR REVIEW & AUTHORIZATION)  
**Milestone:** Milestone 8 (Governed Live Execution & Infrastructure Actuation)  
**Document ID:** `M8-GOVERNED-LIVE-EXECUTION-ACTUATION`  
**Authoritative Safety Contract:** [LLD v1.1](file:///home/sdash/devops-jarvis/docs/01-architecture/LLD-v1.1.md), [HLD v1.0](file:///home/sdash/devops-jarvis/docs/01-architecture/HLD.md)  
**Predecessor Milestones:** [M1 Governed Execution](file:///home/sdash/devops-jarvis/docs/01-architecture/LLD-v1.1.md), [M4.1 Control-Plane Queue](file:///home/sdash/devops-jarvis/docs/01-architecture/M4-PHASE-1-CONTROL-PLANE-RELIABILITY.md), [M4.2 Incident Memory](file:///home/sdash/devops-jarvis/docs/01-architecture/M4-PHASE-2-INCIDENT-MEMORY.md), [M5.5 Pre-Change Risk](file:///home/sdash/devops-jarvis/docs/01-architecture/M5-PHASE-5-PREDICTIVE-CHANGE-RISK.md), [M6 Continuous Learning](file:///home/sdash/devops-jarvis/docs/01-architecture/M6-PHASE-1-POST-CHANGE-ACCURACY-LEARNING.md), [M7 Governed Canary Control](file:///home/sdash/devops-jarvis/docs/01-architecture/M7-GOVERNED-PROGRESSIVE-DELIVERY-CANARY.md)  
**Author:** DevOps Jarvis Core Architecture Team  
**Revision Date:** October 2026  

---

## 1. Current-State Assessment

### 1.1 Verified Repository Baseline
Independent read-only inspection of the repository, database, and local cluster confirms the exact checkpoint following the audited Milestone 7 Phase 5:

* **Automated Test Suite**: **1,318 passed, 3 skipped, 2 warnings** across the repository in 56.32s (100% green across all 91 canary unit and integration tests).
* **Database Schema Migration**: Alembic head revision is `b4c5d6e7f8a9 (head)` (`create_m7_progressive_rollout_tables.py`).
* **Cluster State (Minikube)**:
  * 16 active pods across `development`, `jarvis-test`, `kube-system`, and `staging` namespaces.
  * **Zero Ingress resources** (`kubectl get ingress -A` returns `No resources found`).
  * **Zero IngressClasses** (`kubectl get ingressclass` returns `No resources found`).
* **Source Control State**: Git working tree contains uncommitted files from M7; zero commits created, zero pushes executed.

### 1.2 The Actuation Gap: Simulation-Supported vs. Live-Executed
In Milestone 7, DevOps Jarvis established a complete, formally audited progressive delivery orchestration framework:
* Typed domain models and state machines (`CanaryRollout`, `RolloutStateMachine`, `RolloutStage`).
* Durable asynchronous scheduling and lease management (`PostgresOperationalWorkQueue`).
* Deterministic stage evaluation gates (`CanaryEvaluator`) enforcing error-rate delta thresholds ($\Delta_{err}$ pp), p95 latency degradation limits (%), sample count sufficiency ($N \ge 30$), telemetry freshness ($<60\text{s}$), and automatic dwell timers.
* SRE Canary Mission Control UI (`web/index.html`) and 9 authenticated tenant-scoped REST endpoints (`/api/v1/canary/*`).
* Deterministic 5-step recovery sequence with health verification by `RecoveryEvaluator`.

**However, live cluster execution remains blocked by a deliberate architectural limitation:**
1. While `ExecutionController` validates all 4 progressive delivery action types (`DeployCanaryAction`, `ConfigureTrafficRoutingAction`, `PromoteCanaryAction`, `AbortCanaryAction`), `KubernetesExecutor` currently implements handlers **only** for `DeploymentAction` and `RollbackAction`.
2. Attempts to dispatch canary actions to the live `KubernetesExecutor` will raise attribute errors or unhandled dispatch exceptions because `KubernetesExecutor.execute()` expects only `DeploymentAction | RollbackAction`.
3. Consequently, M7 operations rely on dry-run simulation validation (`SimulationService`), test doubles (`InMemoryTelemetrySourceAdapter`), or fail closed when evaluating cluster routing capabilities (`NginxIngressCanaryAdapter` correctly returns `UNSUPPORTED`).
4. **Milestone 8 Objective**: Bridge this actuation gap by implementing governed, verified live infrastructure execution handlers for all 4 canary actions, establishing live weighted routing via NGINX Ingress, and capturing live comparative telemetry via Prometheus—all while preserving the strict governance, safety, auditability, and recovery boundaries established in M1–M7.

---

## 2. Existing Execution and Governance Flow

DevOps Jarvis enforces a deterministic, closed-loop operating model where no component outside the governed execution pipeline may touch infrastructure:

$$\text{Intent} \longrightarrow \text{Plan} \longrightarrow \text{Risk Assessment} \longrightarrow \text{Simulation} \longrightarrow \text{Approval Gate} \longrightarrow \text{ExecutionController} \longrightarrow \text{Verify} \longrightarrow \text{Recover} \longrightarrow \text{Learn}$$

### 2.1 Authoritative Architectural Boundaries
M8 preserves the established authorities without exception. No parallel control paths or bypassing mechanisms are permitted:

| Authority Component | Canonical Role | Invariant Preserved in M8 |
| :--- | :--- | :--- |
| **`RiskEngine`** | Sole change-risk authority. | Assesses intent and plan blast radius. Live actuation cannot bypass or downgrade risk ratings. |
| **`SimulationService`** | Sole non-mutating simulation authority. | Dry-runs manifests and verifies resource limits prior to actuation. Must never contact or mutate Kubernetes. |
| **`ApprovalService`** | Sole human approval authority. | Enforces mandatory human approval gates for high-risk actions (e.g., production promotions $\ge 50\%$). Progressive delivery cannot bypass approval gates. |
| **`ExecutionController`** | **Sole governed actuator.** | **The only component authorized to invoke infrastructure drivers.** All cluster mutations pass through `ExecutionController.execute()`. Neither API endpoints, nor UI controls, nor intelligence engines may call Kubernetes directly. |
| **`RecoveryEvaluator`** | Sole recovery and deployment outcome authority. | Determines whether post-abort or post-rollback baseline health has been genuinely restored. The canary coordinator does not evaluate its own recovery. |
| **`IncidentMemoryStore` (M4.2)** | Authoritative organizational memory. | Persists operational runbooks and completed rollout post-mortems. |
| **`PredictionAccuracyEvaluator` (M6)** | Advisory prediction-accuracy & calibration authority. | Evaluates forecast accuracy post-change ($T+5\text{m}, T+15\text{m}, T+60\text{m}$). **Must never independently authorize infrastructure actions.** |
| **`PostgresOperationalWorkQueue`** | Durable control-plane queue. | Enforces lease concurrency, partition keys, retry limits, and dead-letter queues. |

---

## 3. Missing Live-Execution Capabilities

To move from simulation-supported canary orchestration to live infrastructure actuation, three major architectural capabilities must be built:

### 3.1 Actuator Dispatch & Handler Gap
`src/jarvis/execution/kubernetes_executor.py` must be extended with typed, deterministic handlers for the four progressive delivery actions:
1. `_execute_deploy_canary(action: DeployCanaryAction)`:
   - Must synthesize and apply a companion shadow Kubernetes Deployment (`<workload>-canary`) with matching pod template specs, appropriate tracking labels (`app: <workload>`, `role: canary`), and dedicated service endpoints.
   - Must capture pre-execution cluster state in `RollbackStateStore` before mutation.
   - Must wait for canary pod readiness (`ready_replicas == replicas`) bounded by an explicit timeout.
2. `_execute_configure_traffic_routing(action: ConfigureTrafficRoutingAction)`:
   - Must synthesize and apply or patch the Kubernetes Ingress resource with canary routing annotations (`nginx.ingress.kubernetes.io/canary: "true"`, `nginx.ingress.kubernetes.io/canary-weight: "<weight>"`).
   - Must record prior routing configuration in `RollbackStateStore`.
   - Must verify data-plane routing application via Ingress status and annotation inspection.
3. `_execute_promote_canary(action: PromoteCanaryAction)`:
   - Must patch the primary stable Deployment to the new image repository, tag, and cryptographic digest.
   - Must await stable rollout completion and readiness.
   - If `prune_canary=True`, must decommission the canary Deployment and reset canary Ingress rules to 0%.
4. `_execute_abort_canary(action: AbortCanaryAction)`:
   - Must immediately reset canary Ingress weight to 0% (or remove canary Ingress).
   - If `delete_canary_workload=True`, must scale canary Deployment replicas to 0 and delete the shadow deployment.
   - Must return execution status to trigger independent verification by `RecoveryEvaluator`.

### 3.2 Routing Infrastructure & Data-Plane Verification Gap
* Minikube currently has **zero Ingress resources** and **zero IngressClasses**.
* In M8, the NGINX Ingress controller must be established on the cluster (via `minikube addons enable ingress`) as a prerequisite for live weighted traffic routing.
* The system must never confuse requested weights with verified data-plane weights. Independent data-plane verification must confirm:
  1. Primary and canary Services exist with healthy endpoints.
  2. The primary Ingress and canary Ingress share the identical host and path.
  3. The canary Ingress contains valid annotations matching the requested weight.
  4. Active HTTP probe requests sent to the Ingress ingress controller route proportionally to both endpoints.

### 3.3 Live Comparative Telemetry Gap
* `CanaryTelemetryCollector` currently uses `InMemoryTelemetrySourceAdapter` for testing.
* In M8, a live `PrometheusTelemetrySourceAdapter` must be introduced to query real time-series metrics from Prometheus or the cluster metrics server.
* The adapter must enforce:
  1. Strict observation window alignment (both baseline and canary queried across the identical time interval $[t_{now} - \Delta t, t_{now}]$).
  2. Sample count sufficiency ($N \ge 30$ requests observed on the canary).
  3. Metric freshness ($< 60\text{s}$ old; stale timestamps fail closed).
  4. Non-fabrication: unobserved or missing metrics yield `is_missing_data=True` and `is_comparable=False`.

---

## 4. Proposed Component Interactions

The following sequence illustrates the end-to-end component interaction for governed live progressive delivery in M8:

```mermaid
sequenceDiagram
    autonumber
    actor Operator as SRE Operator / API
    participant Coord as CanaryRolloutCoordinator
    participant Queue as PostgresOperationalWorkQueue
    participant Worker as ControlLoopWorker
    participant Risk as RiskEngine
    participant Sim as SimulationService
    participant Appr as ApprovalService
    participant ExecCtrl as ExecutionController
    participant K8sExec as KubernetesExecutor
    participant K8s as Kubernetes API (Minikube)
    participant Route as NginxIngressCanaryAdapter
    participant Prom as PrometheusTelemetryAdapter
    participant Eval as CanaryEvaluator
    participant Recov as RecoveryEvaluator
    participant M6 as M6 Continuous Learning

    Operator->>Coord: POST /api/v1/canary/rollouts (Intent)
    Coord->>Risk: assess_intent() & assess_plan()
    Coord->>Sim: simulate(DeployCanaryAction)
    Coord->>Appr: check_approval_requirement()
    Coord->>ExecCtrl: execute(DeployCanaryAction)
    ExecCtrl->>K8sExec: _execute_deploy_canary()
    K8sExec->>K8s: Create <workload>-canary Deployment
    K8sExec-->>ExecCtrl: ExecutionResult(SUCCEEDED)
    ExecCtrl-->>Coord: ExecutionResult(SUCCEEDED)

    Coord->>ExecCtrl: execute(ConfigureTrafficRoutingAction [10%])
    ExecCtrl->>K8sExec: _execute_configure_traffic_routing()
    K8sExec->>K8s: Apply Ingress Canary Annotations (10%)
    K8sExec-->>ExecCtrl: ExecutionResult(SUCCEEDED)
    
    Coord->>Route: verify_routing(target_weight=10.0)
    Route->>K8s: Inspect Ingress Annotations & Endpoints
    Route-->>Coord: RoutingVerificationResult(VERIFIED)

    Coord->>Queue: Enqueue CANARY_OBSERVATION_SCHEDULED (Dwell delay)
    Queue->>Worker: Lease event to Worker
    Worker->>Coord: process_observation_job(event)
    Coord->>Prom: collect_comparative_evidence(baseline, canary)
    Prom-->>Coord: ComparativeTelemetryEvidence(N >= 30, fresh=True)
    Coord->>Eval: evaluate_stage(evidence, rollout)
    Eval-->>Coord: StageDecision(SAFE_TO_PROGRESS / ABORT)

    alt Decision == SAFE_TO_PROGRESS & Operator Advances
        Coord->>ExecCtrl: execute(ConfigureTrafficRoutingAction [25%])
        Note over Coord,K8s: Repeat cycle through 50% -> 100%
        Coord->>ExecCtrl: execute(PromoteCanaryAction)
        ExecCtrl->>K8sExec: Update primary Deployment & prune canary
        Coord->>M6: Record Terminal SUCCESS Learning Event
    else Decision == ABORT or Operator Aborts
        Coord->>ExecCtrl: execute(ConfigureTrafficRoutingAction [0%])
        Coord->>Route: verify_routing(0.0)
        Coord->>ExecCtrl: execute(AbortCanaryAction)
        ExecCtrl->>K8sExec: Scale canary to 0 & delete shadow deployment
        Coord->>Recov: verify_baseline_health(workload_name)
        Recov->>K8s: Probe primary pods & ready replicas
        Recov-->>Coord: Baseline Health Verified
        Coord->>M6: Record Terminal ABORTED Learning Event
    end
```

---

## 5. Comprehensive Action Contracts

Every infrastructure mutation executed by DevOps Jarvis is governed by a typed action schema. Below are the exhaustive specifications for the four progressive delivery actions to be actuated in M8.

### 5.1 Action: `kubernetes.deploy_canary_workload`

#### Typed Input & Output Contracts
* **Action Model**: `DeployCanaryAction`
  * `action_id`: `str` (UUIDv4 prefix `act-canary-dep-`)
  * `action_type`: `ActionType.DEPLOY_CANARY_WORKLOAD`
  * `tenant_id`: `str` (strict tenant isolation boundary)
  * `task_id`: `str` (associated control task)
  * `idempotency_key`: `str` (`{cluster}:{task_id}:{action_id}:deploy-canary`)
  * `cluster`: `str` (authorized cluster name, e.g., `"minikube"`)
  * `namespace`: `str` (authorized namespace: `"development"`, `"staging"`, `"jarvis-test"`)
  * `workload_name`: `str` (primary workload, e.g., `"payment-service"`)
  * `canary_workload_name`: `str` (shadow deployment name, e.g., `"payment-service-canary"`)
  * `image_repository`: `str` (whitelisted repository name)
  * `image_tag`: `str` (validated alphanumeric/symbolic tag, $\le 128$ chars)
  * `image_digest`: `str | None` (cryptographic SHA256 digest `sha256:<64 hex>`)
  * `replicas`: `int` ($1 \le replicas \le 5$)
  * `cpu_request`, `cpu_limit`, `memory_request`, `memory_limit`: Resource boundary specs
  * `env_vars`: `dict[str, str] | None` ($\le 20$ vars, keys $\le 64$, values $\le 1024$)
  * `secret_refs`: `list[SecretRef] | None`
  * `requested_by`: `UUID`
* **Execution Output**: `ExecutionResult`
  * `status`: `ExecutionStatus.SUCCEEDED` or `ExecutionStatus.FAILED`
  * `message`: Detailed outcome description
  * `retryable`: `bool` (true on HTTP 409 Conflict, false on validation/auth errors)
  * `timed_out`: `bool` (true if readiness poll exceeded deadline)

#### Required Permissions & Preconditions
1. Target cluster must be enabled and reported healthy (`ClusterHealthStatus.HEALTHY`).
2. Target namespace must be permitted on the target cluster.
3. Image repository must match whitelisted repositories (`payment-service`, `nginx`, `jarvis-demo`, etc.).
4. Primary stable workload (`<workload_name>`) must exist and be healthy in the target namespace.
5. `canary_workload_name` must not collide with any existing non-canary workload.

#### Resource Ownership & Tenant Boundaries
* Cross-tenant access is strictly prohibited: `cluster.tenant_id == action.tenant_id == request.tenant_id`.
* The canary deployment is labeled with:
  `app: <workload_name>`, `role: canary`, `jarvis.io/tenant: <tenant_id>`, `jarvis.io/managed-by: devops-jarvis`.
* Service selectors: Primary service selects `app: <workload_name>, role: primary`; companion canary service selects `app: <workload_name>, role: canary`.

#### Idempotency & Side Effects
* **Idempotency Key**: `{cluster}:{task_id}:{action_id}:deploy-canary`. Cached in `IdempotencyStore`.
* Duplicate requests return cached `ExecutionResult` without contacting Kubernetes.
* **Side Effects**:
  * Creates or patches `V1Deployment` named `<canary_workload_name>`.
  * Creates or patches `V1Service` named `<canary_workload_name>`.
  * Captures pre-execution snapshot in `RollbackStateStore`.

#### Timeout & Postcondition Verification
* **Timeout**: 600s total execution deadline; readiness poll deadline: 60s.
* **Postconditions**:
  * `AppsV1Api.read_namespaced_deployment(canary_workload_name)` returns 200 OK.
  * `status.ready_replicas == spec.replicas`.
  * Pods have zero `CrashLoopBackOff` or `ImagePullBackOff` states.

---

### 5.2 Action: `kubernetes.configure_traffic_routing`

#### Typed Input & Output Contracts
* **Action Model**: `ConfigureTrafficRoutingAction`
  * `action_id`: `str` (UUIDv4 prefix `act-route-`)
  * `action_type`: `ActionType.CONFIGURE_TRAFFIC_ROUTING`
  * `tenant_id`: `str`
  * `task_id`: `str`
  * `idempotency_key`: `str` (`{cluster}:{task_id}:{action_id}:route-{target_weight}`)
  * `cluster`: `str`
  * `namespace`: `str`
  * `workload_name`: `str`
  * `canary_workload_name`: `str`
  * `target_weight`: `float` ($0.0 \le weight \le 100.0$)
  * `routing_provider`: `str` (`"NginxIngressCanaryAdapter"`)
  * `is_approximation`: `bool` (strictly `False` for real Ingress; `True` only if replica approximation)
  * `requested_by`: `UUID`
* **Execution Output**: `ExecutionResult`

#### Required Permissions & Preconditions
1. Active Ingress controller and IngressClass must exist on the cluster (otherwise fail closed).
2. Primary stable Ingress (`<workload_name>`) must exist and reference the primary service.
3. Canary workload and companion canary service must be active and ready.
4. Target weight must be between 0.0 and 100.0 inclusive.

#### Routing Semantics: Dry-Run vs. Live
* **Dry-Run / Simulation**: Validates annotation syntax, confirms IngressClass availability, inspects DNS host collisions. Mutates zero resources.
* **Live Execution**:
  * Patches or creates companion canary Ingress:
    * `metadata.name`: `<workload_name>-canary`
    * `metadata.annotations`:
      * `nginx.ingress.kubernetes.io/canary: "true"`
      * `nginx.ingress.kubernetes.io/canary-weight: "<int(target_weight)>"`
  * When `target_weight == 0.0`: deletes canary Ingress or sets `canary-weight: "0"`.

#### Timeout & Postcondition Verification
* **Timeout**: 300s execution deadline; verification poll deadline: 30s.
* **Postconditions**:
  * `NetworkingV1Api.read_namespaced_ingress("<workload_name>-canary")` confirms annotations match requested weight.
  * Ingress data plane reports synchronization status.
  * Verified weight is recorded separately from requested weight (`verified_weight == target_weight`).

---

### 5.3 Action: `kubernetes.promote_canary_workload`

#### Typed Input & Output Contracts
* **Action Model**: `PromoteCanaryAction`
  * `action_id`: `str` (UUIDv4 prefix `act-prom-`)
  * `action_type`: `ActionType.PROMOTE_CANARY_WORKLOAD`
  * `tenant_id`: `str`
  * `task_id`: `str`
  * `idempotency_key`: `str` (`{cluster}:{task_id}:{action_id}:promote`)
  * `cluster`: `str`
  * `namespace`: `str`
  * `workload_name`: `str`
  * `canary_workload_name`: `str`
  * `target_image_repository`: `str`
  * `target_image_tag`: `str`
  * `target_image_digest`: `str | None`
  * `prune_canary`: `bool` (default `True`)
  * `requested_by`: `UUID`
* **Execution Output**: `ExecutionResult`

#### Required Permissions & Preconditions
1. Mandatory approval check: Requires explicit approval if targeted at production or if policy designates.
2. Canary workload must currently be active and healthy.
3. Prior stage telemetry must meet promotion criteria (decision was `SAFE_TO_PROGRESS`).
4. Primary stable deployment must exist in the namespace.

#### Execution Sequence & Expected Side Effects
1. **Pre-mutation snapshot**: Capture existing primary Deployment in `RollbackStateStore`.
2. **Primary Rollout**: Patch primary Deployment (`<workload_name>`) container image to `target_image_repository:target_image_tag`.
3. **Readiness Gate**: Wait for primary rolling update to complete (`ready_replicas == spec.replicas`).
4. **Traffic Reset**: Reset canary Ingress traffic weight to 0% (100% traffic now hits the newly updated primary).
5. **Canary Decommissioning**: If `prune_canary=True`, scale canary Deployment replicas to 0, then delete the shadow Deployment and canary Ingress.

#### Rollback & Recovery Behavior
* If the primary deployment fails to become ready within the timeout, `ExecutionController` automatically triggers `RollbackAction` using the pre-mutation snapshot stored in `RollbackStateStore`.
* The canary deployment is preserved until the primary deployment is fully verified healthy.

---

### 5.4 Action: `kubernetes.abort_canary_workload`

#### Typed Input & Output Contracts
* **Action Model**: `AbortCanaryAction`
  * `action_id`: `str` (UUIDv4 prefix `act-abort-`)
  * `action_type`: `ActionType.ABORT_CANARY_WORKLOAD`
  * `tenant_id`: `str`
  * `task_id`: `str`
  * `idempotency_key`: `str` (`{cluster}:{task_id}:{action_id}:abort`)
  * `cluster`: `str`
  * `namespace`: `str`
  * `workload_name`: `str`
  * `canary_workload_name`: `str`
  * `reason`: `str` (mandatory operational explanation)
  * `reset_routing_to_baseline`: `bool` (default `True`)
  * `delete_canary_workload`: `bool` (default `True`)
  * `requested_by`: `UUID`
* **Execution Output**: `ExecutionResult`

#### Execution Invariants & Recovery Guarantee
1. **Routing Cutoff First**: Prior to touching workloads, traffic routing must immediately be shifted to 0% canary (`nginx.ingress.kubernetes.io/canary-weight: "0"` or deleting canary Ingress).
2. **Canary Workload Teardown**: Scale canary Deployment replicas to 0 to release cluster resources and eliminate bad background jobs, then delete the shadow Deployment.
3. **Primary Baseline Intact**: The primary stable workload was never modified during canary observation; it continues serving 100% of user traffic.
4. **Independent Post-Recovery Verification**: Must invoke `RecoveryEvaluator` to independently confirm primary workload health. If primary health is compromised, escalate to `FAILED_INTERVENTION_REQUIRED`.

---

## 6. Routing and Telemetry Integration Decisions

### 6.1 Routing Solution Assessment: NGINX Ingress Controller
We evaluate the candidate routing architectures for DevOps Jarvis running on Minikube and standard Kubernetes:

| Criteria | NGINX Ingress Controller (Recommended) | Istio / Service Mesh | Envoy Gateway / Gateway API |
| :--- | :--- | :--- | :--- |
| **Minikube Support** | First-class addon (`minikube addons enable ingress`). Lightweight, zero mesh overhead. | High resource consumption (several GB RAM, sidecar injectors, Istiod control plane). Unsuitable for Minikube. | Emerging standard; requires experimental CRDs and Gateway API controller setup in Minikube. |
| **Weighted Splitting** | Native annotations: `canary: "true"`, `canary-weight: "<weight>"`. Fully deterministic. | `VirtualService` weight splitting. High flexibility, high configuration complexity. | `HTTPRoute` backendRefs weight splitting. Good, but ecosystem tooling still stabilizing. |
| **Existing Code Fit** | Matches existing `NginxIngressCanaryAdapter` in `src/jarvis/canary/routing.py`. | Requires writing completely new adapter and managing Envoy sidecars. | Requires writing new Gateway API adapter. |
| **Recommendation** | **Adopt NGINX Ingress as the authoritative routing solution for M8.** | Rejected for M8. | Defer to future milestone. |

#### Routing Capability & Epistemic Honesty
* **Requested Weight vs. Verified Weight**:
  * When `ConfigureTrafficRoutingAction` sets weight to 25%, `rollout.requested_weight = 25.0`, but `rollout.verified_weight` remains `None` and `rollout.routing_status = UNVERIFIED`.
  * Only after the Ingress data-plane controller status and annotations are verified does `rollout.verified_weight = 25.0` and `routing_status = VERIFIED`.
* **Replica Ratio Fallback**:
  * In environments lacking Ingress, `ReplicaRatioApproximationAdapter` may be used in development **only**.
  * It must be prominently flagged: `is_approximation = True`, `capability = REPLICA_RATIO_APPROXIMATION`.
  * **Invariant**: Replica ratio approximations are strictly forbidden from auto-progressing in production.
* **Degraded / Unsupported Routing**:
  * If the Ingress controller is missing or becomes unready during a rollout, the system transitions to `ROUTING_FAILED` and halts rollout progression immediately.

### 6.2 Live Telemetry Requirements & Prometheus Integration
Progression gates rely on verifiable quantitative telemetry. The following contracts govern live metrics:

1. **Workload Metric Extraction**:
   * Metrics must be queried separately for baseline (`<workload_name>`) and canary (`<canary_workload_name>`).
   * **Error Rate ($E_{5xx}$)**:
     $$\text{Error Rate} = \frac{\sum \text{rate}(\text{http\_requests\_total}\{status=~"5.."\}[\Delta t])}{\sum \text{rate}(\text{http\_requests\_total}[\Delta t])} \times 100\%$$
   * **Latency ($P_{95}$)**:
     $$P_{95} = \text{histogram\_quantile}(0.95, \sum \text{rate}(\text{http\_request\_duration\_seconds\_bucket}[\Delta t]))$$
   * **Pod Crash Loops & Restarts**: Count of pod restarts and `CrashLoopBackOff` events within the observation window.
2. **Observation Window Consistency**:
   * Both baseline and canary must be queried across the identical time interval $[t_{now} - \text{duration}, t_{now}]$ ($\text{duration} = 60\text{s}$ to $300\text{s}$).
3. **Sample Sufficiency ($N \ge 30$)**:
   * If total canary requests in the observation window $N < 30$, the evaluation decision is `INCONCLUSIVE_INSUFFICIENT_DATA`. Auto-progression is strictly prohibited.
4. **Freshness Threshold ($< 60\text{s}$)**:
   * Telemetry timestamps older than 60 seconds fail freshness checks (`is_fresh = False`). Stale telemetry yields `INCONCLUSIVE_STALE_DATA`.
5. **Provider Failure & Missing Metrics**:
   * If Prometheus is unreachable or returns empty results, `ComparativeTelemetryEvidence` sets `is_missing_data = True`, `is_comparable = False`.
   * **Invariant**: Unknown or missing telemetry fails closed; it never authorizes rollout progression.

---

## 7. Authorization and Approval Boundaries

DevOps Jarvis enforces strict separation between planning, authorization, and execution:

```text
┌─────────────────────────────────────────────────────────────────────────────────┐
│                           AUTHORIZATION & GOVERNANCE                            │
│                                                                                 │
│  [Operator / Intent] ──► [RiskEngine] ──► [SimulationService]                   │
│                                                   │                             │
│                                                   ▼                             │
│                                          [ApprovalService]                      │
│                                          - Evaluates policy                     │
│                                          - Requires Human SRE Sign-off for      │
│                                            Production Promotions >= 50%         │
│                                                   │                             │
│                                                   ▼                             │
│                                        [ExecutionController]                    │
│                                        (Sole Governed Actuator)                 │
│                                                   │                             │
│                                                   ▼                             │
│                                         [KubernetesExecutor]                    │
└───────────────────────────────────────────────────┬─────────────────────────────┘
                                                    │
                                                    ▼
┌─────────────────────────────────────────────────────────────────────────────────┐
│                             INFRASTRUCTURE (MINIKUBE)                           │
│  - Deployments: <workload> (Stable), <workload>-canary (Shadow)                 │
│  - Ingress: Primary Ingress, Canary Ingress (nginx.ingress.kubernetes.io/canary)│
└───────────────────────────────────────────────────┬─────────────────────────────┘
                                                    │
                                                    ▼
┌─────────────────────────────────────────────────────────────────────────────────┐
│                           FEEDBACK & CLOSED-LOOP AUDIT                          │
│  - RecoveryEvaluator (Sole Recovery Authority; verifies baseline after abort)  │
│  - M4.2 Organizational Memory (Audit trail & runbook recording)                 │
│  - M6 Post-Change Learning (Advisory prediction-accuracy feedback only)         │
└─────────────────────────────────────────────────────────────────────────────────┘
```

* **Zero Direct Mutation Outside ExecutionController**: Intelligence engines, RCA services, API endpoints, and web UI controls are strictly prohibited from importing or invoking `kubernetes.client` mutation methods. All changes must produce typed action requests submitted to `ExecutionController.execute()`.
* **Advisory Role of M6 Learning**: M6 post-change learning and calibration models provide advisory retrospective scoring on pre-change forecasts. They have zero authority to initiate, authorize, or bypass infrastructure execution.

---

## 8. End-to-End Safety Contract & Failure Model

### 8.1 The 12-Step Governed Execution Lifecycle
1. **Receive Deployment Request**: Validate authenticated tenant session, schema parameters, and workload identity.
2. **Produce & Validate Typed Plan**: Construct deterministic `DeployCanaryAction` and initial `ConfigureTrafficRoutingAction`.
3. **Evaluate Risk**: `RiskEngine` computes step risk, blast radius, and approval requirement.
4. **Simulate Operations**: `SimulationService` validates manifests, resource limits, and namespace quotas (dry-run only).
5. **Obtain Required Approvals**: `ApprovalService` verifies human sign-off if required by policy.
6. **Execute Initial Canary Workload**: `ExecutionController` dispatches `DeployCanaryAction` to `KubernetesExecutor`.
7. **Verify Workload & Routing State**: Confirm shadow pods are ready; apply 10% routing; verify Ingress annotations.
8. **Collect Live Comparative Telemetry**: `PrometheusTelemetryAdapter` queries aligned baseline and canary metrics.
9. **Apply Deterministic Stage Gates**: `CanaryEvaluator` applies error-rate, latency, sample count, and freshness rules.
10. **Progress, Pause, or Abort**:
    - If `SAFE_TO_PROGRESS`: Wait for dwell timer, advance stage (10% $\to$ 25% $\to$ 50% $\to$ 100%).
    - If `PAUSE_EVALUATION`: Hold routing; wait for human inspection.
    - If `ABORT_ROLLOUT`: Initiate governed recovery immediately.
11. **Restore & Verify Stable Baseline**: Execute 5-step recovery sequence; verify baseline health via `RecoveryEvaluator`.
12. **Record Terminal Outcome**: Persist audit events, store post-mortem in M4.2 memory, and trigger M6 accuracy scoring.

### 8.2 Boundary Failure Semantics
DevOps Jarvis explicitly distinguishes between execution phases to prevent false assumptions:

| Premise | Failure Mode | Enforced Safety Behavior |
| :--- | :--- | :--- |
| **API Response $\ne$ Infrastructure Execution** | Client receives HTTP 202 Accepted, but worker crashes before claiming job. | Jobs are durably enqueued in `PostgresOperationalWorkQueue` with database transactions and lease timeouts. If a worker dies, another worker reclaims the lease. |
| **Kubernetes API Call $\ne$ Application Health** | `create_namespaced_deployment` returns 201 Created, but container enters `CrashLoopBackOff`. | `KubernetesExecutor` actively polls `read_namespaced_deployment` until `ready_replicas == spec.replicas`. CrashLoops abort immediately. |
| **Ingress Mutation $\ne$ Data-Plane Traffic Distribution** | Ingress resource patched, but NGINX controller reload fails or drops configuration. | `NginxIngressCanaryAdapter.verify_routing()` inspects data-plane annotations and controller status before marking routing `VERIFIED`. |
| **Rollback Command $\ne$ Verified Recovery** | Rollback action executed, but baseline pods fail to recover from cascading failure. | `RecoveryEvaluator` independently probes live pod statuses and readiness. If baseline remains unhealthy, rollout escalates to `FAILED_INTERVENTION_REQUIRED`. |

---

## 9. Testing and Verification Strategy

To guarantee zero regression and verify live execution safely, M8 defines four testing tiers:

1. **Unit Testing Tier**:
   - `tests/unit/execution/test_kubernetes_executor_canary.py`: Test `_execute_deploy_canary`, `_execute_configure_traffic_routing`, `_execute_promote_canary`, and `_execute_abort_canary` with mocked Kubernetes client APIs.
   - Test timeout handling, 409 conflict retries, error sanitization, and `RollbackStateStore` persistence.
   - Test `PrometheusTelemetryAdapter` query synthesis, freshness calculations, and missing data handling.
2. **Integration Testing Tier**:
   - `tests/integration/test_m8_live_actuator_integration.py`: Verify `ExecutionController` dispatching to `KubernetesExecutor` with mock cluster backend.
   - Verify multi-stage state transitions with real Postgres database session and queue leases.
3. **Live Minikube Verification Tier**:
   - `scripts/verify_m8_live_minikube.py`:
     - Validate deployment of `payment-service-canary` on Minikube in `development` namespace.
     - Validate Ingress creation and annotation updates for traffic splitting.
     - Execute live promotion and live abort, verifying cluster state before and after.
4. **Automated Browser QA Tier**:
   - `scripts/test_browser_m8.py`: Headless Playwright script verifying that Mission Control UI reflects live actuator states, live verified weights, and live telemetry without console errors.

---

## 10. Phased Implementation Roadmap

We propose a structured, 4-phase implementation plan:

### Phase 1: Governed Actuator Extension & Dispatch Handlers
* **Scope**: Implement live execution methods in `KubernetesExecutor` for the 4 canary actions. Extend `RollbackStateStore` for canary pre-execution states.
* **Files Likely to Change**:
  * `src/jarvis/execution/kubernetes_executor.py` (Add 4 execution methods and dispatch routing).
  * `src/jarvis/execution/controller.py` (Refine `ActionExecutor` protocol typing).
  * `src/jarvis/execution/rollback_state.py` (Support canary rollback state schemas).
* **Targeted Tests**: Unit test suite verifying each execution method under success, failure, timeout, and conflict.
* **Stop Condition**: All unit tests passing; zero cluster mutations; verified green test suite.

### Phase 2: Ingress Routing Actuation & Data-Plane Verification
* **Scope**: Enable NGINX Ingress on Minikube (`minikube addons enable ingress`). Implement live Ingress synthesis and patching in `NginxIngressCanaryAdapter`. Add active data-plane verification probe.
* **Files Likely to Change**:
  * `src/jarvis/canary/routing.py` (Implement live Kubernetes Ingress read/write/verify methods).
* **Targeted Tests**: Ingress reconciliation unit and integration tests; Minikube read-only verification.
* **Stop Condition**: Routing adapter correctly reports `REAL_WEIGHTED_TRAFFIC_SPLITTING` on Minikube; verified green test suite.

### Phase 3: Live Prometheus Telemetry Collector & Evidence Validation
* **Scope**: Implement `PrometheusTelemetrySourceAdapter` connecting to Prometheus HTTP API. Implement PromQL queries for 5xx error rate and p95 latency. Enforce freshness and sample count boundaries.
* **Files Likely to Change**:
  * `src/jarvis/canary/telemetry.py` (Implement `PrometheusTelemetrySourceAdapter`).
  * `src/jarvis/api/dependencies.py` (Wire real telemetry adapter into coordinator).
* **Targeted Tests**: Telemetry adapter tests covering normal response, empty response, high latency, skew, and network timeout.
* **Stop Condition**: Telemetry collector unit and integration tests passing; fail-closed behavior verified.

### Phase 4: End-to-End Governed Live Execution & Full System Verification
* **Scope**: Wire `CanaryRolloutCoordinator` to live `ExecutionController` dispatching to live `KubernetesExecutor`. Execute full live rollout progression and abort recovery on Minikube. Capture Playwright browser QA evidence.
* **Files Likely to Change**:
  * `src/jarvis/canary/coordinator.py` (Wire live actuator calls during rollout lifecycle).
  * `web/index.html` (Display live actuation badges and verified data plane status).
* **Targeted Tests**: Full repository pytest suite, live Minikube verification script, browser QA script.
* **Stop Condition**: Full test suite 100% green; live Minikube execution verified with zero cluster corruption; audit report produced.

---

## 11. Risks, Assumptions, and Unresolved Decisions

### 11.1 Identified Risks & Mitigations
1. **Cluster Resource Exhaustion on Minikube**:
   * *Risk*: Running multiple canary pods alongside existing baseline workloads could cause OOMKilled pods on Minikube.
   * *Mitigation*: Restrict canary replicas to 1 on Minikube (`replicas=1`); set conservative memory requests (`64Mi` - `128Mi`).
2. **Prometheus Scrape Interval Latency**:
   * *Risk*: Standard Prometheus scrape interval is 15s to 30s. Metrics queried immediately after traffic shift may reflect previous traffic state.
   * *Mitigation*: Enforce a minimum stage dwell time of 60 seconds before telemetry evaluation.
3. **Ingress Controller Webhook Delays**:
   * *Risk*: Admission webhook checks on Ingress objects may introduce transient delays or validation timeouts.
   * *Mitigation*: Implement exponential backoff retry in `KubernetesExecutor` on 409 Conflict or 503 Webhook Unavailable.

### 11.2 Assumptions
1. Minikube is running with Docker driver and has network access to pull standard images (`nginx`, `payment-service` mocks).
2. The operator authorizes enabling the `ingress` addon on Minikube during Phase 2 implementation.
3. Prometheus is either deployed in Minikube or accessible via a cluster service / port-forward.

### 11.3 Unresolved Decisions for Operator Review
1. **Ingress Addon Enablement**: Confirm authorization to run `minikube addons enable ingress` during Phase 2.
2. **Prometheus Architecture**: Decide whether to deploy a lightweight in-cluster Prometheus instance on Minikube or provide an external endpoint via environment configuration (`PROMETHEUS_ENDPOINT`).
3. **Traffic Generation for Verification**: When testing on Minikube, workloads have zero natural traffic. Confirm whether M8 should include a lightweight synthetic traffic generator script to produce $N \ge 30$ requests for live telemetry verification.

---

## 12. Measurable Acceptance Criteria

Milestone 8 will be accepted upon demonstrating the following measurable criteria:

1. **Actuator Completeness**: `KubernetesExecutor` successfully handles `DeployCanaryAction`, `ConfigureTrafficRoutingAction`, `PromoteCanaryAction`, and `AbortCanaryAction` without unhandled exceptions.
2. **Real Traffic Splitting**: Ingress resources configured on Minikube with verified `nginx.ingress.kubernetes.io/canary-weight` annotations matching requested stage weights.
3. **Telemetry Truthfulness**: Comparative telemetry accurately extracts error rates and latencies from live metrics with verified sample sufficiency ($N \ge 30$) and freshness ($<60\text{s}$). Stale or missing data fails closed.
4. **Governed Recovery Fidelity**: In an aborted rollout, 100% traffic is restored to baseline, canary resources are scaled to 0 and deleted, and baseline health is independently confirmed by `RecoveryEvaluator`.
5. **Zero Regressions**: 100% of existing tests continue to pass (test count $\ge 1,318$).
6. **Zero Unauthorized Mutations**: Intelligence components and UI layers remain 100% free of direct cluster mutation code.
