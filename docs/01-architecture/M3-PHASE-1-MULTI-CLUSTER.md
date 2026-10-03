# M3 Phase 1 — Multi-Cluster Production Hardening

**Status:** Complete & Green  
**Author:** DevOps Jarvis Core Team  
**Date:** October 2026  
**Checkpoint:** M3 Phase 1 Implementation  

---

## 1. Executive Objective

The objective of Milestone 3 Phase 1 is to remove the single-cluster architectural assumption from DevOps Jarvis, establishing a governed, deterministic **Multi-Cluster Execution and Routing Layer**.

The system treats cluster targets as first-class, typed domain entities and deterministically routes all authorized tasks and remediation actions to explicit target clusters while maintaining strict tenant isolation, immutable safety governance, simulation consistency, and credential protection.

### Fundamental Invariant

$$\text{LLM / RCA} \longrightarrow \text{IntentSchema} \longrightarrow \text{Deterministic Planner} \longrightarrow \text{Target Resolution} \longrightarrow \text{Risk} \longrightarrow \text{Policy} \longrightarrow \text{ExecutionController} \longrightarrow \text{KubernetesExecutor} \longrightarrow \mathbf{\text{AUTHORIZED TARGET CLUSTER}}$$

**Critical Guarantee:** Cluster selection is NEVER performed directly by the LLM or RCA engine. LLM prompt completions and diagnostic proposals are untrusted inputs that flow through deterministic target resolution, authorization gates, two-stage risk assessment, OPA policy evaluation, and simulation before any Kubernetes mutation occurs.

---

## 2. High-Level Architecture & Component Flow

```
                      ┌────────────────────────────────────────┐
                      │          LLM / RCA Proposal            │
                      │  (Untrusted Diagnostic Input / Intent) │
                      └───────────────────┬────────────────────┘
                                          │
                                          ▼
                      ┌────────────────────────────────────────┐
                      │         Deterministic Planner          │
                      │        (Abstract Action Specs)         │
                      └───────────────────┬────────────────────┘
                                          │
                                          ▼
                      ┌────────────────────────────────────────┐
                      │      Deterministic ClusterResolver     │
                      │ (Explicit Target / Env / Tenant Maps)  │
                      └───────────────────┬────────────────────┘
                                          │
                         [Ambiguity / Unauthorized Rejection]
                                          │
                                          ▼
                      ┌────────────────────────────────────────┐
                      │    Two-Stage Risk & OPA Policy Gate    │
                      │ (Cluster Blast Radius / Policy Rules)  │
                      └───────────────────┬────────────────────┘
                                          │
                                          ▼
                      ┌────────────────────────────────────────┐
                      │    Simulation Service (Same Target)    │
                      │ (Target Validated / Rollback Staged)   │
                      └───────────────────┬────────────────────┘
                                          │
                                          ▼
                      ┌────────────────────────────────────────┐
                      │          ExecutionController           │
                      │(Target Validation & Target Idempotency)│
                      └───────────────────┬────────────────────┘
                                          │
                                          ▼
                      ┌────────────────────────────────────────┐
                      │     KubernetesExecutor + Factory       │
                      │  (Credential Boundary & Client Routing)│
                      └───────────────────┬────────────────────┘
                                          │
                                          ▼
                      ┌────────────────────────────────────────┐
                      │      Authorized Target Cluster         │
                      │ (cluster-development / cluster-staging)│
                      └────────────────────────────────────────┘
```

---

## 3. Cluster Domain Model

Located in `src/jarvis/domain/cluster.py`, the `Cluster` model is a strictly typed Pydantic V2 domain model representing a registered Kubernetes target.

### Key Conceptual Attributes

- `cluster_id: str (UUID)`: Unique immutable identifier for the cluster.
- `tenant_id: str`: Owning tenant identifier (strict tenant boundary).
- `name: str`: Human-readable identifier within the tenant (regex `^[a-z0-9][a-z0-9_.-]{0,63}$`).
- `provider: str`: Kubernetes provider type (`minikube`, `kind`, `eks`, `gke`, `aks`, `k8s`).
- `environment: str`: Environment tier (`development`, `staging`, `production`, `jarvis-test`).
- `region: str`: Regional locality tag (e.g. `local`, `us-east-1`).
- `endpoint_ref: str`: Opaque reference to the cluster endpoint (e.g. `context://cluster-development`, `local://minikube`). Arbitrary raw external URLs and shell metacharacters are strictly prohibited.
- `credential_ref: str`: Reference to credentials within the credential boundary (e.g. `kubeconfig:cluster-development`, `vault:secret/k8s/cluster-staging`). Raw passwords, certificates, or tokens are prohibited.
- `namespace_policy: list[str]`: Explicit whitelist of permitted namespaces. If empty, defaults strictly to matching the cluster environment name.
- `enabled: bool`: Administrative kill-switch. Disabled clusters reject all executions immediately.
- `health_status: ClusterHealthStatus`: Evaluated cluster reachability (`HEALTHY`, `DEGRADED`, `UNREACHABLE`, `UNKNOWN`).
- `is_default: bool`: Deterministic tie-breaker for environment-scoped auto-resolution.
- `created_at`, `updated_at`: UTC timestamps.

### Security Invariants on the Domain Model

1. **No Raw Credentials in Storage:** Raw bearer tokens, kubeconfig YAML content, and private keys cannot be stored in `credential_ref`. Pydantic validators reject strings containing `apiVersion:`, `kind: Config`, `-----BEGIN`, or `token:`.
2. **No Arbitrary Remote Endpoints:** Endpoint references must use authorized prefixes (`context://`, `local://`, `k8s://`, `https://127.0.0.1`, `https://localhost`). Arbitrary remote URLs cannot be injected by callers.
3. **No Filesystem Traversal:** Credential references starting with `/`, `\`, or containing `..` are rejected.

---

## 4. Tenant-Scoped Cluster Registry

Located in `src/jarvis/cluster/repository.py`, `ClusterRepository` is an abstract protocol with implementations:
1. `PostgresClusterRepository`: Durable PostgreSQL repository backed by SQLAlchemy models and migrations.
2. `InMemoryClusterRepository`: Thread-safe, tenant-isolated memory adapter for unit testing.

### Tenant Scoping Guarantee

Every method on `ClusterRepository` requires an explicit, mandatory `tenant_id`:

```python
def get(self, cluster_id: str, *, tenant_id: str) -> Cluster | None: ...
def get_by_name(self, name: str, *, tenant_id: str) -> Cluster | None: ...
def list_for_tenant(self, *, tenant_id: str, environment: str | None = None, enabled_only: bool = False) -> list[Cluster]: ...
def register(self, cluster: Cluster) -> Cluster: ...
def update(self, cluster: Cluster) -> Cluster: ...
def set_enabled(self, cluster_id: str, *, tenant_id: str, enabled: bool) -> Cluster: ...
```

There is **no global `get_cluster(cluster_id)`** without tenant context. Cross-tenant access attempts return `None` or raise `ClusterNotFoundError`, ensuring tenant isolation.

### PostgreSQL Migration & Schema

Created in migration `alembic/versions/b2c3d4e5f6a7_create_cluster_registry.py` and defined in `src/jarvis/db/models.py` (`ClusterModel`):
- Table `clusters` with composite uniqueness on `(tenant_id, name)`.
- B-tree indexes on `tenant_id`, `environment`, `enabled`, and `cluster_id`.
- JSON-encoded `namespace_policy`.

---

## 5. Deterministic Cluster Resolution

Located in `src/jarvis/cluster/resolver.py`, the `ClusterResolver` resolves target clusters from incoming requests without allowing any heuristic or LLM-driven ambiguity.

### Resolution Precedence

When a request arrives with `ClusterResolutionRequest(tenant_id, environment, explicit_cluster_id, explicit_cluster_name, namespace, workload)`:

1. **Explicit `cluster_id`:** If supplied, verified that the cluster exists, belongs to `tenant_id`, is enabled, and is healthy.
2. **Explicit `cluster_name`:** If supplied, looked up for `tenant_id`, verified enabled and healthy.
3. **Tenant + Environment Matching:** If no explicit cluster was supplied, query all enabled clusters for `(tenant_id, environment)`.
   - If exactly **one** cluster matches $\longrightarrow$ Select it deterministically.
   - If multiple clusters match:
     - Check for an explicit `is_default=True` cluster. If exactly one default exists $\longrightarrow$ Select it.
     - Otherwise $\longrightarrow$ **REJECT** immediately with `AmbiguousClusterError`.
4. **No Matches:** If zero clusters match $\longrightarrow$ **REJECT** with `ClusterNotFoundError`.

### Anti-Ambiguity Guarantee

The resolver **NEVER** falls back to random selection, fuzzy matching, or LLM-guided arbitration. When multiple clusters match equally without a designated default, the operation is blocked and requires an explicit operator target.

---

## 6. Target Validation & Governance Integration

Located in `src/jarvis/execution/controller.py` and `src/jarvis/orchestration/service.py`:

Before any execution step is simulated or applied, the `ExecutionController` verifies:
- **Tenant Ownership:** Target cluster `tenant_id == task.tenant_id`.
- **Administrative State:** Cluster `enabled == True`.
- **Health State:** Cluster `health_status != ClusterHealthStatus.UNHEALTHY`.
- **Environment Conformance:** Action target environment matches cluster environment.
- **Namespace Whitelist:** Target namespace satisfies cluster `namespace_policy`.
- **Permitted Verbs & Workloads:** Action verb is allowed and target image belongs to `ALLOWED_IMAGE_REPOSITORIES`.

Any validation failure terminates the execution with a structured rejection (`TargetValidationError` or `ActionExecutionStatus.REJECTED`).

---

## 7. Execution Routing & Credential Boundary

Located in `src/jarvis/cluster/client_factory.py` and `src/jarvis/execution/kubernetes_executor.py`:

### Credential Boundary

The control plane does NOT pass raw tokens or kubeconfig files across API boundaries. Instead:
- `DefaultClusterClientFactory` resolves the opaque `credential_ref` (e.g. `kubeconfig:cluster-development`) and `endpoint_ref`.
- The factory constructs typed Python `kubernetes.client.ApiClient` instances using `kubernetes.config.new_client_from_config()`.
- The resulting typed `ApiClient` is injected directly into `KubernetesExecutor`.

### Executor Invariants

- **No Shell Execution:** `KubernetesExecutor` never executes `kubectl`, `sh`, `bash`, or external subprocesses.
- **No Kubeconfig Injection:** Users cannot supply kubeconfig file paths or override API server URLs.
- **Typed API Usage:** All mutations use typed `AppsV1Api` (`patch_namespaced_deployment`, `read_namespaced_deployment`).

---

## 8. Simulation Target Consistency

Located in `src/jarvis/execution/simulation.py`:

The `SimulationService` validates mutations against the exact resolved target cluster prior to execution:
- Target resolution occurs **before** simulation.
- Simulation records `target_cluster_id` and `target_cluster_name`.
- ExecutionController verifies that `execution_context.cluster_id == simulated_cluster_id`.
- Staged rollback snapshots are tagged with the resolved target cluster ID.

---

## 9. Durable Approval Context Persistence

Located in `src/jarvis/domain/task.py` and `src/jarvis/orchestration/service.py`:

When a high-risk task pauses for human approval (`AWAITING_APPROVAL`):
- The resolved `cluster_id` and `cluster_name` are persisted durably inside `task.execution_context`.
- When an operator approves the task (`POST /api/v1/approvals/{approval_id}/approve`), `M1OrchestrationService.resume_approved_task()` resumes from the saved execution context.
- The system **NEVER re-resolves** the cluster upon resumption. The task executes against the exact target cluster authorized at approval time.

---

## 10. Target-Aware Idempotency & Concurrency

Located in `src/jarvis/execution/controller.py` and `src/jarvis/execution/postgres_idempotency.py`:

Idempotency keys are explicitly scoped by the target cluster identity:

$$\text{Scoped Idempotency Key} = \text{cluster\_id} : \text{idempotency\_key}$$

A request targeting `tenant-a / cluster-development / nginx / restart` will NOT collide with or suppress a request targeting `tenant-a / cluster-staging / nginx / restart`.

---

## 11. Multi-Cluster Local Test Architecture

Local multi-cluster integration is verified against Minikube using distinct contexts:
1. `cluster-development`: Minikube context targeting development workloads (`jarvis-nginx-development:stable`).
2. `cluster-staging`: Minikube context targeting staging workloads (`jarvis-nginx-staging:stable`).

Workloads deployed to `cluster-development` cannot mutate workloads in `cluster-staging`, and cross-cluster isolation is verified deterministically in live end-to-end integration tests.

---

## 12. Security Invariants Verification Summary

| # | Security Invariant | Verification Test | Status |
|---|---|---|---|
| 1 | Cross-tenant cluster access rejected | `test_cross_tenant_cluster_access_rejected` | PASS |
| 2 | Disabled cluster rejected | `test_disabled_cluster_rejected` | PASS |
| 3 | Unauthorized environment rejected | `test_unauthorized_environment_rejected` | PASS |
| 4 | Unauthorized namespace rejected | `test_unauthorized_namespace_rejected` | PASS |
| 5 | Ambiguous cluster resolution rejected | `test_ambiguous_cluster_resolution_rejected` | PASS |
| 6 | Arbitrary cluster endpoint rejected | `test_arbitrary_cluster_endpoint_rejected` | PASS |
| 7 | Arbitrary credential reference rejected | `test_arbitrary_credential_reference_rejected` | PASS |
| 8 | User cannot inject kubeconfig path | `test_user_cannot_inject_kubeconfig_path` | PASS |
| 9 | User cannot inject Kubernetes API URL | `test_user_cannot_inject_kubernetes_api_url` | PASS |
| 10 | LLM output cannot directly select credentials | `test_llm_cannot_select_credentials` | PASS |
| 11 | Simulation cluster must equal execution cluster | `test_simulation_cluster_must_equal_execution_cluster` | PASS |
| 12 | Cluster A request cannot mutate cluster B | `test_cluster_a_request_cannot_mutate_cluster_b` | PASS |
| 13 | Cluster identity survives approval pause/resume | `test_cluster_identity_survives_approval_resume` | PASS |
| 14 | Cluster identity survives process restart | `test_cluster_identity_survives_process_restart` | PASS |
| 15 | Idempotency remains target-aware | `test_idempotency_remains_target_aware` | PASS |
| 16 | No shell or kubectl backdoor introduced | `test_no_shell_or_kubectl_backdoor` | PASS |
| 17 | No force-cluster query parameter exists | `test_no_force_cluster_parameter_exists` | PASS |

---

## 13. Future Cloud-Provider Integration (Roadmap)

While Phase 1 focuses on local multi-cluster environments (Minikube / Kind), the architecture establishes the foundation for future cloud providers:
- **EKS / GKE / AKS Credential Adapters:** The `ClusterClientFactory` can be extended with IAM / Workload Identity credential providers without altering `ExecutionController` or `KubernetesExecutor`.
- **Dynamic Cluster Discovery:** Future control planes can register cloud clusters via administrative APIs using provider references (e.g. `arn:aws:eks:...`).
- **Multi-Region Failover:** The `region` field in `Cluster` enables region-aware routing and multi-region disaster recovery in future milestones.
