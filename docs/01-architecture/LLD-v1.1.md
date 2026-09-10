# DevOps Jarvis — Low-Level Design v1.1

**Status:** APPROVED
**Supersedes:** LLD v1.0 (informal, produced in design session)
**Scope:** Milestone 1 — Natural-language Kubernetes deployment with full safety controls

---

## Architectural Invariant — Must Never Be Violated

```
LLM → IntentSchema → deterministic Planner → ActionSchema → Execution Controller → Tool → Infrastructure
```

- The LLM produces **IntentSchema only** — structured intent, not actions
- The **Planner is deterministic code**, clearly separated from the LLM
- The **Execution Controller only accepts typed, allowlisted ActionSchemas**
- **No component** may call subprocess, shell, os.system, or arbitrary kubectl
- **LLM confidence** is metadata only — never used for authorization or risk

---

## 1. Scope

This LLD covers the first vertical slice:

> Natural-language Kubernetes deployment request, processed safely through a full
> bounded-autonomy pipeline, ending in a verified cluster state change and complete
> audit trail.

---

## 2. Two-Stage Risk Assessment

### Stage 1 — Request-Level Risk Assessment (Pre-Planning)

**When:** After intent parsed. Before the planner runs.
**Input:** Parsed IntentSchema.
**Purpose:** Fast early gate — catch obviously dangerous requests before spending
compute on planning. Uses deterministic rules only.

**Output: `RequestRiskAssessment`**
```
risk_level:         LOW | MEDIUM | HIGH | CRITICAL
risk_reasons:       list[str]
block:              bool          # CRITICAL+block → reject immediately, no planner
requires_approval:  bool          # pre-flag, may be upgraded by Stage 2
metadata:           dict          # stored for observability, never used for auth
```

**Gate behavior:**
- CRITICAL + block=True → REJECTED immediately. Planner never runs.
- HIGH → Planner runs, approval pre-flagged.
- LOW/MEDIUM → Proceed normally.

**Important:** Deterministic rule engine, not an LLM call.

---

### Stage 2 — Plan-Level Risk Assessment (Post-Planning)

**When:** After planner generates full execution plan. Before policy engine.
**Input:** Complete list of ActionSchemas.
**Purpose:** Evaluate actual planned operations. Detect planner drift. Generate rollback plan.

**Output: `PlanRiskAssessment`**
```
overall_risk_level:     LOW | MEDIUM | HIGH | CRITICAL
per_step_risk:          list[StepRisk]
requires_approval:      bool
approval_reason:        str | null
plan_matches_intent:    bool     # False → REJECTED (planner overstepped)
rollback_feasible:      bool
rollback_plan:          list[ActionSchema] | null
aggregate_blast_radius: str
```

**Gate behavior:**
- `plan_matches_intent = False` → REJECTED (planner produced more than requested)
- CRITICAL at plan level → REJECTED
- HIGH → AWAITING_APPROVAL
- Rollback plan stored on Task before execution begins

**Important:** Deterministic rule engine, not an LLM call.

---

### Risk Level Definitions

| Level | Definition | Auto-execute? | Approval? |
|---|---|---|---|
| LOW | Reversible, non-production, limited blast radius | Yes | No |
| MEDIUM | Reversible, non-production or limited production scope | Yes (warning logged) | No |
| HIGH | Production, significant blast radius, or irreversible | No | Yes |
| CRITICAL | Destructive at scale, data loss risk, or prohibited | No | Blocked |

---

## 3. Execution Control Plane

### 3.1 The Core Security Rule

> The LLM and all agents must never produce, and the Execution Controller must never
> accept, arbitrary shell commands, arbitrary kubectl commands, or arbitrary API calls.

This is enforced by typed schemas and an allowlist — not by prompting.

### 3.2 ActionType Allowlist (Milestone 1)

```python
class ActionType(str, Enum):
    KUBERNETES_DEPLOY_WORKLOAD     = "kubernetes.deploy_workload"
    KUBERNETES_SCALE_WORKLOAD      = "kubernetes.scale_workload"
    KUBERNETES_ROLLBACK_WORKLOAD   = "kubernetes.rollback_workload"
    KUBERNETES_GET_WORKLOAD_STATUS = "kubernetes.get_workload_status"
    KUBERNETES_GET_POD_LOGS        = "kubernetes.get_pod_logs"
```

`SHELL_EXEC`, `KUBECTL_RAW`, `API_CALL_ARBITRARY` do not exist and cannot be added
without a code review and ADR update.

### 3.3 DeploymentAction Schema (Full Field Definition)

```python
class DeploymentAction(ActionSchema):
    # Inherited base fields
    schema_version:     str = "1.0"
    action_type:        ActionType = ActionType.KUBERNETES_DEPLOY_WORKLOAD
    action_id:          UUID
    task_id:            UUID
    tenant_id:          UUID
    idempotency_key:    str

    # Target identification
    cluster_id:         str     # references registered cluster — not raw kubeconfig
    namespace:          str     # must be in tenant's allowed namespace list
    workload_name:      str     # alphanumeric + hyphens, max 63 chars (K8s limit)

    # Image — validated fields, never raw string injection
    image_repository:   str     # must match allowlisted registries for this tenant
    image_tag:          str     # alphanumeric + hyphens + dots + colons only

    # Deployment parameters
    replicas:           int     # min 1, max from tenant policy (default max: 50)

    # Strategy — enum, not free text
    strategy:           DeploymentStrategy  # ROLLING | RECREATE
                                            # CANARY and BLUE_GREEN deferred

    # Rolling update parameters
    max_surge:          int | None = None
    max_unavailable:    int | None = None

    # Resource constraints (optional, validated if provided)
    cpu_request:        str | None = None   # regex: ^[0-9]+(m|)$
    cpu_limit:          str | None = None
    memory_request:     str | None = None   # regex: ^[0-9]+(Mi|Gi)$
    memory_limit:       str | None = None

    # Environment variables
    env_vars:           dict[str, str] | None = None
                        # keys: alphanumeric + underscore only
                        # values: strings, max length 1024
                        # max 20 entries
                        # NEVER inject secrets as values

    # Secret references (mounted by K8s — never exposed to LLM)
    secret_refs:        list[SecretRef] | None = None

    # Audit
    requested_by:       UUID
    rollback_action_id: UUID | None = None
```

### 3.4 Execution Controller Validation Steps (in order)

1. Schema validation — known type, passes Pydantic, supported schema_version
2. Action type allowlist — action_type exists in ActionType enum and tool registry
3. Identity and authorization — task_id belongs to tenant_id, user has permission
4. Target validation — cluster_id registered to tenant, namespace in allowed list
5. Resource validation — image_repository allowlisted, tag passes regex, replicas in bounds
6. Idempotency check — idempotency_key not seen before (return cached result if yes)
7. Task state check — parent task in EXECUTING state, previous step completed

Any failure → reject with structured error. Never skip a step.

### 3.5 Kubernetes Execution

Uses **Kubernetes Python client** — not subprocess kubectl. See ADR-003.

```
DeploymentAction (validated)
  → KubernetesTool.execute(action)
  → Constructs V1Deployment object from typed fields (no string interpolation)
  → AppsV1Api.create_namespaced_deployment() or patch_namespaced_deployment()
  → Returns typed ExecutionResult
  → Verification: poll until pods Running or timeout
```

---

## 4. LLM Confidence — Explicit Policy

**LLM self-reported confidence is NOT a security, authorization, or risk signal.**

It is stored in Task metadata only. It is never read by:
- Risk assessment (Stage 1 or Stage 2)
- Policy engine
- Execution Controller
- Approval logic

Code review must verify this. If confidence appears in a conditional that affects
authorization or execution — that is a bug.

---

## 5. Multi-Tenancy Model

### Important Distinction

**M1 implements a tenant-aware data model. It does NOT implement fully enforced
multi-tenant isolation.**

Specifically: Row-level security in Postgres is NOT enforced in M1. The code
uses tenant_id in queries, but there is no database-level guarantee preventing
a bug from cross-tenant reads. This is accepted and documented. Full isolation
must be implemented before multi-tenant go-live.

### Isolation Boundaries

| Boundary | M1 Implementation | Full Implementation (future) |
|---|---|---|
| Tenant | tenant_id on all records; single tenant in practice | RLS in Postgres; per-tenant OPA bundles |
| User | user_id scoped to tenant | Full RBAC per tenant |
| Project | Column reserved; not used in M1 | project_id groups clusters, tasks, policies |
| Credentials | Single cluster via env var | Per-tenant credential store (Vault) |
| Clusters | Single cluster; cluster registry model present | Multi-cluster per tenant; cluster_id lookup |
| Namespaces | Allowlist hardcoded in config | Per-tenant, per-cluster namespace policy |
| Tasks | tenant_id on Task table | enforced by RLS |
| Policies | Global OPA policies; tenant_id passed but unused | Per-tenant policy bundles |
| Audit | tenant_id on every AuditEntry | Query-level enforcement |
| Observability | tenant_id label on logs | Prometheus/Loki tenant isolation |
| Knowledge/RAG | Deferred entirely | Vector store entries scoped by tenant_id |

### Key Rule

> No component may perform a database query, Kubernetes operation, or audit write
> without a tenant_id in scope. A query without a tenant_id filter is a bug.

---

## 6. Trust Boundaries

Eight trust zones, each with explicit rules:

```
ZONE 0 — USER INPUT          Trust: ZERO
  All user input is potentially malicious.
  User prompt passed to LLM as DATA, not as INSTRUCTIONS.
  System prompt is controlled code only.

ZONE 1 — LLM                 Trust: LOW (untrusted output source)
  Output is always untrusted structured text.
  Never executed directly.
  Must pass Pydantic validation before use.
  Does NOT receive: credentials, kubeconfig, secrets.
  Does NOT produce: ActionSchemas, shell commands.
  Produces: IntentSchema JSON (validated before use).

ZONE 2 — PLANNER             Trust: MEDIUM (deterministic code, audited)
  Deterministic code — not an LLM call.
  Translates IntentSchema → list[ActionSchema].
  Constrained to produce only allowlisted ActionSchema types.
  Output fully logged before any further step.

ZONE 3 — POLICY ENGINE (OPA) Trust: HIGH (explicit versioned policy code)
  Versioned Rego policies in the repository.
  Decisions are deterministic and auditable.
  Every OPA decision is logged.

ZONE 4 — EXECUTION CONTROLLER Trust: HIGH (critical security boundary)
  Only accepts validated, allowlisted ActionSchema objects.
  Performs all 7 validation steps.
  Never accepts strings for execution.
  Never calls subprocess or shell.

ZONE 5 — INFRASTRUCTURE TOOLS Trust: HIGH (narrow, audited interfaces)
  Each tool accepts only its specific ActionSchema subtype.
  Constructs API calls from typed fields — no string interpolation.
  Tool calls fully logged (input + output + duration).

ZONE 6 — KUBERNETES          Trust: EXTERNAL (external system)
  K8s API responses validated before trusting.
  Service account has minimal namespace-scoped RBAC.
  Verification step confirms actual cluster state.

ZONE 7 — AUDIT SYSTEM        Trust: HIGHEST (append-only)
  Entries written before and after every state transition.
  No UPDATE or DELETE path exists in audit code.
  Full payload stored: tenant_id, user_id, task_id, correlation_id.
```

---

## 7. Task State Machine

### Complete States

```
RECEIVED → PARSING_INTENT → INTENT_PARSED → ASSESSING_REQUEST_RISK
  → REQUEST_RISK_ASSESSED → PLANNING → PLAN_READY
  → ASSESSING_PLAN_RISK → PLAN_RISK_ASSESSED
  → CHECKING_POLICY → POLICY_PASSED
  → AWAITING_APPROVAL (if HIGH risk) → [APPROVED | REJECTED | APPROVAL_EXPIRED]
  → SIMULATING → SIMULATION_PASSED
  → EXECUTING → VERIFYING → SUCCESS

Failure paths:
  PARSING_INTENT → INTENT_FAILED (retry up to max_intent_retries=2)
  PLANNING → PLANNING_FAILED (terminal)
  CHECKING_POLICY → REJECTED (terminal)
  SIMULATING → SIMULATION_FAILED (terminal)
  EXECUTING → ROLLING_BACK → ROLLED_BACK (terminal)
           → EXECUTION_TIMED_OUT → ROLLING_BACK
  VERIFYING → ROLLING_BACK
  ROLLING_BACK → ROLLBACK_TIMED_OUT → ROLLBACK_FAILED (terminal — alert human)
              → PARTIALLY_EXECUTED (terminal — partial work done and undone)

Cancellation:
  Any non-terminal state before EXECUTING → CANCELLED

Terminal states:
  SUCCESS, REJECTED, FAILED, CANCELLED, APPROVAL_EXPIRED,
  PLANNING_FAILED, SIMULATION_FAILED, ROLLED_BACK,
  PARTIALLY_EXECUTED, ROLLBACK_FAILED
```

### Timeouts (configurable)

| Stage | Default |
|---|---|
| Intent parse | 30 seconds per attempt |
| Planning | 10 seconds |
| Approval | 4 hours |
| Simulation | 60 seconds |
| Execution (total) | 10 minutes |
| Per step | 60 seconds |
| Rollback (total) | 5 minutes |

### Crash Recovery

- All transitions persisted to Postgres BEFORE the associated action executes
- On restart: tasks in non-terminal, non-waiting states → FAILED with crash recovery reason
- Tasks in AWAITING_APPROVAL: left alone (approval window continues)
- Idempotency keys prevent re-execution of completed steps

---

## 8. LLM Provider Abstraction

Real LLM API calls are NOT required for development or CI testing.

```python
class BaseLLMProvider(ABC):
    async def complete(self, prompt: str, response_model: type[T]) -> T: ...

class AnthropicProvider(BaseLLMProvider): ...   # Real — integration tests only
class MockLLMProvider(BaseLLMProvider):  ...    # Deterministic — default for dev/CI
```

The mock provider returns configurable, deterministic responses for known prompt patterns.
It does not make network calls. All unit and integration tests use the mock by default.
Real provider tests are in `tests/integration/` and require `ANTHROPIC_API_KEY` env var.

---

## 9. Kubernetes Service Account

Even in the local M1 environment: namespace-scoped Role + RoleBinding only.

```yaml
# Role — grants minimum required permissions only
rules:
  - apiGroups: ["apps"]
    resources: ["deployments", "replicasets"]
    verbs: ["get", "list", "watch", "create", "update", "patch"]
  - apiGroups: [""]
    resources: ["pods", "pods/log"]
    verbs: ["get", "list", "watch"]
```

Does NOT grant: delete, cluster-wide access, secret access, RBAC modification,
node access, or cross-namespace access.

---

## 10. Milestone 1 Security Boundary

### What IS covered

- JWT authentication on all API endpoints
- tenant_id on all database records
- LLM receives no credentials, secrets, or raw cluster details
- Execution Controller enforces typed ActionSchema allowlist
- Two-stage risk assessment (deterministic)
- OPA policy check
- Kubernetes Python client with namespace-scoped service account
- Append-only audit log with correlation IDs
- No subprocess/shell execution anywhere in the codebase (enforced by linter)
- All secrets via environment variables

### What is NOT production-ready in M1

| Gap | Severity | When to address |
|---|---|---|
| No secrets manager (env vars only) | HIGH | Phase 2 — Vault |
| Postgres RLS not enforced | MEDIUM | Before multi-tenant go-live |
| No TLS cert validation configured | HIGH | Before real cluster connection |
| No rate limiting | MEDIUM | Before external exposure |
| No prompt injection hardening beyond basic sanitization | HIGH | M1 Phase 2 |
| OPA policies are global not per-tenant | MEDIUM | Before multi-tenant go-live |
| No image signature verification | HIGH | Before production cluster connection |
| No audit log tamper detection | MEDIUM | Phase 2 |
| Single LLM provider, no fallback | LOW | Phase 2 |

---

## 11. API Contracts

```
POST   /api/v1/tasks
       Body: { "prompt": str, "context": { "namespace": str, "environment": str } }
       Response: { "task_id": UUID, "status": "RECEIVED", "correlation_id": UUID }

GET    /api/v1/tasks/{task_id}
       Response: { task_id, status, intent, plan, risk_level, created_at, updated_at }

GET    /api/v1/tasks/{task_id}/audit
       Response: [ { event_type, actor, timestamp, payload }, ... ]

POST   /api/v1/approvals/{approval_id}/approve
       Body: { "approver_id": UUID, "comment": str }

POST   /api/v1/approvals/{approval_id}/reject
       Body: { "approver_id": UUID, "reason": str }

GET    /health
       Response: { "status": "ok", "version": str }

GET    /metrics
       Prometheus text format
```

---

## 12. Repository Structure

```
devops-jarvis/
├── src/
│   ├── api/                   FastAPI app, routes, middleware
│   ├── intent/                LLM prompt, response parsing, schema validation
│   ├── planner/               Deterministic planner (SEPARATE from LLM)
│   ├── risk/                  Two-stage risk assessment (deterministic rules)
│   ├── policy/                OPA integration + Rego policies
│   ├── approval/              Human-in-the-loop approval handler
│   ├── execution/             Execution Controller + tool registry + tools
│   ├── tasks/                 Task state machine + Postgres persistence
│   ├── audit/                 Append-only audit logger
│   ├── llm/                   LLM provider abstraction (mock + real providers)
│   ├── db/                    Database models + migrations (Alembic)
│   └── observability/         Structured logging + metrics + tracing
├── tests/
│   ├── unit/                  Pure unit tests, no I/O
│   ├── integration/           Integration tests with mocked external dependencies
│   └── scenarios/             Named end-to-end scenarios
├── infra/
│   ├── k8s/dev-cluster/       Local Kind/k3d cluster config + RBAC manifests
│   └── opa/                   OPA server config
└── docs/
```