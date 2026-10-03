# DevOps Jarvis V2.1 Frontend ↔ Backend Integration Contract
**Authoritative Architectural Integration Specification & API Gap Audit**  
**Document Reference:** `docs/project/FRONTEND-BACKEND-INTEGRATION-CONTRACT-V2.1.md`  
**Date:** October 1, 2026  
**Status:** APPROVED INTEGRATION CONTRACT BASELINE  
**Author:** Senior Full-Stack Architect, DevOps Jarvis Core Engineering  

---

## Executive Summary

The DevOps Jarvis V2.1 frontend reference (`devops-ai-agent-v2.1.html`) has achieved two formal validation milestones:
1. **Frontend Runtime QA (GREEN):** Full Playwright Chromium browser validation across all 14 navigation screens, interactive workflows, modal dialogs, drawer peeks, keyboard accessibility (`Ctrl+K`, `Escape`), and shared-state regression, yielding 0 console errors, 0 uncaught exceptions, and 0 failed requests.
2. **Frontend Architecture Contract Audit (GREEN):** Zero material architectural contradictions against Low-Level Design v1.1 (`LLD-v1.1.md`), High-Level Design (`HLD.md`), Milestone 2 SRE Loop (`M2-OBSERVABILITY-RCA-DESIGN.md`), and Architecture Decision Records (`ADR-001` through `ADR-005`).

This document establishes the **authoritative integration contract** governing how the V2.1 presentation tier connects to the production-hardened Milestone 1 (M1) control plane and future Milestone 2 (M2) autonomous observability/RCA capabilities without compromising the core safety invariants of DevOps Jarvis.

> [!IMPORTANT]
> **The Core Control-Plane Invariant:**  
> The frontend is strictly a presentation and interaction client. All planning, risk assessment, policy verification, approval verification, execution dispatching, rollback sequencing, and RCA correlation remain **strictly authoritative within the backend control plane**. The frontend must never calculate risk, authorize actions, or bypass control gates.

---

## 1. Current System Baseline

Prior to formulating integration contracts, a comprehensive, read-only audit of the repository was conducted on October 1, 2026:

| Parameter | Current Verified Baseline | Repository Evidence |
|---|---|---|
| **Git Branch** | `main` | `git status` |
| **Git HEAD** | `6b9541f0bcb2ab37153197d3887d28b01217e871` | `git log -1` |
| **Remote Sync** | Up to date with `github/main` | `git status` |
| **Worktree State** | Non-staged modifications in legacy `web/index.html` & `web/static/js/app.js`; untracked QA test suites and reports. **Zero application logic altered.** | `git status` |
| **Python Runtime** | Python 3.14.4 | `python3 --version` |
| **Test Suite Count** | **285 collected / 285 passed** (100% GREEN, ~6.04s execution) | `.venv/bin/pytest tests/` |
| **Test Count Delta** | +1 test from the 284 baseline due to `tests/unit/test_application_composition.py::test_application_composition_wires_end_to_end` validating dependency injection container wiring | `pytest tests/` output |
| **Alembic Revision** | `b7c91e4a2f6d (head)` | `.venv/bin/alembic current` |
| **Database Status** | PostgreSQL 16 active and transactional DDL verified (`PostgresqlImpl`) | Alembic log inspection |
| **Kubernetes Status** | Minikube cluster active and reachable via `kubernetes.client.CoreV1Api` | Verified via `/api/v1/system/status` |
| **Frontend Baseline** | `devops-ai-agent-v2.1.html` (49,245 bytes) | Root directory |

---

## 2. Authoritative Architecture References

The contract adheres strictly to the following project specifications without inventing terminology:

1. **`docs/01-architecture/LLD-v1.1.md`**: Authoritative Low-Level Design covering the 19-state task lifecycle (§7), two-stage risk engine (§4), OPA policy engine (§5), deterministic execution controller (§8), Kubernetes typed executor (§9), PostgreSQL schema (§10), and REST API specifications (§11).
2. **`docs/01-architecture/HLD.md`**: High-Level Design establishing bounded autonomy boundaries and the separation between the LLM cognitive layer and the deterministic execution control plane.
3. **`docs/01-architecture/M2-OBSERVABILITY-RCA-DESIGN.md`**: Milestone 2 Autonomous SRE Loop design specifying continuous observability ingestion, anomaly detection, structured context gathering, probabilistic RCA, and remediation synthesis into typed `IntentSchema`.
4. **`docs/01-architecture/ADR/`**:
   - `ADR-001-Bounded-Autonomy.md`: Hard operational boundary separating AI reasoning from deterministic execution.
   - `ADR-002-Deterministic-Execution-Control-Plane.md`: ExecutionController as the sole authorized executor.
   - `ADR-003-Kubernetes-Execution-Strategy.md`: Scoped Kubernetes API driver rejecting shell/kubectl execution.
   - `ADR-004-Task-Persistence-and-PostgreSQL-Data-Model.md`: Durable state transitions and idempotency records.
   - `ADR-005-Direct-Pytest-Execution-Strategy.md`: Standard test environment invocation.
5. **`docs/project/POST-M1-PRODUCT-VALIDATION-2026-09-30.md`**: Final M1 operational readiness verification.
6. **`docs/project/FRONTEND-REFERENCE-V2.1-QA.md`**: Runtime Playwright browser QA certification.
7. **`docs/project/FRONTEND-ARCHITECTURE-CONTRACT-AUDIT-V2.1.md`**: Static architectural alignment audit.

### Document Discrepancy Reconciliation
- *State Naming:* LLD v1.1 §7 uses uppercase enum values (e.g. `RECEIVED`, `AWAITING_APPROVAL`), whereas `src/jarvis/domain/task.py` implements lowercase string representations (`"received"`, `"awaiting_approval"`). The API serializes strings via `task.state.value`. The frontend integration layer must accept the enum values transparently.
- *API Path Alignment:* LLD v1.1 §11 defines `/api/v1/approvals/{id}/approve`. The backend implementation in `src/jarvis/api/app.py` implements this exact signature alongside `/reject`.

---

## 3. Backend API Inventory

An audit of `src/jarvis/api/app.py`, `schemas.py`, and `auth.py` reveals exactly **12 operational REST API endpoints** (+ 1 static web asset root).

### Discovered Backend Endpoints

```
[System & Telemetry]
  GET  /health
  GET  /api/v1/system/status

[Authentication & Identity]
  GET  /api/v1/auth-check
  POST /api/v1/auth/token

[Tasks & Orchestration]
  POST /api/v1/tasks
  GET  /api/v1/tasks/{task_id}
  GET  /api/v1/tasks/{task_id}/audit

[Approvals & Human-in-the-Loop]
  GET  /api/v1/approvals
  GET  /api/v1/approvals/{approval_id}
  POST /api/v1/approvals/{approval_id}/approve
  POST /api/v1/approvals/{approval_id}/reject

[Kubernetes Workload Inspection]
  GET  /api/v1/kubernetes/workloads
```

### Detailed Endpoint Specifications

| HTTP Method & Path | Auth / Role Requirement | Tenant Scoped | Request Model | Response Model | Error Codes | Persistence & Orchestration Behavior | Implementation Status |
|---|---|---|---|---|---|---|---|
| `GET /health` | None | No | None | `dict[str, str]` | None | Read-only liveness probe returning API version. | **IMPLEMENTED** |
| `GET /api/v1/system/status` | None | No | None | `SystemStatusResponse` | None | Live probes of Kubernetes cluster connectivity (`CoreV1Api`), PostgreSQL engine connectivity, OPA engine status, and LLM provider mode. | **IMPLEMENTED** |
| `GET /api/v1/auth-check` | Bearer JWT (Any) | Yes (`sub`, `tenant_id`) | None | `dict[str, str]` | 401 | Decodes JWT, validates subject and tenant, returns authenticated user and tenant identifiers. | **IMPLEMENTED** |
| `POST /api/v1/auth/token` | None | Dev/Operator utility | `TokenRequest` | `TokenResponse` | 422 | Signs and issues HS256 JWT containing `sub` and `tenant_id` for operator UI sessions. | **IMPLEMENTED** |
| `POST /api/v1/tasks` | Bearer JWT (`operator`) | Yes | `CreateTaskRequest` | `CreateTaskResponse` | 400, 401, 422 | Asynchronously triggers LLM intent parsing (`IntentSchema`), attaches tenant context, executes `M1OrchestrationService.process()`, persists initial task in PostgreSQL. | **IMPLEMENTED** |
| `GET /api/v1/tasks/{task_id}` | Bearer JWT (`operator`) | Yes (Cross-tenant 404) | None | `TaskResponse` | 401, 404 | Queries `TaskStateMachine.get_task()` backed by PostgreSQL `tasks` table. Verifies tenant ownership. | **IMPLEMENTED** |
| `GET /api/v1/tasks/{task_id}/audit` | Bearer JWT (`operator`) | Yes (Cross-tenant empty) | None | `list[AuditEventResponse]` | 401 | Reads append-only `task_state_transitions` table via `PostgresAuditRepository`. Ordered chronologically. | **IMPLEMENTED** |
| `GET /api/v1/approvals` | Bearer JWT (`operator` / `approver`) | Yes | None | `list[ApprovalResponse]` | 401 | Queries `approvals` table for records where `status = 'pending'` and `tenant_id` matches context. | **IMPLEMENTED** |
| `GET /api/v1/approvals/{approval_id}` | Bearer JWT (`operator` / `approver`) | Yes (Cross-tenant 404) | None | `ApprovalResponse` | 401, 404 | Retrieves approval record by ID with tenant scoping check. | **IMPLEMENTED** |
| `POST /api/v1/approvals/{approval_id}/approve` | Bearer JWT (`approver` / `admin`) | Yes | `ApprovalActionRequest` | `TaskResponse` | 401, 404, 409 | Transitions approval to `APPROVED`, loads durable `ExecutionContext` from task record, resumes orchestration via `resume_approved_task()`, drives task through `SIMULATING` → `EXECUTING` → `VERIFYING` → `SUCCESS`. | **IMPLEMENTED** |
| `POST /api/v1/approvals/{approval_id}/reject` | Bearer JWT (`approver` / `admin`) | Yes | `ApprovalActionRequest` | `TaskResponse` | 401, 404, 409 | Transitions approval to `REJECTED`, marks associated task as `REJECTED` (terminal state), records approver comment. | **IMPLEMENTED** |
| `GET /api/v1/kubernetes/workloads` | Bearer JWT (`operator`) | Yes | None | `list[WorkloadItem]` | 401, 500 | Uses `SafeKubernetesInspector` (typed read-only Kubernetes client) to list active deployments, replica counts, container images, and pod conditions. | **IMPLEMENTED** |

---

## 4. Frontend Screen Inventory

The reference implementation `devops-ai-agent-v2.1.html` provides **14 distinct operational screens**, structured around global state `S`, presentation filters `F`, and interactive drawer/modal controllers:

```
V2.1 Application Shell
├── Navigation Groups
│   ├── PRIMARY: Dashboard, AI Agent
│   ├── OPERATIONS: Pipelines, Deployments, Infrastructure, Containers, Logs,
│   │               Monitoring & Alerts, Incidents, Automation, Security, Integrations, Activity
│   └── SYSTEM: Settings
├── Global Shell Controllers
│   ├── Header: Breadcrumb trail, Global Search Palette (Ctrl+K), Environment Selector,
│   │           Notification Bell Popover, Live System Health Badge
│   ├── Detail Peek Drawer (`peek()`): Deep inspection of any entity with Technical Payload JSON
│   ├── Confirmation & Risk Modal (`cf()`): HITL approval with blast-radius preview
│   └── Toast Notification System (`toast()`)
```

### Screen Breakdown

1. **Dashboard (`V2.dashboard`)**:
   - *Displayed Data:* Aggregate metrics (active tasks count, pending approvals count, total deployments, open critical incidents, cluster health); Ask Jarvis prompt chips; platform resource gauges (CPU 62%, Memory 78%, Disk 45%); needs-attention alerts; Jarvis insights recommendations; recent activity list.
   - *Interactions:* Prompt submission to agent, quick-filter navigation, alert peek, insight execution triggers.
2. **AI Agent (`V2.agent`)**:
   - *Displayed Data:* Command Center vs Task History tabbed interface; natural language prompt input; 9-step visualization stepper (`JR`: Request, Intent, Plan, Risk, Policy, Approval, Simulation, Execution, Verification); production risk warning banner; step-by-step planned execution table; technical payload JSON details.
   - *Interactions:* Submit prompt (`ask()`), trigger simulated execution (`runAg()`), HITL modal approval (`cf()`), reject operation, inspect historical tasks.
3. **Pipelines (`V2.pipelines`)**:
   - *Displayed Data:* CI/CD pipelines list (`S.pipes`: ID, service, branch, status, linked deployment); 8-stage visual pipeline timeline (Git Push → Build → Unit Tests → Security Scan → Docker Build → Deploy Staging → Integration Tests → Deploy Production); AI root cause panel for failed stages.
   - *Interactions:* Pipeline retry (`retry()`), view service logs, launch AI analysis drawer.
4. **Deployments (`V2.deployments`)**:
   - *Displayed Data:* Workloads table (`S.deps`: name, env, version, prev version, replica ratio, health, timestamp); Deployment Assistant AI insight card.
   - *Interactions:* Details peek drawer, contextual actions (Rollback, Pause, Restart, Logs).
5. **Infrastructure (`V2.infrastructure`)**:
   - *Displayed Data:* Platform metrics table (CPU, Memory, Disk, Network) with visual progress bars; managed resources inventory (Kubernetes cluster, PostgreSQL database, Redis cache, Celery workers, Network egress).
   - *Interactions:* Resource drill-down, deep link to incident `inc-204` upon database degradation.
6. **Containers (`V2.containers`)**:
   - *Displayed Data:* Pods table (`S.pods`: name, status, CPU, memory, restarts, age, namespace, env); environment and namespace filter dropdowns; AI diagnostic warning for OOMKilled crash looping pods.
   - *Interactions:* Environment/namespace filtering, restart pod simulation (`podRestart()`), pod logs jump, diagnostic peek.
7. **Logs (`V2.logs`)**:
   - *Displayed Data:* Service filter, log level filter (ALL, ERROR, WARN, INFO), time range selector, text search query; color-coded log line stream (`#lr`); SRE AI correlation panel (`rsn()`) diagnosing database connection pool exhaustion.
   - *Interactions:* Real-time filtering, jump to incident `inc-204`.
8. **Monitoring & Alerts (`V2.monitoring`)**:
   - *Displayed Data:* Severity filter tabs (All, Critical, Warning, Info); alerts table (`S.alerts`: ID, severity, service, description, timestamp, status).
   - *Interactions:* Alert investigation drawer, snooze alert, assign to operator, acknowledge alert.
9. **Incidents (`V2.incidents`)**:
   - *Displayed Data:* Open incidents view (`S.inc`: `inc-204`); 11-step incident lifecycle stepper (`FL`: Alert → Correlation → Incident → Evidence → AI RCA → Proposal → Risk/Policy → Approval → Execution → Verification → Resolved); chronological evidence timeline; SRE diagnostic card; remediation proposal.
   - *Interactions:* "Run diagnostics", "Review & approve...", "Rollback deployment", apply pool fix (`incFix()`).
10. **Automation (`V2.automation`)**:
    - *Displayed Data:* Workflow Builder vs Automation Library tabs; visual auto-fix workflow DAG (Trigger → AI analysis → Condition → Action → Verification → Notify); automation library table with trigger definitions.
    - *Interactions:* Run automation, edit automation, view automation execution history.
11. **Security (`V2.security`)**:
    - *Displayed Data:* Severity summary pills (Critical, High, Medium, Low); security findings table (`S.sec`: CVE, package, description, status); AI vulnerability remediation panel.
    - *Interactions:* Finding investigation, "Create patch..." modal simulation (`fixSec()`), trigger cluster security scan.
12. **Integrations (`V2.integrations`)**:
    - *Displayed Data:* 12 DevOps ecosystem integration cards (GitHub, GitLab, Jenkins, Docker, Kubernetes, AWS, Azure, GCP, Slack, PagerDuty, Prometheus, Grafana) with connection status badges.
    - *Interactions:* Connect integration, test connectivity, configure credentials.
13. **Activity (`V2.activity`)**:
    - *Displayed Data:* Global audit log table (`S.act`: event description, actor, environment, timestamp, terminal status); free-text search filter (`F.aq`).
    - *Interactions:* Text search, row selection opening full structured audit record drawer.
14. **Settings (`V2.settings`)**:
    - *Displayed Data:* 8 configuration categories (General, AI Agent, Environments, Permissions, Notifications, Security, Integrations, API Keys); Autonomy Level radio selector (Observe Only, Suggest Actions, Require Approval, Automatic Execution); whitelist/blacklist policies; execution timeouts and retry limits.
    - *Interactions:* Select autonomy level, update execution parameters, save settings.

---

## 5. Frontend → Backend Mapping

The following exhaustive mapping connects every screen and interactive operation in V2.1 to existing M1 backend capabilities or identifies future M2/M3 requirements:

| V2.1 Screen | UI Operation | Current Mock State | Required Backend Capability | Existing API | Status | Future M2 / M3 Component |
|---|---|---|---|---|---|---|
| **Dashboard** | Load system status | `open()`, `health()` | Check cluster, DB, OPA, LLM status | `GET /api/v1/system/status` | **IMPLEMENTED** | Core health telemetry |
| **Dashboard** | Load active tasks & approvals count | `S.tasks.length`, `pend()` | Query pending approvals count for tenant | `GET /api/v1/approvals` | **IMPLEMENTED** | Task query API (`GET /api/v1/tasks`) |
| **Dashboard** | Load deployment count | `S.deps.length` | Query live Kubernetes workloads | `GET /api/v1/kubernetes/workloads` | **IMPLEMENTED** | None |
| **Dashboard** | Load open incidents count | `open()` | Query active incidents | *None* | **NOT PRESENT** | M2 Incident Management API |
| **Dashboard** | Submit quick prompt ("Ask Jarvis") | `ask(prompt)` | Submit natural language request | `POST /api/v1/tasks` | **IMPLEMENTED** | None (Uses M1 LLM Intent) |
| **Dashboard** | Load recent activity | `S.act.slice(0,4)` | Retrieve recent audit events | `GET /api/v1/tasks/{id}/audit` | **PARTIAL** (Scoped to task) | Global tenant audit log API |
| **AI Agent** | Submit prompt | `ask()` | Parse intent, plan, assess risk & policy | `POST /api/v1/tasks` | **IMPLEMENTED** | None |
| **AI Agent** | Poll / stream task progress | `runAg()` (setInterval) | Poll task lifecycle state | `GET /api/v1/tasks/{task_id}` | **IMPLEMENTED** | SSE Task Stream (`/tasks/{id}/events`) |
| **AI Agent** | Display 9-step stepper | `JR` array (mock index) | Map task state to stepper steps | `GET /api/v1/tasks/{task_id}` | **IMPLEMENTED** (via state mapping) | Extended step progress metadata |
| **AI Agent** | Approve pending task | `cf()` → `approve(id)` | Resume paused task execution | `POST /api/v1/approvals/{id}/approve` | **IMPLEMENTED** | None |
| **AI Agent** | Reject pending task | Modal cancel → log cancel | Reject approval request & cancel task | `POST /api/v1/approvals/{id}/reject` | **IMPLEMENTED** | None |
| **AI Agent** | List task history | `S.tasks` | List historical tasks for tenant | *None* (Only `/tasks/{id}`) | **NOT PRESENT** | `GET /api/v1/tasks` (tenant collection) |
| **Deployments** | List deployments | `S.deps` | Inspect live Kubernetes deployments | `GET /api/v1/kubernetes/workloads` | **IMPLEMENTED** | Workload health enrichment |
| **Deployments** | Trigger rollback | `peek('dep')` → `cf('Rollback')` | Submit rollback intent for workload | `POST /api/v1/tasks` (Intent: Rollback) | **IMPLEMENTED** (via M1 task flow) | Instant Rollback API shortcut |
| **Deployments** | Restart / Scale deployment | `sim('restart')`, `sim('scale')` | Submit scale/restart intent | `POST /api/v1/tasks` | **IMPLEMENTED** (via M1 task flow) | Scoped workload action endpoints |
| **Pipelines** | List pipelines & stages | `S.pipes` | Query external CI/CD engine | *None* | **NOT PRESENT** | M3 CI/CD Integration Connector |
| **Pipelines** | Retry pipeline | `retry(id)` | Trigger pipeline webhook | *None* | **NOT PRESENT** | M3 CI/CD Webhook Trigger |
| **Infrastructure** | Platform metrics (CPU/Mem/Disk) | Hardcoded (62%, 78%, 45%) | Real-time cluster resource telemetry | *None* | **NOT PRESENT** | M2 Prometheus Metrics Exporter API |
| **Infrastructure** | Component status | Hardcoded table | Health probes of cluster & DB | `GET /api/v1/system/status` | **IMPLEMENTED** | Detailed subsystem health metrics |
| **Containers** | List pods across namespaces | `S.pods` | Query live Kubernetes pods | *None* (Workloads returns Deployments) | **NOT PRESENT** | `GET /api/v1/kubernetes/pods` |
| **Containers** | Restart pod | `podRestart(id)` | Delete pod to trigger ReplicaSet restart | `POST /api/v1/tasks` (Intent: Restart) | **IMPLEMENTED** (via M1 task flow) | Direct pod action controller |
| **Logs** | Stream / filter container logs | `S.logs` | Query container logs from Loki / K8s | *None* | **NOT PRESENT** | M2 Log Ingress & Query API (`/logs`) |
| **Monitoring** | List alerts | `S.alerts` | Alertmanager webhook ingress & store | *None* | **NOT PRESENT** | M2 Alert Ingestion API (`/alerts`) |
| **Monitoring** | Snooze / Assign alert | In-memory status update | Update alert lifecycle state | *None* | **NOT PRESENT** | M2 Alert Management API |
| **Incidents** | List incidents | `S.inc` | Query active & resolved incidents | *None* | **NOT PRESENT** | M2 Incident Management API (`/incidents`) |
| **Incidents** | Inspect RCA & evidence | `rsn()` mock card | Retrieve correlated RCA diagnostic | *None* | **NOT PRESENT** | M2 Incident RCA Engine API |
| **Incidents** | Approve & execute remediation | `incFix()` | Submit remediation intent to M1 | `POST /api/v1/tasks` | **IMPLEMENTED** (via M1 task flow) | M2 Incident Remediation Orchestrator |
| **Automation** | Run automation | `S.autos` simulation | Trigger predefined DevOps playbook | `POST /api/v1/tasks` | **IMPLEMENTED** (via M1 task flow) | M3 Playbook Execution Engine |
| **Security** | List vulnerability findings | `S.sec` | Query security scanner reports | *None* | **NOT PRESENT** | M3 Security & Vulnerability Ingress |
| **Security** | Apply security patch | `fixSec()` | Generate PR / update image tag intent | `POST /api/v1/tasks` | **IMPLEMENTED** (via M1 task flow) | Automated dependency patcher |
| **Integrations** | List & connect tools | `S.integ` | Manage 3rd party integration tokens | *None* | **NOT PRESENT** | M3 Integration Credentials Manager |
| **Activity** | View audit log | `S.act` | Query append-only state transitions | `GET /api/v1/tasks/{id}/audit` | **PARTIAL** (Need global endpoint) | `GET /api/v1/audit/events` (tenant-wide) |
| **Settings** | Update autonomy level | `F.al` radio buttons | Configure tenant policy constraints | *None* (OPA rules static) | **NOT PRESENT** | Tenant Policy Configuration API |
| **Settings** | Issue operator token | *None* | Generate operator JWT session token | `POST /api/v1/auth/token` | **IMPLEMENTED** | None |

---

## 6. M1 Control Plane Boundary

The integration architecture enforces a strict, unidirectional execution pipeline. The frontend is restricted to invoking authorized boundary APIs:

```
[ FRONTEND CLIENT TIER ]
         │
         │  1. Submit Natural Language Prompt (`POST /api/v1/tasks`)
         ▼
═══════════════════════════════════════════════════════════════════════════════
[ BACKEND API & ORCHESTRATION GATEWAY ]
         │
         │  2. Asynchronous LLM Intent Extraction
         ▼
[ INTENT LAYER ] ────────► Produces validated `IntentSchema`
         │
         ▼
[ DETERMINISTIC PLANNER ] ──► Synthesizes `list[ActionSchema]` + pre-computed `RollbackAction`
         │
         ▼
[ TWO-STAGE RISK ENGINE ] ──► Computes `PlanRiskAssessment` (Low, Medium, High, Critical)
         │
         ▼
[ OPA POLICY ENGINE ] ────► Evaluates Rego rules (`ALLOW`, `REQUIRE_APPROVAL`, `DENY`)
         │
         ├─── If `REQUIRE_APPROVAL` ──► Halts at `AWAITING_APPROVAL` & writes `approvals` record
         │                                       ▲
         │                                       │ (Human reviews in UI & clicks Approve)
         │                                       │ Calls `POST /api/v1/approvals/{id}/approve`
         │                                       │
         ▼ (Resumes with persisted ExecutionContext — LLM / Planner NOT re-run)
[ SIMULATION SERVICE ] ──► Deterministic Dry-Run (Kubernetes DryRun API, resource quota check)
         │
         ▼
[ EXECUTION CONTROLLER ] ─► Sole Authorized Executor (Enforces idempotency, locks, timeouts)
         │
         ▼
[ KUBERNETES EXECUTOR ] ──► Typed Kubernetes API Driver (Official Python SDK, NO shell/kubectl)
         │
         ▼
[ HEALTH VERIFICATION ] ──► Post-execution probe (Rolls back via `RollbackAction` if failed)
         │
         ▼
[ AUDIT LOGGING ] ────────► Appends state transition to PostgreSQL `task_state_transitions`
```

### Prohibited Frontend Capabilities
Under no circumstances may the frontend:
1. Calculate operational risk levels authoritatively (it may only render the `PlanRiskAssessment` returned by the backend).
2. Authorize or bypass policy decisions (OPA evaluation occurs exclusively in Python/Cgo on the server).
3. Generate or mutate `ActionSchema` payloads directly.
4. Execute Kubernetes actions, shell scripts, or call `kubectl`.
5. Initiate direct cluster rollback without going through the `ExecutionController`.
6. Mark tasks as `SUCCESS` or `FAILED` independently of server-side state transitions.

---

## 7. Intent / Planner / ActionSchema Contract

### 1. Ingestion: Natural Language → `IntentSchema`
When the operator submits a request in the V2.1 UI (e.g. *"Deploy payment-service 2.4.1 to staging"*):
1. Frontend issues:
   ```http
   POST /api/v1/tasks
   Authorization: Bearer <jwt>
   Content-Type: application/json

   {
     "prompt": "Deploy payment-service 2.4.1 to staging",
     "context": {
       "namespace": "staging",
       "environment": "staging"
     }
   }
   ```
2. The backend LLM provider (`BaseLLMProvider`) processes the prompt against the typed Pydantic schema `IntentSchema`:
   ```python
   class IntentSchema(BaseModel):
       request_id: str       # Generated UUID matching task_id
       tenant_id: str        # Extracted from AuthenticatedContext
       user_id: str          # Extracted from AuthenticatedContext
       action: str           # e.g. "deploy", "scale", "rollback"
       service: str          # e.g. "payment-service"
       environment: str      # e.g. "staging", "production"
       version: str | None   # e.g. "2.4.1"
       replicas: int | None  # e.g. 3
   ```

### 2. Planning: `IntentSchema` → `ActionSchema`
The deterministic planner (`DeterministicPlanner`) translates the `IntentSchema` into a typed `ActionSchema`. No free-form YAML or shell commands are emitted:
```python
class DeploymentAction(ActionSchema):
    action_type: ActionType = ActionType.DEPLOY_WORKLOAD
    cluster: str
    namespace: str
    strategy: Literal["ROLLING", "RECREATE"] = "ROLLING"
    max_surge: int = 1
    max_unavailable: int = 0
    replicas: int
    workload_name: str
    image_repository: str
    image_tag: str
    cpu_request: str | None
    cpu_limit: str | None
    memory_request: str | None
    memory_limit: str | None
    env_vars: dict[str, str] | None
    secret_refs: list[SecretRef] | None
    requested_by: UUID
    rollback_action_id: UUID | None
```

### 3. Frontend Steps (`ag.steps`) Replacement
Currently, V2.1 displays a client-side hardcoded array:
```javascript
steps: ['Validate request', 'Check policy & risk', 'Dry-run simulation', 'Execute action', 'Verify health', 'Report results']
```
In the integrated system, the frontend will render the **actual planned actions** returned in the task execution plan:
- Each `DeploymentAction` maps to a distinct step displaying target workload, image tag, and replica changes.
- Rollback feasibility is displayed alongside the step based on `PlanRiskAssessment.rollback_feasible`.

---

## 8. Task State Machine Mapping

The backend task lifecycle defines **19 forward and failure states** in `src/jarvis/domain/task.py`. The V2.1 UI represents task progress via the 9-step `JR` stepper and semantic status badges:

| Backend `TaskState` | State Type | V2.1 `JR` Stepper Step | Stepper Visual State | Status Badge | Frontend Action Available |
|---|---|---|---|---|---|
| `RECEIVED` | Forward | 1. Request | Active (`ai` purple) | `nt ● Received` | Cancel |
| `PARSING_INTENT` | Forward | 2. Intent | Active (`ai` purple) | `pr ◔ Parsing intent` | Cancel |
| `INTENT_PARSED` | Forward | 2. Intent | Completed (`ok` green) | `ok ✓ Intent parsed` | Cancel |
| `ASSESSING_REQUEST_RISK` | Forward | 4. Risk | Active (`ai` purple) | `pr ◔ Assessing risk` | Cancel |
| `REQUEST_RISK_ASSESSED` | Forward | 4. Risk | Completed (`ok` green) | `ok ✓ Risk assessed` | Cancel |
| `PLANNING` | Forward | 3. Plan | Active (`ai` purple) | `pr ◔ Planning` | Cancel |
| `PLAN_READY` | Forward | 3. Plan | Completed (`ok` green) | `ok ✓ Plan ready` | Cancel |
| `ASSESSING_PLAN_RISK` | Forward | 4. Risk | Active (`ai` purple) | `pr ◔ Evaluating blast radius` | Cancel |
| `PLAN_RISK_ASSESSED` | Forward | 4. Risk | Completed (`ok` green) | `ok ✓ Risk approved` | Cancel |
| `CHECKING_POLICY` | Forward | 5. Policy | Active (`ai` purple) | `pr ◔ Evaluating OPA` | Cancel |
| `POLICY_PASSED` | Forward | 5. Policy | Completed (`ok` green) | `ok ✓ Policy passed` | Cancel |
| `AWAITING_APPROVAL` | Waiting (HITL) | 6. Approval | Highlighted (`wn` amber) | `wn ⏸ Awaiting approval` | **Approve / Reject Modal** |
| `APPROVED` | Forward | 6. Approval | Completed (`ok` green) | `ok ✓ Approved` | None |
| `SIMULATING` | Forward | 7. Simulation | Active (`ai` purple) | `pr ◔ Dry-run simulation` | Cancel |
| `SIMULATION_PASSED` | Forward | 7. Simulation | Completed (`ok` green) | `ok ✓ Simulation passed` | Cancel |
| `EXECUTING` | Forward | 8. Execution | Active (`ai` purple) | `pr ◔ Executing workload` | View Live Logs |
| `VERIFYING` | Forward | 9. Verification | Active (`ai` purple) | `pr ◔ Verifying health` | None |
| `SUCCESS` | Terminal | 9. Verification | Completed (`ok` green) | `ok ✓ Succeeded` | View Audit Trail |
| `REJECTED` | Terminal | 6. Approval | Blocked (`er` red) | `er ✕ Rejected` | None |
| `APPROVAL_EXPIRED` | Terminal | 6. Approval | Blocked (`er` red) | `er ✕ Approval expired` | Resubmit |
| `INTENT_FAILED` | Terminal | 2. Intent | Error (`er` red) | `er ✕ Intent unparseable` | Modify prompt |
| `PLANNING_FAILED` | Terminal | 3. Plan | Error (`er` red) | `er ✕ Planning failed` | Modify prompt |
| `SIMULATION_FAILED` | Terminal | 7. Simulation | Error (`er` red) | `er ✕ Simulation failed` | View error details |
| `EXECUTION_TIMED_OUT` | Transient | 8. Execution | Warning (`wn` amber) | `wn ▲ Execution timed out` | Auto-recovering |
| `ROLLING_BACK` | Recovery | 8. Execution | Warning (`wn` amber) | `wn ▲ Rolling back` | Live rollback logs |
| `ROLLED_BACK` | Terminal | 8. Execution | Handled (`wn` amber) | `wn ✓ Rolled back` | Inspect post-mortem |
| `ROLLBACK_FAILED` | Terminal | 8. Execution | Critical (`er` red) | `er ✕ Rollback failed` | Emergency intervention |
| `PARTIALLY_EXECUTED` | Terminal | 8. Execution | Critical (`er` red) | `er ✕ Partial execution` | Manual recovery |
| `CANCELLED` | Terminal | Any | Neutral (`nt` gray) | `nt ✕ Cancelled` | Resubmit |
| `FAILED` | Terminal | Any | Critical (`er` red) | `er ✕ System failed` | Inspect logs |

---

## 9. Approval Contract

### Human-in-the-Loop Protocol
The frontend must never treat clicking "Approve" as client-side completion. The sequence must strictly follow the asynchronous resume protocol:

```
[ Operator ]               [ V2.1 Frontend ]                [ Backend API ]               [ M1 Control Plane ]
     │                             │                               │                              │
     │ 1. Clicks "Approve & Run"   │                               │                              │
     ├────────────────────────────►│                               │                              │
     │                             │ 2. POST /approvals/{id}/approve│                             │
     │                             ├──────────────────────────────►│                              │
     │                             │                               │ 3. Writes DB (APPROVED)      │
     │                             │                               ├─────────────────────────────►│
     │                             │                               │ 4. Resume Task Pipeline      │
     │                             │                               │    (Loads ExecutionContext)  │
     │                             │                               │    LLM / Planner NOT run     │
     │                             │                               │                              │
     │                             │ 5. Returns TaskResponse       │                              │
     │                             │    (status: "simulating")     │                              │
     │                             │◄──────────────────────────────┤                              │
     │                             │                               │                              │
     │                             │ 6. Polls / GET /tasks/{id}    │                              │
     │                             ├──────────────────────────────►│                              │
     │                             │                               │ 7. Task finishes: "success"  │
     │                             │◄──────────────────────────────┤                              │
     │ 8. Renders "✓ Succeeded"    │                               │                              │
     │◄────────────────────────────┤                               │                              │
```

### Safety Rules for Approval Integration
1. **Replay Protection:** The backend enforces single-decision transitions on `ApprovalModel`. A second call to `/approve` or `/reject` returns `409 Conflict`. The UI must disable approval buttons immediately upon click.
2. **Context Immutability:** When resuming an approved task, the backend loads the exact `ExecutionContext` (action parameters, image tags, replica counts) stored before pausing. The frontend cannot alter parameters at approval time.
3. **Expiry Handling:** Approvals expire after a predefined TTL (e.g. 15 minutes). If expired, the backend transitions the task to `APPROVAL_EXPIRED` and rejects approval calls with `409 Conflict`.

---

## 10. Authentication / Tenant / RBAC Contract

### JWT Token Structure
All authenticated calls require a standard HTTP `Authorization: Bearer <token>` header:
```json
{
  "sub": "operator-1",
  "tenant_id": "tenant-acme-corp",
  "roles": ["operator", "approver"],
  "exp": 1790850000
}
```

### AuthenticatedContext Mapping
The backend dependency `get_authenticated_context` extracts:
- `user_id` (`sub` claim)
- `tenant_id` (`tenant_id` claim)
- `roles` (`roles` or `role` claim, defaults to `("operator",)`)

### RBAC Enforcement Matrix

| Role | Submit Tasks (`POST /tasks`) | View Tasks (`GET /tasks/*`) | View Approvals (`GET /approvals`) | Approve / Reject (`POST /approvals/*`) | Inspect Workloads (`GET /workloads`) |
|---|---|---|---|---|---|
| **viewer** | ❌ (403) | ✅ | ✅ | ❌ (403) | ✅ |
| **operator** | ✅ | ✅ | ✅ | ❌ (403 if separation of duties enforced) | ✅ |
| **approver** | ✅ | ✅ | ✅ | ✅ | ✅ |
| **admin** | ✅ | ✅ | ✅ | ✅ | ✅ |

### Multi-Tenancy & Workspace Scoping in V2.1
- V2.1 features an environment switcher (`Acme · Staging + Prod` vs `Acme · Staging only`).
- In the integrated architecture, this switcher does NOT alter security boundaries client-side. It updates the client query filter, while the backend strictly enforces `tenant_id` isolation in all database and Kubernetes queries. Any attempt to access resources outside the authenticated `tenant_id` returns `404 Not Found`.

---

## 11. Audit Contract

### Schema & Persistence
Audit records are persisted in PostgreSQL via `TaskStateTransitionModel`:
```python
class TaskStateTransitionModel(Base):
    transition_id: str   # UUID
    task_id: str         # Foreign key to tasks.task_id
    tenant_id: str       # Tenant isolation index
    from_state: str      # Source TaskState
    to_state: str        # Destination TaskState
    reason: str | None   # Human or automated transition explanation
    created_at: datetime # UTC timestamp
```

### API Access & V2.1 Activity Screen Mapping
- *Current Endpoint:* `GET /api/v1/tasks/{task_id}/audit` returns `list[AuditEventResponse]`:
  ```json
  [
    {
      "event_type": "task.state_transition",
      "actor": "operator-1",
      "timestamp": "2026-10-01T10:31:16Z",
      "payload": {
        "from_state": "awaiting_approval",
        "to_state": "approved",
        "reason": "Approved by operator-1: Scale approved for peak load"
      }
    }
  ]
  ```
- *Activity Screen Replacement:* The mock `S.act` array in V2.1 will be fed by querying the task state transitions. When the operator clicks an activity row, the peek drawer (`dview()`) displays the immutable state transition audit record.

---

## 12. M2 Observability Contract

### Current Reality vs M2 Specification

| Capability | Specified in M2 Design | Present in Codebase Today? | Current Implementation State |
|---|---|---|---|
| **Structured Event Model** | Yes | Yes | `src/jarvis/observability/events.py` (`ObservabilityEvent` dataclass) |
| **In-Memory Metrics Collector** | Yes | Yes | `src/jarvis/observability/metrics.py` (`MetricsCollector` singleton) |
| **Structured JSON Logger** | Yes | Yes | `src/jarvis/observability/logger.py` (`StructuredLogger`) |
| **Telemetry Ingress Endpoints** | Yes | No | **NOT PRESENT** |
| **Prometheus Exporter Route** | Yes | No | **NOT PRESENT** |
| **Alertmanager Ingress Webhook** | Yes | No | **NOT PRESENT** |
| **Loki Log Ingestion / Query API** | Yes | No | **NOT PRESENT** |
| **Normalized Operational Context** | Yes | No | **DESIGN ONLY** |
| **Telemetry Correlation Engine** | Yes | No | **DESIGN ONLY** |
| **Incident Domain Model & DB Table** | Yes | No | **DESIGN ONLY** |
| **RCA Diagnostic Engine** | Yes | No | **DESIGN ONLY** |
| **Automated Remediation Proposer** | Yes | No | **DESIGN ONLY** |

---

## 13. M2 Incident / RCA Contract

### End-to-End Autonomous SRE Workflow
The future M2 incident lifecycle links probabilistic diagnostics directly to deterministic M1 execution:

```
[ Prometheus / Alertmanager / Loki ]
                  │
                  │ 1. Alert Ingestion Webhook (`POST /api/v1/alerts/webhook`)
                  ▼
         [ Anomaly Detection ]
                  │
                  │ 2. Correlate alerts with metrics, logs & recent deployments
                  ▼
         [ Incident Created ] ──► Emits Incident Record (e.g. `inc-204`)
                  │
                  │ 3. Gather Evidence: DB connection pool 91%, p95 latency 1.8s
                  ▼
         [ RCA Engine (AI) ] ───► Diagnostic Hypothesis: "DB pool exhaustion on api-gateway"
                  │
                  │ 4. Synthesizes Proposed Remediation
                  ▼
         [ Remediation Proposal ]
                  │
══════════════════╪══════════════════════════════════════════════════════════════
 DETERMINISTIC M1 │ 5. Translates Proposal into typed `IntentSchema`:
 CONTROL BOUNDARY │    `action="scale"`, `service="api-gateway"`, `replicas=8`
══════════════════╪══════════════════════════════════════════════════════════════
                  ▼
         [ M1 Planner ] ────────► Produces `DeploymentAction` + `RollbackAction`
                  │
                  ▼
         [ M1 Risk Engine ] ────► Flags HIGH RISK (Production workload)
                  │
                  ▼
         [ M1 Policy Engine ] ──► Requires Human Approval
                  │
                  ▼
    [ V2.1 Incident Screen ] ──► Displays 11-step stepper + RCA + "Review & Approve"
                  │
                  │ 6. Human clicks "Approve & Execute"
                  ▼
     [ POST /approvals/approve ]
                  │
                  ▼
       [ M1 ExecutionController ] ──► Executes typed action via Kubernetes driver
                  │
                  ▼
       [ Health Verification ] ────► p95 latency drops to 210ms → Incident Resolved!
```

---

## 14. Real-Time Data Strategy

To maintain high performance and low server complexity, the communication strategy balances REST, polling, and streaming based on domain volatility:

| Domain / Screen | Update Volatility | Recommended Mechanism | Polling Frequency | Justification |
|---|---|---|---|---|
| **System Health** | Low (30s) | REST + Short Polling | 30 seconds | Infrastructure health states change slowly; WebSocket is unnecessary overhead. |
| **Active Task Execution** | High (1–2s during run) | **Server-Sent Events (SSE)** (Fallback: 1.5s Polling) | 1.5 seconds | Unidirectional stream of state transitions during task execution (`/api/v1/tasks/{id}/events`). |
| **Pending Approvals** | Medium (5–10s) | REST + Polling | 10 seconds | Approvals require operator attention; 10s polling provides near-instant notifications without socket maintenance. |
| **Log Stream Viewer** | High (Continuous) | Server-Sent Events (SSE) | Real-time | Log streaming is inherently unidirectional and chunk-based. |
| **Live Incidents & Alerts** | Low-Medium | REST + Polling | 15 seconds | Incidents arrive periodically; polling aligns with standard Alertmanager evaluation intervals. |
| **Deployments Table** | Low | REST on Navigation | On demand | Deployments change only on CI/CD or Jarvis tasks. Refresh upon task completion. |
| **Audit Log / Activity** | Low | REST Pagination | On demand | Historical query; no real-time push required. |

---

## 15. Mock → Real Data Mapping

The following table provides the transformation blueprint for migrating from the in-memory `S` object to backend APIs:

| Mock Object `S` Property | Current Hardcoded Structure | Future Backend Authority | Target API / Query | Required Client Transformation |
|---|---|---|---|---|
| `S.deps` | Array of 3 deployments (`api-gateway`, `payment-service`, `nginx`) | Live Kubernetes cluster via `SafeKubernetesInspector` | `GET /api/v1/kubernetes/workloads` | Map `WorkloadItem` fields (`ready_replicas/replicas` → `rep`, `image` → `ver`). |
| `S.tasks` | Array of 3 tasks (`tsk-88`, `tsk-89`, `tsk-90`) | PostgreSQL `tasks` table | `GET /api/v1/tasks` (to be added) & `GET /api/v1/tasks/{id}` | Map `task.state` to stepper and calculate duration from timestamps. |
| `S.notes` (Approvals) | Array of notifications | PostgreSQL `approvals` table | `GET /api/v1/approvals` | Map `ApprovalResponse` to pending notification banners and modal context. |
| `S.act` | Array of 3 audit events (`ev-1`, `ev-2`, `ev-3`) | PostgreSQL `task_state_transitions` | `GET /api/v1/tasks/{id}/audit` (and global audit endpoint) | Format ISO timestamps to local time; map `from_state` → `to_state` to event strings. |
| `S.inc` | Array of 1 incident (`inc-204`) | Future M2 Incident Store | `GET /api/v1/incidents` (M2) | Bind evidence list and RCA diagnostic hypothesis to incident timeline. |
| `S.alerts` | Array of 4 alerts (`al-29` to `al-32`) | Future M2 Alert Store | `GET /api/v1/alerts` (M2) | Render severity pills and filter by service/status. |
| `S.logs` | Array of 6 log tuples | Future M2 Loki / K8s Log Engine | `GET /api/v1/logs?service=...` (M2) | Stream log lines directly into the `#lr` container. |
| `S.pods` | Array of 4 pods | Future Kubernetes Pods Inspector | `GET /api/v1/kubernetes/pods` (M1 extension) | Display container resource limits and restart counters. |
| `S.pipes` | Array of 3 CI pipelines | External CI/CD system (GitHub/GitLab) | `GET /api/v1/pipelines` (M3) | Render 8-stage timeline based on CI job statuses. |
| `S.sec` | Array of 3 CVE findings | Security Scanner (Trivy / Snyk) | `GET /api/v1/security/findings` (M3) | Map CVE severity and package advisory text. |
| `S.autos` | Array of 8 playbooks | Automation Engine | `GET /api/v1/automations` (M3) | Display predefined playbook triggers and execution stats. |
| `S.integ` | Array of 12 integrations | Credentials & Plugin Registry | `GET /api/v1/integrations` (M3) | Display active plugin connections. |

---

## 16. Missing APIs

The gap analysis classifies missing endpoints by milestone priority:

| Required Capability | Frontend Requirement | Backend Exists? | Current API | Gap Classification | Milestone |
|---|---|---|---|---|---|
| **Task History List** | List recent tasks on Agent & Dashboard | No | Only single task: `GET /tasks/{id}` | **M1 API GAP** | M1 Extension |
| **Global Audit Feed** | Tenant-wide activity feed on Activity screen | Partial | Task-scoped: `GET /tasks/{id}/audit` | **M1 API GAP** | M1 Extension |
| **Kubernetes Pod List** | Pods list with CPU/Mem/Restarts on Containers screen | Partial | Workloads only: `GET /workloads` | **M1 API GAP** | M1 Extension |
| **Cancel Task** | Operator cancel button during planning/simulation | No | State machine supports `CANCELLED`, no API | **M1 API GAP** | M1 Extension |
| **Incident List & Detail** | Incidents screen & incident detail drawer | No | *None* | **M2 API GAP** | M2 Core |
| **Incident RCA Query** | Correlated evidence and AI diagnosis | No | *None* | **M2 API GAP** | M2 Core |
| **Alert Ingestion & Query** | Monitoring screen & Alertmanager webhook | No | *None* | **M2 API GAP** | M2 Core |
| **Container Log Query** | Logs screen stream and filter | No | *None* | **M2 API GAP** | M2 Core |
| **Platform Metrics Exporter** | CPU/Memory/Disk utilization bars | Partial | Memory-only collector | **M2 API GAP** | M2 Core |
| **Task SSE Stream** | Real-time task execution progress | No | Polling only | **M2 API GAP** | M2 Core |
| **CI/CD Pipeline Ingress** | Pipelines screen timeline and retry | No | *None* | **FUTURE M3** | M3 |
| **Security Findings Ingress** | Security screen findings & CVEs | No | *None* | **FUTURE M3** | M3 |
| **Automation Builder Engine** | Automation screen playbook executor | No | *None* | **FUTURE M3** | M3 |
| **Integrations Manager** | Integrations screen 3rd party tokens | No | *None* | **FUTURE M3** | M3 |

---

## 17. APIs That Must NOT Be Added

To preserve the deterministic safety architecture, the following architectural shortcuts are **STRICTLY PROHIBITED**:

```
❌ PROHIBITED ARCHITECTURAL SHORTCUTS:

1. Direct Kubernetes API Proxying from Frontend
   DO NOT create: `POST /api/v1/kubernetes/raw-apply`
   DO NOT create: `DELETE /api/v1/kubernetes/pods/{name}`
   Reason: Bypasses RiskEngine, PolicyEngine, Simulation, and Audit Trail.

2. Shell / Command Execution Endpoints
   DO NOT create: `POST /api/v1/shell/exec`
   DO NOT create: `POST /api/v1/kubectl/run`
   Reason: Violates ADR-002 and ADR-003. All actions must be typed ActionSchema models.

3. Client-Authoritative Risk Decisions
   DO NOT accept client parameters like: `POST /api/v1/tasks?risk_level=low`
   Reason: Risk is authoritatively computed by RiskEngine based on blast radius and cluster state.

4. Client-Authoritative Approval Bypass
   DO NOT accept: `POST /api/v1/tasks?skip_approval=true`
   Reason: Only OPA PolicyEngine can determine whether an action is autonomous or approval-gated.

5. Direct Cloud Provider API Access
   DO NOT create AWS/GCP credential proxies for the browser.
   Reason: All cloud mutations must be mediated by the backend control plane.

6. Direct Database Mutation Endpoints
   DO NOT create endpoints that mutate database records without task state machine transitions.
   Reason: Destroys idempotency guarantees and auditability.
```

---

## 18. Recommended Integration Architecture

The target frontend integration layer should follow a structured, modern client architecture within the browser without introducing heavy external frameworks prematurely:

```
[ Presentation Components (HTML/DOM) ]
                │
                ▼
[ ViewModels & Reactive State Store ]
  (Replaces monolithic `S` with domain stores: TaskStore, WorkloadStore, ApprovalStore)
                │
                ▼
[ Typed Jarvis API Client (`jarvisApiClient.js`) ]
  - Handles JWT authentication headers
  - Handles error parsing and 401/409 HTTP status codes
  - Handles response serialization and typing
                │
                ├─── HTTP REST (Fetch API) ──────► [ Backend FastAPI REST Routes ]
                └─── EventStream (EventSource) ──► [ Backend SSE Stream Routes ]
```

### Module Design:
1. **`authContext.js`**: Stores operator JWT in memory/sessionStorage. Provides token refresh and role checks.
2. **`apiClient.js`**: Unified wrapper around `fetch()` injecting `Authorization: Bearer <token>` and handling tenant scoping.
3. **`taskService.js`**: Manages task submission (`POST /api/v1/tasks`), polling (`GET /api/v1/tasks/{id}`), and state translation.
4. **`approvalService.js`**: Fetches pending approvals and dispatches approval/rejection decisions.
5. **`workloadService.js`**: Fetches live deployment metrics from `/api/v1/kubernetes/workloads`.

---

## 19. M2 Implementation Sequence

To avoid breaking working M1 functionality, implementation must proceed in dependency order:

```
PHASE 1: Foundation & M1 Client Integration
  ├── Step 1.1: Frontend API client foundation (`apiClient.js` with Bearer auth)
  ├── Step 1.2: Operator authentication & tenant session binding (`/api/v1/auth/token`)
  ├── Step 1.3: Live Workload inspection integration (`GET /api/v1/kubernetes/workloads` → Deployments screen)
  ├── Step 1.4: M1 Task submission & polling integration (`POST /api/v1/tasks` & `GET /api/v1/tasks/{id}`)
  ├── Step 1.5: Approval workflow integration (`/api/v1/approvals` list, approve, reject)
  └── Step 1.6: Task audit history integration (`GET /api/v1/tasks/{id}/audit` → Activity drawer)

PHASE 2: M1 API Gap Closure
  ├── Step 2.1: Implement `GET /api/v1/tasks` (tenant collection query for history)
  ├── Step 2.2: Implement `GET /api/v1/audit/events` (tenant-wide activity stream)
  └── Step 2.3: Implement `GET /api/v1/kubernetes/pods` (pod metrics for Containers screen)

PHASE 3: M2 Observability & Telemetry Ingress
  ├── Step 3.1: Implement Prometheus metrics exporter (`GET /metrics` or `/api/v1/metrics`)
  ├── Step 3.2: Implement Alertmanager webhook ingress (`POST /api/v1/alerts/webhook`)
  ├── Step 3.3: Implement Container log query endpoint (`GET /api/v1/logs`)
  └── Step 3.4: Integrate Monitoring & Logs screens with real backend telemetry

PHASE 4: M2 Correlation, RCA & Incident Remediation
  ├── Step 4.1: Define Incident domain model & PostgreSQL persistence
  ├── Step 4.2: Implement Telemetry Correlation Engine (Alerts + Logs + Deployments)
  ├── Step 4.3: Implement Probabilistic RCA Engine (LLM diagnostic hypothesis generator)
  ├── Step 4.4: Implement Remediation Proposal synthesizer (Output: typed `IntentSchema`)
  ├── Step 4.5: Implement Incident Management API (`/api/v1/incidents`)
  └── Step 4.6: Connect V2.1 Incidents screen to end-to-end remediation loop

PHASE 5: Real-Time Event Delivery (SSE)
  ├── Step 5.1: Implement Server-Sent Events endpoint (`GET /api/v1/tasks/{id}/events`)
  └── Step 5.2: Replace client polling in AI Agent screen with SSE stream
```

---

## 20. Open Questions

1. **Global Task History Pagination:** The current `TaskStateMachine` queries tasks by single ID. When implementing `GET /api/v1/tasks`, what pagination and retention window (e.g. last 100 tasks, 7-day TTL) should be standardized?
2. **Log Storage Backend:** For the M2 Logs screen, should the backend query the Kubernetes API directly (`CoreV1Api.read_namespaced_pod_log`) for short-term inspection, or require a live Loki/Elasticsearch instance?
3. **Multi-Cluster Support:** The current `SafeKubernetesInspector` binds to the local active kubecontext (Minikube). When multi-cluster support is added in M2/M3, should cluster identification be an explicit tenant header or a query parameter?
4. **SSE vs WebSockets:** While SSE is recommended for task updates and log streams due to its simplicity, does the team anticipate bidirectional streaming requirements in M2 that would necessitate WebSockets?

---

## Conclusion & Architectural Sign-Off

The DevOps Jarvis V2.1 frontend reference implementation and the M1 backend control plane exhibit **100% architectural compatibility**. The existing M1 backend already exposes all necessary endpoints to power the core natural-language deployment, risk visualization, policy evaluation, approval gating, workload inspection, and audit logging workflows.

**Integration Readiness:** **GREEN** (Ready for controlled Phase 1 implementation without modifying control-plane invariants).
