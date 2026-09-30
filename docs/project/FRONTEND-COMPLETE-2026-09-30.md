# DevOps Jarvis — Complete Frontend Product & Architecture Specification

**Checkpoint Date:** 2026-09-30  
**Phase Status:** Frontend Complete with Mock Service Layer (Pre-FastAPI Integration)  
**Visual Benchmark:** Matched with reference design (`devops-ai-agent.html`) — Light, clean, spacious, modern enterprise SaaS.

---

## 1. Frontend Architecture

DevOps Jarvis adopts a zero-framework single-page application (SPA) architecture designed for maximum performance, minimal dependency bloat, and pure decoupling between the user interface and the underlying backend:

```
┌─────────────────────────────────────────────────────────────┐
│                    DevOps Jarvis SPA (UI)                   │
│                                                             │
│   Dashboard │ AI Agent │ Deployments │ Infra │ Activity    │
│   Settings  │ Search Modal │ Approval Modal │ Toasts        │
└──────────────────────────────┬──────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────┐
│             Application Controller (`app.js`)               │
│                                                             │
│  • Routing & State Management (App.state)                   │
│  • DOM Manipulation & Event Dispatching                     │
│  • Progressive Disclosure & Stepper Visualizers             │
└──────────────────────────────┬──────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────┐
│             Jarvis Service Abstraction Layer                │
│                                                             │
│  Standardized Interface: window.JarvisService               │
│  • createTask(prompt, env, ns)  • listDeployments(filters)  │
│  • getTask(id)                  • listApprovals()           │
│  • listTasks()                  • approve(id, comment)      │
│  • listWorkloads()              • reject(id, comment)       │
│  • listActivity(filters)        • search(query)             │
│  • getStatus()                  • on(event, callback)       │
└──────────────┬──────────────────────────────┬───────────────┘
               │                              │
               ▼                              ▼
 ┌───────────────────────────┐  ┌───────────────────────────┐
 │ Mock Implementation       │  │ FastAPI Implementation    │
 │ (`mock-service.js`)       │  │ (`api.js` - Upcoming)     │
 │                           │  │                           │
 │ • In-memory state machine │  │ • HTTP / REST endpoints   │
 │ • Deterministic scenarios │  │ • JWT Bearer Auth         │
 │ • Local event pub/sub     │  │ • SSE / WebSocket stream  │
 └───────────────────────────┘  └───────────────────────────┘
```

---

## 2. Information Architecture & Navigation

The layout follows a persistent two-pane shell:
1. **Sidebar Navigation (Left):**
   - Brand Header: Jarvis logo, typography, and dynamic `Demo` mode pill.
   - Primary Navigation:
     - **Dashboard** (System overview, pending approvals banner, quick launch)
     - **AI Agent** (Core prompt workspace, human & technical pipelines, approvals)
   - Operations:
     - **Deployments** (Workload inventory, environment tabs, slide-out drawer)
     - **Infrastructure** (Kubernetes node/namespace health, OPA policy status)
     - **Activity** (Live audit stream with payload inspection)
   - System:
     - **Settings** (Operator identity and environment preferences)
   - Sidebar Footer:
     - Current operator avatar, user ID, tenant switch dropdown, and quick auth trigger.
2. **Top Header Bar:**
   - Active page title breadcrumb.
   - Global Search trigger (`⌘K`).
   - Cluster status indicators (Kubernetes pulse, PostgreSQL pulse, OPA pulse, LLM model pill).
   - Theme toggle (light/dark) and operator profile avatar.

---

## 3. Implemented Pages

### 3.1 Dashboard (`#page-dashboard`)
- **Greeting & System Status:** Time-aware greeting (`Good morning / afternoon / evening`) with quick-action prompt chips.
- **Top Metrics:** Active tasks counter, Pending approvals counter (with badge highlight), Total deployments, and Minikube/K8s connection card.
- **Pending Approvals Alert Banner:** Automatically reveals when pending approvals exist; provides one-click `Review & Decide` shortcut.
- **Recent Activity Stream:** Chronological feed of the 5 most recent platform events with relative timestamps.
- **Quick Ask Jarvis Entry:** Direct natural-language input bar that routes straight into the AI Agent pipeline.

### 3.2 AI Agent (`#page-agent`)
- **Prompt Execution Workspace:** Text area for natural-language instructions with environment dropdown (`development`, `staging`, `production`) and namespace input.
- **Preset Scenario Chips:** One-click sample prompts:
  - *Deploy nginx 1.27 to dev* (Low risk, automated)
  - *Deploy payments 2.4.1 to prod* (High risk, approval required)
  - *Restart worker in staging* (Medium risk)
  - *Scale api-gateway to 3* (Medium risk)
- **Active Task Progress:**
  - **Human-Readable Stepper (5 steps):** Request Received → Intent & Plan → Risk & Policy → Execution → Verification.
  - **Risk Assessment Card:** Prominent color-coded risk badge (`LOW`, `MEDIUM`, `HIGH`) and explicit policy justification text.
  - **Technical Pipeline Stepper (Progressive Disclosure):** Expandable 18-stage M1 state machine with active stage spinners, checkmarks, and failure highlights.
- **Pending Approvals List:** Dedicated cards embedded directly in the agent workspace when operations require human authorization.

### 3.3 Deployments (`#page-deployments`)
- **Inventory Table:** Name, Namespace, Environment, Container Image, Replicas Readiness (`X/Y ready`), Status badge (`Healthy`, `Warning`, `Failed`), and Last Deployed timestamp.
- **Filtering & Search:** Real-time search by service name, namespace, or image, with tabbed environment filters (`All`, `Development`, `Staging`, `Production`).
- **Slide-out Detail Drawer:** Deep dive into specific workloads showing exact image tags, deployment strategies, timestamps, and one-click "Ask Jarvis to deploy" shortcuts.

### 3.4 Infrastructure (`#page-infrastructure`)
- **Cluster & Component Health:** Minikube/Kubernetes cluster version, node count, PostgreSQL version, and OPA policy engine status.
- **Active Namespaces:** Visual list of detected Kubernetes namespaces with associated workload counts.
- **Live Workload Pods:** Readiness breakdown for all managed workloads.

### 3.5 Activity (`#page-activity`)
- **Audit Log Stream:** Complete chronological record of every system event (`TASK_CREATED`, `INTENT_PARSED`, `POLICY_EVALUATED`, `APPROVAL_REQUESTED`, `DEPLOYMENT_EXECUTED`, etc.).
- **Filtering:** Event type selector, environment filter, and keyword search.
- **Technical Payload Inspector:** Expandable `<details>` view displaying the exact JSON payload for each event.

### 3.6 Settings (`#page-settings`)
- **Operator Identity:** Configurable `User ID` and `Tenant ID` with immediate client-side persistence in `localStorage`.
- **Infrastructure Context:** Non-destructive, read-only displays of target cluster configurations and security policy bounds.

---

## 4. Key UI Components & Modals

- **Global Quick-Search Modal (`#search-modal`):** Activated by `⌘K` or top header search bar. Instantly searches across deployments, active tasks, and activity logs.
- **Approval Decision Modal (`#approval-decision-modal`):** Full context view of pending approvals displaying requester, target, blast radius, rollback plan, and expiration timer, with optional comment input and Approve / Reject actions.
- **Destructive Confirmation Modal (`#confirm-modal`):** Promise-based confirmation (`Modal.confirm()`) ensuring operators confirm risky actions such as rejecting an approval or cancelling a task.
- **Operator Auth Modal (`#auth-modal`):** Quick switcher for operator identity and tenant context.
- **Toast System (`#toast-container`):** Non-blocking notifications for lifecycle events (`success`, `warning`, `error`, `info`).

---

## 5. Mock Service Architecture (`mock-service.js`)

`JarvisService` acts as an in-memory replica of the backend control plane:
- **Event Bus:** `on(event, callback)` pub/sub mechanism notifying the UI of state changes.
- **Deterministic State Machine:** Full 18-stage M1 progression with realistic asynchronous timing delays (150ms to 1400ms per step).
- **Audit Persistence:** Automatically logs audit events for all transitions.
- **Demo Mode Transparency:** Explicitly tags the application as `Demo` mode (`window.JarvisServiceMode = 'DEMO'`) with a visible badge to ensure users are never misled into thinking mock data represents live cluster mutations.

---

## 6. M1 State Machine Representation

The frontend faithfully models the complete M1 state machine:
```
RECEIVED
  ↓
PARSING_INTENT
  ↓
INTENT_PARSED
  ↓
ASSESSING_REQUEST_RISK
  ↓
REQUEST_RISK_ASSESSED
  ↓
PLANNING
  ↓
PLAN_READY
  ↓
ASSESSING_PLAN_RISK
  ↓
PLAN_RISK_ASSESSED
  ↓
CHECKING_POLICY
  ↓
POLICY_PASSED
  ↓
[If HIGH Risk: AWAITING_APPROVAL ──→ APPROVED / REJECTED]
  ↓
SIMULATING
  ↓
SIMULATION_PASSED
  ↓
EXECUTING
  ↓
VERIFYING
  ↓
SUCCESS
```
Terminal failure states are fully handled: `INTENT_FAILED`, `PLANNING_FAILED`, `REJECTED`, `APPROVAL_EXPIRED`, `SIMULATION_FAILED`, `FAILED`, `ROLLED_BACK`.

---

## 7. Deterministic Mock Scenarios Tested

1. **Scenario 1 — Low-Risk Auto-Execution:**
   - Prompt: `"Deploy nginx 1.27 with 2 replicas to development"`
   - Flow: `RECEIVED` → `PLANNING` → `POLICY_PASSED` → `SIMULATION` → `EXECUTING` → `SUCCESS`.
2. **Scenario 2 — High-Risk Production Approval:**
   - Prompt: `"Deploy payment-service 2.4.1 to production"`
   - Flow: Request pauses at `AWAITING_APPROVAL`. Approval card surfaces on Agent & Dashboard. Operator reviews blast radius and approves. Execution resumes through `SIMULATION` → `EXECUTING` → `SUCCESS`.
3. **Scenario 3 — Operator Rejection:**
   - Prompt: `"Drop payments database in production"`
   - Flow: Pauses at `AWAITING_APPROVAL`. Operator clicks `Reject`. Confirmation modal prompts. Operator confirms. Task halts at `REJECTED`. No deployment occurs.
4. **Scenario 4 — Simulation Failure:**
   - Prompt contains `force-sim-fail`. Preflight simulation fails. Task halts at `SIMULATION_FAILED`.
5. **Scenario 5 — Execution Failure & Automatic Rollback:**
   - Prompt contains `force-exec-fail`. Execution fails. Task automatically executes pre-committed rollback and halts at `ROLLED_BACK`.

---

## 8. UX State Resilience & Accessibility

- **Loading States:** Every asynchronous action triggers UI feedback (spinners on buttons, pulsing skeleton rows in tables).
- **Empty States:** Clear empty state illustrations with helpful call-to-actions when no deployments, approvals, or activity records match filters.
- **Error States:** Styled non-destructive error boxes displaying actionable error messages.
- **Responsive Behavior:** CSS grid and flexbox layouts scale smoothly from 320px mobile screens to 4K displays. Sidebar smoothly wraps on narrow viewports.
- **Accessibility:** Semantic HTML elements, `tabindex="0"`, ARIA attributes (`role="dialog"`, `aria-modal="true"`, `aria-label`), keyboard navigation (`Enter`, `Space`, `Escape`, `⌘K`), and high-contrast color tokens.

---

## 9. Backend Integration Plan

Because the frontend is strictly decoupled behind `window.JarvisService`, connecting the real FastAPI backend will proceed in isolated, testable phases:

1. **Phase 1 — Auth & Identity:** Connect `/api/auth/token` and tenant context headers.
2. **Phase 2 — System Health:** Connect `/health` and `/api/status` to live Minikube and PostgreSQL checks.
3. **Phase 3 — Task Orchestration:** Connect `createTask` and `getTask` to `POST /api/v1/tasks` and SSE stream `GET /api/v1/tasks/{id}/events`.
4. **Phase 4 — Approvals:** Connect `listApprovals`, `approve`, and `reject` to `GET/POST /api/v1/approvals`.
5. **Phase 5 — Deployments & Workloads:** Connect `listDeployments` to Kubernetes client queries.
6. **Phase 6 — Audit Stream:** Connect `listActivity` to PostgreSQL audit event repository.
