# DevOps Jarvis

**Autonomous AI DevOps & SRE Control Plane with Governed Bounded Autonomy**

DevOps Jarvis is an enterprise-grade autonomous AI control plane operating production cloud-native infrastructure through natural language while enforcing deterministic safety gates, risk evaluation, policy compliance, two-phase simulation, human approval workflows, and tenant isolation.

---

## 1. Project Status & Verified Baseline

- **Current Status:** **Milestone 9 Phase 3 COMPLETE & VERIFIED** (Startup Recovery, Periodic Reconciliation & Interrupted Workflow Recovery)
- **Active Test Suite:** **1,419 passed, 3 skipped, 2 warnings (0 failures, 0 regressions)**
- **Database Schema:** PostgreSQL 16 at Alembic revision [`c5d6e7f8a9b0 (head)`](file:///home/sdash/devops-jarvis/alembic/versions/c5d6e7f8a9b0_add_m9_execution_lease_locking.py)
- **Live Infrastructure Integration:** Minikube v1.35.0 (Kubernetes v1.32.0), NGINX Ingress Controller, Prometheus v2.50.1
- **Authoritative Progress Ledger:** Detailed phase-by-phase implementation and verification logs are maintained in [PROJECT_STATUS.md](file:///home/sdash/devops-jarvis/PROJECT_STATUS.md).

---

## 2. Core Architectural Principles & Governed Invariants

1. **Bounded Autonomy (Deterministic Execution Gate):**
   - LLMs extract intent and propose remediation plans, but **NEVER directly mutate infrastructure**.
   - All mutations must pass through the mandatory choke point: [ExecutionController](file:///home/sdash/devops-jarvis/src/jarvis/execution/controller.py).
   - Enforces risk assessment ([RiskEngine](file:///home/sdash/devops-jarvis/src/jarvis/risk/engine.py)), deterministic policy ([PolicyEngine](file:///home/sdash/devops-jarvis/src/jarvis/policy/engine.py)), pre-execution simulation ([SimulationService](file:///home/sdash/devops-jarvis/src/jarvis/execution/simulation.py)), and human-in-the-loop approval ([ApprovalService](file:///home/sdash/devops-jarvis/src/jarvis/approval/service.py)).

2. **Distributed Concurrency & Fencing Safety (M9 Phase 2):**
   - PostgreSQL row-level locks (`SELECT ... FOR UPDATE`) back distributed execution leases.
   - Monotonic fencing tokens fence stale workers from committing conflicting results or releasing superseded leases.
   - Idempotency hashing prevents parameter reuse conflicts.

3. **Autonomous Progressive Delivery (M9 Phase 1):**
   - Multi-stage canary rollouts (10% → 25% → 50% → 100% promotion) proceed autonomously through the event loop.
   - Metric-driven evidence is evaluated deterministically by [CanaryEvaluator](file:///home/sdash/devops-jarvis/src/jarvis/canary/evaluator.py) using live Prometheus telemetry.
   - Epistemic invariants: `UNKNOWN != SAFE`, `STALE != FRESH`, and sample insufficiency pause progression rather than advancing.

4. **Self-Healing Reconciliation Loops (M9 Phase 3):**
   - Startup recovery and bounded periodic ticks detect and recover interrupted workflows autonomously.
   - Authoritative cluster readback checks live infrastructure state across all action types before retrying uncertain operations.
   - Zero reliance on external user requests to trigger recovery.

5. **Tenant Isolation & Security:**
   - Strict multi-tenant data partitioning across all database tables, work queues, leases, and cache stores.
   - Zero hardcoded secrets; raw keys and credentials are automatically scrubbed and rejected by credential providers.

---

## 3. Architecture Documentation Map

| Document | Description |
|---|---|
| [PROJECT_STATUS.md](file:///home/sdash/devops-jarvis/PROJECT_STATUS.md) | **Authoritative status ledger** tracking completed milestones (M1–M9 Phase 3), test baselines, and verification metrics |
| [docs/01-architecture/HLD.md](file:///home/sdash/devops-jarvis/docs/01-architecture/HLD.md) | High-Level Design specification: 5-zone bounded autonomy architecture |
| [docs/01-architecture/LLD-v1.1.md](file:///home/sdash/devops-jarvis/docs/01-architecture/LLD-v1.1.md) | Low-Level Design specification: task state machine, execution contracts, policy gates |
| [docs/01-architecture/M9-PROGRESSIVE-DELIVERY-AUTONOMY.md](file:///home/sdash/devops-jarvis/docs/01-architecture/M9-PROGRESSIVE-DELIVERY-AUTONOMY.md) | Milestone 9 architecture: autonomous canary progression, distributed leases, and reconciliation |
| [docs/01-architecture/M8-GOVERNED-LIVE-EXECUTION-ACTUATION.md](file:///home/sdash/devops-jarvis/docs/01-architecture/M8-GOVERNED-LIVE-EXECUTION-ACTUATION.md) | Milestone 8 architecture: live Kubernetes actuation, NGINX routing, Prometheus evidence |
| [docs/01-architecture/M7-GOVERNED-PROGRESSIVE-DELIVERY-CANARY.md](file:///home/sdash/devops-jarvis/docs/01-architecture/M7-GOVERNED-PROGRESSIVE-DELIVERY-CANARY.md) | Milestone 7 architecture: canary rollout domain models, state machine, and REST APIs |
| [docs/01-architecture/M6-PHASE-1-POST-CHANGE-ACCURACY-LEARNING.md](file:///home/sdash/devops-jarvis/docs/01-architecture/M6-PHASE-1-POST-CHANGE-ACCURACY-LEARNING.md) | Milestone 6 architecture: post-change learning, prediction calibration, organizational memory |
| [docs/01-architecture/M5-PHASE-1-ENGINEERING-CONTEXT-GRAPH.md](file:///home/sdash/devops-jarvis/docs/01-architecture/M5-PHASE-1-ENGINEERING-CONTEXT-GRAPH.md) | Milestone 5 architecture: dependency-aware impact, blast radius, cross-environment intelligence |
| [docs/01-architecture/M4-PHASE-1-CONTROL-PLANE-RELIABILITY.md](file:///home/sdash/devops-jarvis/docs/01-architecture/M4-PHASE-1-CONTROL-PLANE-RELIABILITY.md) | Milestone 4 architecture: operational work queue, incident memory, health drift intelligence |

---

## 4. Repository Structure

```text
├── alembic/              Database schema migrations (linear lineage to c5d6e7f8a9b0)
├── config/               Repository configuration templates
├── deploy/               Deployment manifests (deploy/monitoring/prometheus.yaml)
├── deployments/          Infrastructure configurations (deployments/opa/)
├── docs/                 Authoritative architecture specs, ADRs, and milestone reports
│   ├── 00-project/       Project scope, development environment, and definition of done
│   ├── 01-architecture/  System architecture specifications (HLD, LLD, M2–M9 specs)
│   └── project/          Milestone acceptance reports and visual verification evidence
├── scripts/              Verification scripts and browser test harnesses
├── src/jarvis/           Production application code
│   ├── api/              FastAPI REST routes, authentication, and dependency injection
│   ├── canary/           Progressive delivery coordinator, evaluator, and telemetry adapters
│   ├── control_loop/     Continuous SRE control loop, work queue, worker, and reconciliation
│   ├── domain/           Pure domain models, state machines, and action contracts
│   ├── execution/        Governed execution controller, kubernetes executor, distributed leases
│   ├── graph/            Engineering context graph, blast-radius analysis, dependency safety
│   ├── health/           Health intelligence, drift detection, and capacity headroom
│   ├── learning/         Post-change learning, prediction calibration, accuracy evaluation
│   ├── memory/           Organizational incident memory and timeline tracking
│   ├── policy/           OPA policy engine and deterministic security gates
│   ├── rca/              AI-assisted multi-source root-cause analysis engine
│   ├── recovery/         Deployment recovery evaluation and baseline health verification
│   └── risk/             Two-stage predictive risk assessment engine
├── tests/                Comprehensive automated test suite (1,419 tests)
│   ├── integration/      Live Minikube, data-plane, and end-to-end integration tests
│   └── unit/             Deterministic unit tests covering all components
└── web/                  Unified SRE Mission Control SPA frontend (web/index.html)
```

---

## 5. Developer Quickstart

### 5.1 Environment Setup
```bash
# Activate virtual environment
source .venv/bin/activate

# Verify Python version (requires Python >= 3.14)
python --version
```

### 5.2 Database Migrations
```bash
# Check current migration revision
alembic current

# Run migrations to latest head
alembic upgrade head
```

### 5.3 Running the Test Suite
```bash
# Run unit tests
pytest tests/unit/

# Run complete test suite
pytest tests/

# Run targeted M9 reconciliation tests
pytest tests/unit/control_loop/test_m9_reconciliation.py
```

### 5.4 Starting the Application Services
```bash
# Run FastAPI REST API server
uvicorn jarvis.api.app:app --host 0.0.0.0 --port 8000 --reload

# Run autonomous SRE control loop worker
python -m jarvis.control_loop.worker
```

---

## 6. Security & Governance Invariants

- **Default-Deny Live Actuation:** Live Kubernetes actuation is guarded by `allow_live_canary_actuation: bool = False` by default.
- **Fail-Closed Policy Gates:** Operations evaluate through strict OPA and risk rules; ambiguous evaluations reject execution.
- **Tenant Isolation:** Every task, incident, rollout, event, and lease is strictly scoped by `tenant_id`.
- **Zero Raw Secret Storage:** Private keys, bearer tokens, and credentials are never persisted in plain text and are rejected by domain validation layers.