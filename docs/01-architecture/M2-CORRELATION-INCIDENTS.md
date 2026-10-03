# DevOps Jarvis — Milestone 2 (M2) Event Correlation & Incident Graph Architecture

**Status:** IMPLEMENTED & VALIDATED (GREEN)  
**Date:** 2026-10-01  
**Author:** Senior Full-Stack / Reliability Engineer  
**Component:** Event Correlation & Incident Graph Synthesis  

---

## 1. Purpose

The objective of M2 Phase 2 is to provide a deterministic, explainable correlation layer that consumes normalized `OperationalEvent` records from Phase 1 and synthesizes them into structured, queryable `Incident` entities with complete evidence graphs.

### The Immutable Boundary Invariant:
> **Correlation synthesizes observations into explainable evidence.**  
> **Correlation NEVER creates tasks, executes planners, or mutates infrastructure.**

No autonomous remediation or Kubernetes mutation can be triggered from correlation. All incident entities serve as factual context for future root-cause analysis (RCA) and human inspection.

---

## 2. Correlation Architecture

```
        Prometheus Alertmanager / Container Logs / K8s Events / Metrics
                                       │
                                       ▼
                       OperationalEvent (Phase 1 Ingress)
                                       │
                                       ▼
                              CorrelationService
                                       │
                                       ▼
                              CorrelationEngine
                                       │
             ┌─────────────────────────┼─────────────────────────┐
             ▼                         ▼                         ▼
    Temporal Sliding Window   Identity & Resource Match   Topology / Trace Context
    (Configurable default:    (Service, Workload, Pod,   (Deployment ──► Pod,
     900 seconds)              Namespace)                 Trace ID, Span ID)
             │                         │                         │
             └─────────────────────────┼─────────────────────────┘
                                       ▼
                            CorrelatedEventGroup
                                       │
                                       ▼
                         Incident Synthesis / Update
                                       │
             ┌─────────────────────────┴─────────────────────────┐
             ▼                                                   ▼
     [New Incident]                                     [Update Active Incident]
   - Title & Summary                                  - Append new evidence IDs
   - Started at earliest timestamp                    - Escalate severity if higher
   - Open / Investigating state                       - Update last observed at
   - Full Evidence Graph                              - Mark Resolved if cleared
             │                                                   │
             └─────────────────────────┬─────────────────────────┘
                                       ▼
                        PostgreSQL Persistence Layer
                         (incidents, incident_evidence,
                            incident_relationships)
                                       │
                                       ▼
                           Authenticated Query API
                      GET /api/v1/incidents
                      GET /api/v1/incidents/{incident_id}
                                       │
                                       ▼
                          Future M2 Phase 3: RCA
```

---

## 3. Correlation Window

- **Sliding Window:** Configured by `correlation_window_seconds` (default: 900 seconds / 15 minutes).
- **Temporal Constraint:** If `abs(event1.timestamp - event2.timestamp) > correlation_window_seconds`, the events will never correlate into the same incident group, preventing stale alerts from incorrectly grouping with new outages.
- **Out-of-Order Resiliency:** Events are sorted chronologically prior to correlation; `started_at` reflects the earliest observation, and `last_observed_at` tracks the most recent timestamp.

---

## 4. Identity Signals

Structured identity fields from `OperationalEvent` are evaluated deterministically:

| Signal | Evaluation | Score Contribution | Reason Tag |
|---|---|:---:|---|
| **Tenant Isolation** | `event1.tenant_id == event2.tenant_id` | **Mandatory** (0.0 if mismatch) | Hard boundary |
| **Exact Pod** | `event1.pod and event1.pod == event2.pod` | `+0.30` | `SAME_POD` |
| **Workload Match** | `event1.workload and event1.workload == event2.workload` | `+0.25` | `SAME_WORKLOAD` |
| **Service Match** | `event1.service and event1.service == event2.service` | `+0.20` | `SAME_SERVICE` |
| **Namespace Match** | `event1.namespace and event1.namespace == event2.namespace` | `+0.05` | `SAME_NAMESPACE` |

---

## 5. Topology Signals

Where container or deployment hierarchies exist, Kubernetes topology links events together:
- When a pod name derives from a workload (e.g., pod `payment-service-7d4f-xyz` and workload `payment-service`):
  - Adds `+0.20` correlation score with reason tag `TOPOLOGY_RELATION`.
  - Links deployment-level alerts with pod-level crash logs and scheduling failures.

---

## 6. Trace & Correlation Signals

When distributed tracing context is available:
- **Trace ID Match:** `event1.trace_id and event1.trace_id == event2.trace_id`
  - Adds `+0.40` correlation score with reason tag `SAME_TRACE_ID`.
  - Links application error logs directly to upstream gateway 5xx alerts.
- **Correlation ID Match:** `event1.correlation_id and event1.correlation_id == event2.correlation_id`
  - Adds `+0.30` correlation score with reason tag `SAME_CORRELATION_ID`.

---

## 7. Correlation Evidence Graph

Incidents preserve a directed evidence graph where each edge represents an explainable relationship:

```python
class EvidenceRelationship(BaseModel):
    relationship_id: str               # UUID
    source_event_id: str               # Triggering / root event
    target_event_id: str               # Correlated supporting event
    reasons: list[CorrelationReason]   # e.g. [SAME_SERVICE, SAME_TRACE_ID, TEMPORAL_PROXIMITY]
    confidence_score: float            # Deterministic score (0.0 to 1.0)
    details: str                       # e.g. "Matching trace_id 'abc'; same service 'payment'"
    created_at: datetime               # UTC timestamp
```

---

## 8. Incident Identity & Deduplication

To prevent duplicate incidents from being synthesized during repeated polling or continuous alert firing:
1. **Deterministic Dedup Key:**
   $$\text{dedup\_key} = \text{SHA-256}(\text{tenant\_id} : \text{environment} : \text{service|workload|namespace} : \text{trigger\_signature})$$
2. **Active Incident Matching:**
   Before creating an incident, `CorrelationService` queries `find_active_by_dedup_key`. If an active (non-resolved) incident exists:
   - New event IDs are appended.
   - New evidence items and relationship edges are merged without duplication.
   - Severity escalates if a new event has higher severity (e.g. `WARNING` $\rightarrow$ `CRITICAL`).
   - `last_observed_at` is updated.

---

## 9. Incident Lifecycle

```
[Triggering Alert / Failure]
              │
              ▼
           ┌──────┐       Additional Evidence Correlated
           │ OPEN │ ──────────────────────────────────────► ┌───────────────┐
           └──────┘                                          │ INVESTIGATING │
              │                                              └───────────────┘
              │                                                      │
              │                                                      │
              └──────────────► ┌──────────┐ ◄────────────────────────┘
                               │ RESOLVED │
                               └──────────┘
                         (Alert status = resolved /
                          healthy event observed)
```

- `OPEN`: Trigger event detected (e.g. single alert firing).
- `INVESTIGATING`: Correlated supporting evidence added (e.g. logs, k8s crash events).
- `RESOLVED`: Triggering alert resolved or recovery observed; `resolved_at` recorded.

---

## 10. Persistence Model

Relational persistence via PostgreSQL and SQLAlchemy:

1. **`incidents` table:** Stores core incident entity, state, severity, time bounds, affected resources, and deduplication index.
2. **`incident_evidence` table:** Normalized evidence items linked via foreign key `incident_id -> incidents.incident_id`.
3. **`incident_relationships` table:** Directed graph edges preserving correlation scores and reasons.

Managed by Alembic migration [`e9f48b2a3c71_create_incident_persistence.py`](file:///home/sdash/devops-jarvis/alembic/versions/e9f48b2a3c71_create_incident_persistence.py).

---

## 11. APIs

All endpoints require JWT authentication and enforce strict tenant scoping:

| Endpoint | Method | Description |
|---|:---:|---|
| `GET /api/v1/incidents` | `GET` | List incidents filtered by status, severity, service, and time range. |
| `GET /api/v1/incidents/{incident_id}` | `GET` | Fetch incident with full evidence items and relationship graph. |
| `POST /api/v1/incidents/correlate` | `POST` | Trigger correlation over recent events for caller's tenant. |

---

## 12. Security Boundary

1. **Strict Tenant Boundaries:** Caller context `context.tenant_id` is enforced in all queries. Cross-tenant access returns 404 or empty sets.
2. **Zero Remediation Side-Effects:** Correlation never invokes `M1OrchestrationService`, `DeterministicPlanner`, `ExecutionController`, or `KubernetesExecutor`.
3. **Credential Scrubbing:** Evidence data inherits the sanitization performed in Phase 1 (no bearer tokens or passwords in messages or attributes).

---

## 13. RCA Handoff Contract (Preparation for Phase 3)

The output of Phase 2 is the exact input contract consumed by the future RCA Engine:

```
┌────────────────────────────────────────────────────────┐
│             Incident Context for RCA                   │
├────────────────────────────────────────────────────────┤
│ incident_id:        str                                │
│ tenant_id:          str                                │
│ severity:           EventSeverity (CRITICAL)           │
│ primary_service:    str ("payment-service")            │
│ affected_resources: ["deployment/pay", "pod/pay-xyz"] │
│ started_at:         2026-10-01T12:00:00Z               │
│ timeline:           [Alert ──► Log ──► K8s OOM]        │
│ relationships:      [reasons=[SAME_POD, SAME_TRACE]]   │
└────────────────────────────────────────────────────────┘
                           │
                           ▼
              ┌─────────────────────────┐
              │  M2 Phase 3: RCA Engine │
              ├─────────────────────────┤
              │ - Fault classification  │
              │ - Dependency graph walk │
              │ - Root cause hypothesis │
              │ - Intent proposal       │
              └─────────────────────────┘
```

---

## 14. Explicit Non-Goals for Phase 2

1. **Autonomous Remediation:** Correlation never changes Kubernetes cluster state.
2. **Probabilistic RCA:** Fault tree analysis and LLM diagnostic evaluation are deferred to Phase 3.
3. **Multi-Agent Messaging:** MonitoringAgent / RCAAgent dispatchers are deferred to Phase 4.
