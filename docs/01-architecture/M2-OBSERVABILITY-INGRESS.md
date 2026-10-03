# DevOps Jarvis — Milestone 2 (M2) Observability Ingress Architecture

**Status:** IMPLEMENTED & VALIDATED (GREEN)  
**Date:** 2026-10-01  
**Author:** Senior Full-Stack / Platform Engineer  
**Component:** Observability Ingress & Normalized Operational Events  

---

## 1. Purpose

The purpose of M2 Phase 1 is to establish an authoritative, tenant-scoped, vendor-neutral operational data foundation for DevOps Jarvis. This foundation ingests raw telemetry from diverse infrastructure sources (Kubernetes events, Prometheus Alertmanager, application/container logs, and metric anomalies), normalizes them into typed immutable `OperationalEvent` records, eliminates duplicate events deterministically, sanitizes sensitive credentials, and indexes them in PostgreSQL for future correlation, anomaly detection, incident synthesis, and AI root-cause analysis (RCA).

---

## 2. OperationalEvent Domain Model

The normalized operational event schema is implemented in [`src/jarvis/domain/observability.py`](file:///home/sdash/devops-jarvis/src/jarvis/domain/observability.py) as a strict Pydantic model (`extra="forbid"`):

```python
class OperationalEvent(BaseModel):
    event_id: str                      # UUID event identifier
    tenant_id: str                     # Authoritative tenant boundary
    timestamp: datetime                # RFC3339 UTC event timestamp
    source: str                        # kubernetes | alertmanager | log | metric
    event_type: OperationalEventType   # Controlled event type enum
    severity: EventSeverity            # Controlled severity enum
    environment: str                   # production | staging | development
    cluster_id: str                    # e.g. minikube
    namespace: str | None              # Target Kubernetes namespace
    workload: str | None               # Deployment / DaemonSet / StatefulSet
    service: str | None                # Logical service identifier
    pod: str | None                    # Pod name if applicable
    message: str                       # Human-readable event description (sanitized)
    labels: dict[str, str]             # Cleaned key-value labels
    attributes: dict[str, Any]         # Structured event context (sanitized)
    trace_id: str | None               # Distributed trace ID
    span_id: str | None                # Distributed span ID
    correlation_id: str | None         # Task or incident correlation ID
    source_event_id: str | None        # Original vendor event UID (for deduplication)
    fingerprint: str                   # Deterministic SHA-256 idempotency hash
```

---

## 3. Event Taxonomy

### Event Types (`OperationalEventType`)
- `METRIC`: Threshold breach, saturation anomaly, or rate deviation.
- `LOG`: Structured container or application log record.
- `ALERT`: Webhook alert from Prometheus Alertmanager or external alert sources.
- `TRACE`: Distributed trace span anomaly or error flag.
- `KUBERNETES_EVENT`: CoreV1 native cluster event (e.g. `OOMKilled`, `CrashLoopBackOff`, `FailedScheduling`).

### Severity Levels (`EventSeverity`)
- `CRITICAL`: Immediate service failure, pod crash loop, container termination, or fatal error.
- `ERROR`: Recoverable error, HTTP 5xx surge, or single transaction failure.
- `WARNING`: Threshold breach, degraded latency, scheduling delay, or unready probe.
- `INFO`: Normal operational transition (e.g. deployment scaled, container started, alert resolved).
- `DEBUG`: Verbose operational diagnostics.

---

## 4. Source Adapter Boundary

Source adapters isolate vendor-specific telemetry schemas from the core domain:

```
[Raw K8s Event]       ──► KubernetesEventAdapter  ──┐
[Alertmanager Webhook] ──► AlertmanagerAdapter     ──┼──► [EventNormalizer] ──► OperationalEvent
[Loki / App Log]      ──► LogEventAdapter          ──┤
[Metric Breach]       ──► MetricAnomalyAdapter     ──┘
```

- **Base Class:** [`BaseSourceAdapter`](file:///home/sdash/devops-jarvis/src/jarvis/observability/adapters/base.py) defines the `normalize(raw_payload, *, tenant_id, environment, cluster_id) -> OperationalEvent` protocol.
- **Implementations:**
  - `KubernetesEventAdapter`: Parses `metadata`, `involvedObject`, `reason`, `message`, `type`, and extracts pod/workload/service.
  - `AlertmanagerAdapter`: Parses Alertmanager webhook JSON, status (`firing` vs `resolved`), severity labels, annotations, and generator URLs.
  - `LogEventAdapter`: Parses JSON/Loki lines, severity levels, timestamps, stream labels, and distributed trace/span IDs.
  - `MetricAnomalyAdapter`: Parses metric name, condition, current value, and threshold.

---

## 5. Normalization & Sanitization Rules

Implemented in [`src/jarvis/observability/normalizer.py`](file:///home/sdash/devops-jarvis/src/jarvis/observability/normalizer.py):

1. **Timestamp Normalization:** All timestamps are validated and coerced to UTC timezone (`tzinfo=timezone.utc`).
2. **Credential Sanitization:**
   - Bearer tokens matching `Bearer [A-Za-z0-9\-\._~\+\/=]+` are replaced with `Bearer [REDACTED]`.
   - Private keys matching `-----BEGIN ... PRIVATE KEY-----` are replaced with `[REDACTED_PRIVATE_KEY]`.
   - Sensitive dictionary keys (`password`, `secret`, `token`, `api_key`, `authorization`, `credential`, `private_key`) have their values replaced with `[REDACTED]`.
3. **Deterministic Fingerprint Calculation:**
   $$\text{Fingerprint} = \text{SHA-256}(\text{tenant\_id} : \text{source} : \text{source\_event\_id or context\_composite})$$

---

## 6. Tenant Isolation

1. **Authoritative Context Binding:** Ingestion endpoints rely on `AuthenticatedContext = Depends(get_authenticated_context)`.
2. **Tenant Overwrite:** The caller's authenticated `context.tenant_id` unconditionally overrides any `tenant_id` submitted in payload bodies, preventing tenant spoofing.
3. **Database Indexing:** Queries and unique constraints are indexed by `(tenant_id, timestamp)` and `(tenant_id, fingerprint)`.
4. **Cross-Tenant Queries:** Queries without matching `tenant_id` return empty sets; direct ID lookups for foreign tenants return HTTP 404.

---

## 7. Persistence Strategy

- **Database Table:** `operational_events` managed via SQLAlchemy model [`OperationalEventModel`](file:///home/sdash/devops-jarvis/src/jarvis/db/models.py).
- **Migration:** Alembic migration [`d8e37a1f59c2_create_operational_events.py`](file:///home/sdash/devops-jarvis/alembic/versions/d8e37a1f59c2_create_operational_events.py).
- **Indexes:**
  - `(tenant_id, timestamp)`: Optimized for time-window range scans required by correlation.
  - `(tenant_id, fingerprint)`: Enforced via `UniqueConstraint("tenant_id", "fingerprint", name="uq_tenant_event_fingerprint")`.
  - Individual indexes on `event_type`, `severity`, `service`, `workload`, `namespace`, `correlation_id`, `trace_id`.

---

## 8. Ingestion API

All endpoints are mounted on FastAPI and authenticated via JWT:

- `POST /api/v1/observability/events/raw`
  - Ingests raw vendor payloads through registered adapters.
  - Body: `{"source": "alertmanager|kubernetes|log|metric", "payload": {...}, "environment": "production"}`
  - Returns `201 Created` with `IngestEventResponse(event_id, fingerprint, created, event_type, severity, source, timestamp)`.
- `POST /api/v1/observability/events`
  - Ingests pre-formed `OperationalEvent` instances.
  - Returns `201 Created` with `IngestEventResponse`.
- `POST /api/v1/observability/events/collect-k8s`
  - Samples live events from Minikube for allowed tenant namespaces (`development`, `staging`, `jarvis-test`, `default`).
  - Returns `{"collected": int, "new": int, "items": [...]}`.

---

## 9. Query API

- `GET /api/v1/observability/events`
  - Query parameters: `time_from`, `time_to`, `event_type`, `severity`, `service`, `workload`, `namespace`, `correlation_id`, `limit` (default 50, max 500), `offset` (default 0).
  - Returns `EventQueryResponse(items=[...], total=int, limit=int, offset=int)`.
- `GET /api/v1/observability/events/{event_id}`
  - Returns single `OperationalEventResponse` or `404 Not Found`.

---

## 10. Duplicate Handling & Idempotency

Telemetries like Prometheus alerts or Kubernetes events fire repeatedly during an ongoing issue:
1. Every event computes a deterministic `fingerprint` based on tenant, source, and stable event identifiers (`source_event_id` or event attribute composite).
2. The repository checks `(tenant_id, fingerprint)` before insert:
   - If present: returns `(existing_event, created=False)`.
   - If race condition occurs: `IntegrityError` is caught, rolled back, and the existing event is returned.
3. Uncontrolled duplicate records are prevented; the database remains compact and idempotent.

---

## 11. Security Boundary & Bounded Autonomy

### Prohibited Operations
- **Zero Execution Power:** Ingestion endpoints cannot execute actions, trigger tasks, call the planner, mutate Kubernetes, or alter approvals.
- **Zero Shell / Subprocess:** Adapters only parse and structure data.
- **Zero Credential Storage:** Sensitive strings are scrubbed before reaching the database.

---

## 12. Test Strategy

1. **Domain Tests** ([`test_observability_domain.py`](file:///home/sdash/devops-jarvis/tests/unit/domain/test_observability_domain.py)): Validation of required fields, extra field prohibition, enum validation, UTC timestamp coercion.
2. **Adapter Tests** ([`test_adapters_and_normalizer.py`](file:///home/sdash/devops-jarvis/tests/unit/observability/test_adapters_and_normalizer.py)): Normalization across K8s, Alertmanager, Log, and Metric adapters; token and password sanitization; fingerprint determinism.
3. **Repository Tests** ([`test_event_repository.py`](file:///home/sdash/devops-jarvis/tests/unit/observability/test_event_repository.py)): Database persistence, duplicate prevention, tenant isolation, and filtering/pagination.
4. **API Tests** ([`test_observability_api.py`](file:///home/sdash/devops-jarvis/tests/unit/api/test_observability_api.py)): Authentication checks, raw ingestion, structured ingestion, cross-tenant 404 verification, live K8s collection.
5. **Integration Tests** ([`test_observability_ingress.py`](file:///home/sdash/devops-jarvis/tests/integration/test_observability_ingress.py)): End-to-end multi-source ingress with PostgreSQL, verification of safety invariants (zero tasks created).
6. **M1 Control-Plane Regression Tests**: Full suite execution (`310 passed`, 0 failed) and Playwright browser integration QA (100% green).

---

## 13. Future Correlation Contract

The normalized events produced by this layer define the exact input contract for the future M2 Correlation Engine:

```
┌────────────────────────────────────────────────────────┐
│             Correlation Query Request                  │
├────────────────────────────────────────────────────────┤
│ tenant_id:        str                                  │
│ target_service:   str | None                           │
│ target_workload:  str | None                           │
│ target_namespace: str | None                           │
│ time_window:      (start_time, end_time)               │
│ min_severity:     EventSeverity (e.g. WARNING)         │
│ correlation_keys: list[str] (trace_id, correlation_id) │
└────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────┐
│             Correlated Evidence Context                │
├────────────────────────────────────────────────────────┤
│ timeline:         list[OperationalEvent] (chronological│
│ primary_alert:    OperationalEvent                     │
│ related_logs:     list[OperationalEvent] (errors/OOM)  │
│ k8s_events:       list[OperationalEvent] (crashes/reap)│
│ metrics_anomalies:list[OperationalEvent] (p95 spikes)  │
│ root_candidates:  list[str] (service/workload names)   │
└────────────────────────────────────────────────────────┘
```

---

## 14. Explicit Non-Goals for Phase 1

1. **Autonomous Remediation:** No remediation actions are executed automatically.
2. **AI RCA Engine:** Probabilistic LLM root-cause analysis is deferred to Phase 2.
3. **Multi-Agent Orchestrator:** MonitoringAgent, RCAAgent, and IncidentAgent are deferred to Phase 3.
4. **Direct Frontend Overhaul:** Frontend simulated tabs remain simulated; backend APIs are now ready for future consumption.

---

## 15. Next Implementation Step

**Phase 2: Event Correlation & Incident Graph Synthesis**
- Consume normalized `OperationalEvent` records within sliding time windows.
- Correlate alerts with container logs and Kubernetes events matching identical `(tenant_id, service, workload, trace_id)`.
- Synthesize typed `Incident` entities ready for diagnostic RCA evaluation.
