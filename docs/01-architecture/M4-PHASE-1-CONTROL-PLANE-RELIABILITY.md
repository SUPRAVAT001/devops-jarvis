# M4 Phase 1 — Control-Plane Reliability, SLOs & Worker Hardening

## 1. Executive Summary

DevOps Jarvis M4 Phase 1 hardens the continuous autonomous SRE control loop into an enterprise-grade, production-resilient distributed control plane. The system can survive unexpected worker crashes, SIGTERM process restarts, temporary PostgreSQL outages, multiple concurrent workers, queue spikes, and stalled operations without dropping, corrupting, or duplicating infrastructure remediations.

All control-plane operations remain strictly bound by the core architectural invariants:
- **No Direct LLM Mutation:** The LLM and worker never execute mutations on Kubernetes, select credentials, or bypass the deterministic Risk, Policy, and Approval engines.
- **Tenant Isolation:** Enforced at the database row level, query level, worker dispatch level, and API level.
- **Stateless PostgreSQL Queue as Single Source of Truth:** No Kafka, Temporal, Redis, or microservices introduced. Concurrency control is achieved via PostgreSQL row-level locking (`SELECT ... FOR UPDATE SKIP LOCKED`).
- **Cryptographic Audit Integrity:** Causation IDs and correlation IDs are preserved across every stage of autonomous progression.

---

## 2. Architecture & Durable Work Leases

### 2.1 The Claim Lifecycle & Durable Leases
Workers claim pending events using an atomic, non-blocking PostgreSQL transaction:
```sql
SELECT * FROM control_loop_events
WHERE status IN ('PENDING', 'RETRYING')
  AND (tenant_id = :tenant_id OR :tenant_id IS NULL)
  AND (lease_expires_at IS NULL OR lease_expires_at < NOW())
ORDER BY priority ASC, created_at ASC
FOR UPDATE SKIP LOCKED
LIMIT 1;
```

Upon claiming an event:
1. `status` transitions to `PROCESSING`.
2. `claimed_by` is set to the claiming `worker_id`.
3. `claimed_at` is set to current UTC time.
4. `heartbeat_at` is updated to current UTC time.
5. `lease_expires_at` is set to `NOW() + lease_duration_seconds` (default: 300s / 5 minutes).
6. `processing_attempt` is incremented.

```
       [ PENDING / RETRYING ]
                 │
                 │ worker.claim_work() (SELECT FOR UPDATE SKIP LOCKED)
                 ▼
          [ PROCESSING ] ◄──────────────┐
                 │                      │ heartbeat() extends lease
                 │ (active lease)       │ every heartbeat_interval_seconds
                 ├──────────────────────┘
                 │
      ┌──────────┴──────────┐
      │                     │
      ▼                     ▼
[ COMPLETED ]        [ RETRYING ] ────(max_retries reached)────► [ DEAD_LETTER ]
(lease cleared,     (exponential backoff,                       (quarantined,
completed_at set)    lease cleared)                              operator requeue)
```

### 2.2 Background Heartbeat Thread
Every active worker executes a background daemon thread per active claim:
- Pings PostgreSQL every `heartbeat_interval_seconds` (default: 30s).
- Executes `UPDATE control_loop_events SET heartbeat_at = NOW(), lease_expires_at = NOW() + INTERVAL '300s' WHERE event_id = :id AND claimed_by = :worker_id`.
- If an operation takes longer than anticipated (e.g., waiting on cluster simulation), the lease is extended continuously until completion.

### 2.3 Stale Claim Recovery
If a worker process experiences an abrupt termination (e.g., `kill -9`, node eviction, OOM):
- The lease naturally expires after `lease_duration_seconds`.
- Stale events are detected when `status = 'PROCESSING'` and `lease_expires_at < NOW()`.
- Active workers automatically run inline recovery during each polling cycle via `_recover_stale_claims()`:
  - If `processing_attempt >= max_attempts`, the event is moved directly to `DEAD_LETTER`.
  - Otherwise, `status` is reset to `RETRYING`, and `claimed_by` and `lease_expires_at` are cleared so another worker can immediately take over.
- The `stale_claims_recovered` counter is incremented and emitted via metrics.

### 2.4 Graceful Shutdown & Immediate Relinquishment
When a worker receives `SIGINT`, `SIGTERM`, or an explicit `stop()` call:
- The worker signals its polling loop to terminate (`_running = False`).
- The active heartbeat thread is cancelled.
- If an event was claimed and is still in progress, the worker explicitly relinquishes its lease:
  ```sql
  UPDATE control_loop_events
  SET status = 'PENDING', claimed_by = NULL, lease_expires_at = NULL
  WHERE event_id = :id AND claimed_by = :worker_id AND status = 'PROCESSING';
  ```
- This prevents other workers from having to wait for the 5-minute lease expiry before claiming the orphaned event.

---

## 3. Database Failure Behavior & Exponential Backoff

All database operations across `PostgresOperationalWorkQueue` are guarded by the `@with_db_retry` decorator:
- **Exceptions Caught:** `OperationalError`, `DatabaseError`, `InterfaceError`, `DBAPIError`.
- **Max Retries:** 3 attempts.
- **Backoff Algorithm:** Exponential backoff with jitter: $T = \min(\text{max\_delay}, \text{base\_delay} \times 2^{\text{attempt}} + \text{jitter})$.
- **Worker Isolation:** If the database becomes completely unreachable, the worker does not crash. It catches the error, increments `database_failures` metric, transitions its internal state to `DEGRADED`, sleeps for the backoff duration, and reconnects once PostgreSQL recovers.

---

## 4. Backpressure & Queue Saturation Management

To protect control-plane nodes from memory exhaustion during telemetry storms:
- **Threshold:** Configured via `QueueConfig.backpressure_threshold` (default: 1,000 ready events).
- **Detection:** `queue.get_queue_stats()` counts events in `PENDING` and `RETRYING` states.
- **Action:**
  - If `ready_events >= threshold`, `backpressure_active` is set to `True`.
  - Ingestion endpoints emit warnings and can shed or throttle non-critical background events while continuing to process `CRITICAL` priority events.
  - The UI and health endpoints expose `backpressure_active = true` for automated alerting.

---

## 5. Event Priorities & Strict Tenant Isolation

### 5.1 Event Priority Hierarchy
Events are claimed in strict order of `priority ASC, created_at ASC`:
| Priority Level | Value | Event Types |
| :--- | :---: | :--- |
| **CRITICAL** | `0` | `INCIDENT_CREATED`, `FAILOVER_SUCCEEDED`, `LOOP_PROTECTION_TRIGGERED` |
| **HIGH** | `1` | `OPERATIONAL_EVENT_RECEIVED`, `APPROVAL_GRANTED`, `EXECUTION_COMPLETED` |
| **MEDIUM** | `2` | `RCA_REQUESTED`, `RCA_COMPLETED`, `REMEDIATION_PROPOSED` |
| **LOW** | `3` | `VERIFICATION_COMPLETED`, `RECOVERY_OBSERVED`, telemetry & feedback events |

High-severity incidents always preempt routine operational events or background verification pings.

### 5.2 Multi-Tenant Isolation
- Workers can be scoped to a single `tenant_id` or operate in global multi-tenant mode (`tenant_id = None`).
- When a worker is scoped to `tenant_a`, queries filter with `WHERE tenant_id = 'tenant_a'`.
- At dispatch time, `_dispatch(event)` validates that `event.tenant_id == self._tenant_id`. Any cross-tenant leakage immediately raises `ValueError("Tenant isolation violation")` without processing.

---

## 6. SLO Tracking & Latency Measurement

The `SLOTracker` monitors end-to-end and stage-level latency across all 10 stages of the autonomous control loop:

| Stage Name | Target SLO | Description |
| :--- | :---: | :--- |
| `ingestion` | 5.0s | Operational event received and enqueued in PostgreSQL |
| `queue_wait` | 30.0s | Time spent waiting in queue before claim |
| `event_processing` | 60.0s | Worker claim to handler completion |
| `incident_creation` | 5.0s | Alert correlation to IncidentModel persistence |
| `rca` | 120.0s | Multi-source telemetry diagnosis and hypothesis selection |
| `remediation_decision`| 30.0s | Bridge validation and Risk/Policy determination |
| `approval_wait` | 3600.0s | Human-in-the-loop approval window |
| `execution` | 120.0s | Deterministic deployment/restart in Kubernetes |
| `verification` | 60.0s | Post-execution health check and error rate verification |
| `e2e_recovery` | 600.0s (10m) | Complete loop from incident start to confirmed recovery |

### Breach Detection & Audit
- If any observed duration exceeds the target, `SLOTracker` records an `SLOBreach`:
  - Enters in-memory ring buffer (up to 500 recent breaches).
  - Emits Prometheus-style metric increment.
  - Updates `ControlLoopEventModel.slo_breach_at` in PostgreSQL.
  - Exposes breach history via `GET /api/v1/control-loop/slos`.

---

## 7. Metrics & Observability

`ControlLoopMetrics` exposes real-time operational indicators via `GET /api/v1/control-loop/status`:
- `events_received_total` / `events_processed_total` / `events_failed_total`
- `events_retried_total` / `events_dead_lettered_total`
- `processing_duration` (avg), `processing_duration_p50`, `processing_duration_p95`, `processing_duration_p99`
- `stale_claims_recovered`
- `database_failures`
- `duplicate_executions_prevented`
- `active_workers`

---

## 8. Worker Health Registry

The singleton `WorkerHealthRegistry` tracks live worker processes:
- **Registration:** Workers register on startup (`worker_id`, `hostname`, `pid`, `tenant_id`).
- **Heartbeat:** Every worker cycle updates `last_heartbeat`.
- **States:** `IDLE`, `PROCESSING`, `DEGRADED`, `STOPPING`, `TERMINATED`.
- **Stale Worker Detection:** If a worker fails to send a heartbeat within `stale_threshold_seconds` (default: 60s), its state is marked `DEGRADED` or `UNHEALTHY`.
- **Query Endpoint:** `GET /api/v1/control-loop/workers`.

---

## 9. Dead-Letter Behavior & Operator Requeue

When an event exceeds `max_attempts` (default: 3):
1. `status` transitions to `DEAD_LETTER`.
2. `dead_lettered_at` is set to `NOW()`.
3. An audit entry is written and a warning is logged.
4. The event is quarantined and will never be claimed by automated workers again.

### Operator Requeue API
Authorized operators can inspect and requeue dead-lettered events:
```http
POST /api/v1/control-loop/dead-letters/{event_id}/requeue
Authorization: Bearer <operator_token>
```
This resets `status = 'PENDING'`, `processing_attempt = 0`, clears `dead_lettered_at`, and re-inserts the event into the queue.

---

## 10. Crash Recovery Matrix

| Scenario | Detection Mechanism | Recovery Response | Invariant Preserved |
| :--- | :--- | :--- | :--- |
| **Worker OOM / `kill -9` during execution** | Lease expiration (`lease_expires_at < NOW()`) | Stale recovery resets event to `RETRYING` or `DEAD_LETTER` | At-least-once delivery; no hung events |
| **Worker `SIGTERM` / Graceful restart** | Signal trap in worker runner | Worker calls `relinquish_lease()`, resetting event to `PENDING` | Zero wait time for surviving workers |
| **PostgreSQL Transient Outage (10-30s)** | `@with_db_retry` catches `OperationalError` | Exponential backoff (3 attempts), worker enters `DEGRADED`, reconnects | Zero worker crashes; zero lost state |
| **Concurrent Workers claim same event** | PostgreSQL row lock (`FOR UPDATE SKIP LOCKED`) | Second worker skips locked row and claims next event | Zero duplicate claims; exactly-once active worker |
| **Runaway processing loop (Slow LLM / Sim)** | Lease heartbeat thread | Heartbeat thread pings DB every 30s and extends lease duration | Valid work is never prematurely stolen |
| **Infinite Error Loop (Buggy payload)** | `processing_attempt >= max_attempts` (3) | Event automatically transitioned to `DEAD_LETTER` | Poison pill quarantined; queue unblocked |
| **Queue Saturation / Alert Flood** | `ready_events > backpressure_threshold` (1,000) | `backpressure_active = true`, high priority processed first | Critical events never delayed by noise |
| **Approval Interruption** | Task state machine `AWAITING_APPROVAL` | Worker emits `APPROVAL_REQUIRED`, pauses, resumes on `APPROVAL_GRANTED` | No bypass of human gate |

---

## 11. Operational Runbook

### 11.1 Inspecting Active Workers
```bash
curl -s http://127.0.0.1:8000/api/v1/control-loop/workers \
  -H "Authorization: Bearer $TOKEN" | jq .
```

### 11.2 Inspecting Stuck Work
Check for events that have been in `PROCESSING` state for longer than 5 minutes:
```bash
curl -s "http://127.0.0.1:8000/api/v1/control-loop/stuck-work?max_age_seconds=300" \
  -H "Authorization: Bearer $TOKEN" | jq .
```

### 11.3 Inspecting Queue Statistics & Backpressure
```bash
curl -s http://127.0.0.1:8000/api/v1/control-loop/queue-stats \
  -H "Authorization: Bearer $TOKEN" | jq .
```

### 11.4 Requeueing a Dead-Lettered Event
```bash
curl -s -X POST http://127.0.0.1:8000/api/v1/control-loop/dead-letters/<EVENT_ID>/requeue \
  -H "Authorization: Bearer $TOKEN" | jq .
```

### 11.5 Inspecting SLO Status & Breaches
```bash
curl -s http://127.0.0.1:8000/api/v1/control-loop/slos \
  -H "Authorization: Bearer $TOKEN" | jq .
```

### 11.6 Tuning Configuration
Adjust environment variables or `WorkerConfig` in `jarvis/control_loop/config.py`:
- `JARVIS_LEASE_DURATION_SECONDS` (default: 300)
- `JARVIS_HEARTBEAT_INTERVAL_SECONDS` (default: 30)
- `JARVIS_MAX_RETRY_ATTEMPTS` (default: 3)
- `JARVIS_BACKPRESSURE_THRESHOLD` (default: 1000)
- `JARVIS_POLL_INTERVAL_SECONDS` (default: 1.0)
