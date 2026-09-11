# ADR-004 — Task Persistence and PostgreSQL Data Model

- **Status:** ACCEPTED
- **Date:** 2026-09-11
- **Decision Owners:** DevOps Jarvis Architecture
- **Related:** LLD v1.1, ADR-001, ADR-002, ADR-003

---

## 1. Context

DevOps Jarvis requires durable task and workflow state.

The approved LLD v1.1 defines the following requirements:

- All task state transitions must be persisted to PostgreSQL before the
  associated action executes.
- Tasks in non-terminal, non-waiting states must be recoverable after a
  process restart.
- Tasks in `AWAITING_APPROVAL` must remain available after restart so that
  their approval window can continue.
- Idempotency keys must prevent re-execution of completed steps.
- Tasks are associated with a `tenant_id`.
- PostgreSQL Row-Level Security (RLS) is explicitly not enforced during M1;
  application-level tenant scoping is used instead.
- Database models and migrations belong under the database layer and are
  managed through Alembic.

The current M1 implementation uses an in-memory repository:

    TaskStateMachine
          |
          v
    InMemoryTaskRepository
          |
          v
        dict

This is suitable for unit tests and local development but does not provide
durability across process restarts.

The existing LLD specifies persistence behavior but does not define the
complete physical PostgreSQL schema. A concrete database design is therefore
required.

---

## 2. Decision

DevOps Jarvis will use PostgreSQL as the durable persistence store for task
workflow state.

The application will access task persistence through the existing
`TaskRepository` abstraction.

The initial repository architecture will be:

    TaskStateMachine
           |
           v
    TaskRepository
       /       \
      /         \
InMemory      PostgreSQL
Repository    Repository

The state machine will remain independent of the physical persistence
implementation.

The PostgreSQL implementation will use:

- SQLAlchemy for database access and ORM models.
- Alembic for version-controlled database migrations.
- PostgreSQL as the durable relational database.

---

## 3. M1 Data Model

M1 will initially introduce three related tables.

### 3.1 `tasks`

Stores the current durable snapshot of each task.

Required fields:

- `task_id` — primary key
- `tenant_id` — owning tenant
- `user_id` — requesting user
- `state` — current `TaskState`
- `current_step` — current workflow step, nullable
- `attempt` — current attempt count
- `error` — latest task error, nullable
- `created_at` — task creation timestamp
- `updated_at` — last task modification timestamp

Conceptual model:

    tasks
    ├── task_id PK
    ├── tenant_id
    ├── user_id
    ├── state
    ├── current_step
    ├── attempt
    ├── error
    ├── created_at
    └── updated_at

### 3.2 `task_state_transitions`

Stores the durable history of task state changes.

Required fields:

- `transition_id` — primary key
- `task_id` — foreign key to `tasks`
- `tenant_id` — tenant scope
- `from_state` — previous state
- `to_state` — new state
- `reason` — optional transition reason
- `created_at` — transition timestamp

Conceptual relationship:

    tasks 1 ───────── * task_state_transitions

The current state is stored in `tasks` for efficient retrieval, while the
transition table preserves lifecycle history for debugging, recovery,
observability, and future audit integration.

### 3.3 `task_steps`

Stores execution-step state and idempotency information.

Required fields:

- `step_id` — primary key
- `task_id` — foreign key to `tasks`
- `tenant_id` — tenant scope
- `step_name` — logical workflow step
- `idempotency_key` — unique execution key
- `status` — step execution status
- `attempt` — step attempt count
- `created_at` — creation timestamp
- `updated_at` — last modification timestamp

The `idempotency_key` will be used to prevent an already completed execution
step from being executed again after retries or process recovery.

---

## 4. Transactional State Persistence

Task state updates and their transition history must be persisted
transactionally.

For transitions associated with an infrastructure action, the durable task
state must reach the required state before the associated action is executed.

The intended execution ordering is:

    State transition
          |
          v
    PostgreSQL commit
          |
          v
    Execution Controller
          |
          v
    Infrastructure action

The system must not execute an infrastructure action and only afterward
attempt to persist the required task state.

---

## 5. Crash Recovery

On Jarvis restart:

1. Load non-terminal tasks from PostgreSQL.
2. Identify tasks that were in non-terminal, non-waiting states.
3. Mark those tasks as `FAILED` with a crash-recovery reason.
4. Preserve tasks in `AWAITING_APPROVAL`.
5. Use persisted step/idempotency information to prevent completed steps
   from being executed again.

Crash recovery must be deterministic and must not rely on in-memory state
from the previous process.

---

## 6. Multi-Tenancy

Every persisted task-related record will contain `tenant_id`.

M1 will enforce tenant scoping at the application/repository layer.

PostgreSQL Row-Level Security is explicitly deferred during M1, consistent
with LLD v1.1.

No repository operation should retrieve or modify a task outside the
tenant scope supplied by the calling application context.

Full PostgreSQL RLS enforcement is deferred until the platform moves toward
multi-tenant production deployment.

---

## 7. Repository Boundary

The orchestration and task state machine layers must depend on the
`TaskRepository` contract rather than directly on SQLAlchemy or PostgreSQL.

The repository is responsible for persistence operations.

The task state machine remains responsible for:

- lifecycle rules
- valid state transitions
- task-level domain behavior

The database repository must not bypass the domain state-transition rules.

---

## 8. Testing Strategy

The existing `InMemoryTaskRepository` will remain available for:

- unit tests
- fast development
- deterministic state-machine tests

The PostgreSQL repository will receive:

- repository integration tests
- persistence/retrieval tests
- duplicate/idempotency tests
- transaction tests
- state transition persistence tests
- tenant-scoping tests
- restart/crash-recovery tests

The existing unit test suite must remain independent of a running PostgreSQL
instance.

---

## 9. Consequences

### Positive

- Task state survives process restarts.
- State transitions become durable.
- Workflow history is retained.
- Idempotency can be enforced persistently.
- PostgreSQL can later support additional Jarvis entities.
- The orchestration layer remains independent of database technology.
- In-memory tests remain fast.
- Schema changes are version-controlled through Alembic.

### Negative

- PostgreSQL becomes a required runtime dependency for durable execution.
- Database connection and transaction management add complexity.
- Migrations must be maintained.
- Persistence failures become an additional failure mode.
- M1 development requires a local PostgreSQL environment for integration
  tests.

---

## 10. Alternatives Considered

### A. Keep only in-memory task storage

Rejected.

It cannot satisfy durable workflow state or crash-recovery requirements.

### B. Store task state directly in Redis

Rejected for durable task state.

Redis may be used elsewhere in the platform for cache/session/context
purposes, but PostgreSQL is the selected durable relational store for task
workflow state.

### C. Write raw SQL throughout the application

Rejected.

It would couple business logic to the database implementation and make
testing and future schema evolution harder.

### D. Use PostgreSQL directly from `TaskStateMachine`

Rejected.

The state machine must remain independent from the persistence technology.
The repository abstraction provides the required boundary.

---

## 11. Scope

This ADR defines the M1 task persistence foundation.

It does not define the complete future Jarvis database schema.

Future entities such as:

- users
- projects
- approvals
- policies
- audit records
- clusters
- credentials
- incidents
- agent runs

will be addressed by separate designs or ADRs when their implementation
becomes part of the relevant milestone.

---

## 12. Deferred Decisions

The following are intentionally deferred:

- PostgreSQL Row-Level Security
- Multi-tenant physical database isolation
- Database high availability
- PostgreSQL replication
- Disaster recovery architecture
- Connection pooling strategy at production scale
- Partitioning of transition/history tables
- Long-term audit storage architecture
- Full workflow/event persistence model
- Production database backup strategy

These decisions will be revisited before production multi-tenant deployment.

---

## 13. Implementation Sequence

The implementation will proceed incrementally:

1. Define SQLAlchemy database models.
2. Add Alembic.
3. Create initial migration.
4. Start local PostgreSQL.
5. Implement `PostgresTaskRepository`.
6. Add PostgreSQL integration tests.
7. Verify transactional state persistence.
8. Add crash-recovery behavior.
9. Make PostgreSQL the durable M1 runtime repository.
10. Retain the in-memory repository for unit tests.

---

## 14. Relationship to LLD v1.1

This ADR implements the persistence requirements defined by LLD v1.1.

It makes the physical database design explicit where the LLD intentionally
does not prescribe individual table structures.

If future implementation requirements conflict with this ADR or LLD v1.1,
the architecture must be reviewed and the relevant ADR/LLD updated before
implementation proceeds.
