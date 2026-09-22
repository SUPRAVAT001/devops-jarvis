# ADR-005 — Deterministic Kubernetes Rollback Action Contract

- **Status:** PROPOSED
- **Date:** 2026-09-22
- **Decision Owners:** DevOps Jarvis Architecture
- **Related:** LLD v1.1, ADR-001, ADR-002, ADR-003, ADR-004

---

## 1. Context

LLD v1.1 requires Stage 2 Plan-Level Risk Assessment to:

- evaluate the complete execution plan
- detect planner drift
- determine whether rollback is feasible
- generate a rollback plan
- store the rollback plan before execution begins

The current implementation defines:

- `ActionType.ROLLBACK_WORKLOAD`
- `DeploymentAction.rollback_action_id`
- `PlanRiskAssessment.rollback_feasible`
- `PlanRiskAssessment.rollback_plan`

However, LLD v1.1 does not define a concrete `RollbackAction`
schema or the complete deterministic rules for constructing one.

The existing task persistence design in ADR-004 also does not define
rollback-specific persistence. ADR-004 establishes `task_steps` as the
future persistence boundary for execution-step state and idempotency,
while the complete workflow/event persistence model remains deferred.

The current Kubernetes executor can inspect an existing Deployment and
perform create or patch operations, but it does not currently capture
the pre-execution Deployment state required for a concrete rollback.

Therefore rollback must be introduced without assigning Kubernetes
state inspection to the Risk Engine or placing infrastructure snapshots
directly into the core Task record.

---

## 2. Decision

DevOps Jarvis will represent Kubernetes rollback operations as explicit,
typed infrastructure actions.

Rollback actions must pass through the same deterministic Execution
Controller boundary as forward actions.

The architecture is:

    DeploymentAction
          |
          | rollback_action_id
          v
    RollbackAction
          |
          v
    Execution Controller
          |
          v
    Kubernetes Python Client
          |
          v
    Kubernetes API

Rollback actions must never be generated as shell commands, raw kubectl
commands, or arbitrary Kubernetes API requests.

The LLM does not generate, modify, authorize, or execute rollback actions.

Rollback planning is deterministic and remains separate from capturing
the actual Kubernetes state that existed immediately before mutation.

The Risk Engine must not directly query Kubernetes merely to construct
a rollback plan.

---

## 3. Rollback Action Contract

M1 will introduce a concrete typed `RollbackAction` model derived from
`ActionSchema`.

The action type is:

    kubernetes.rollback_workload

A rollback action must contain enough typed information to identify:

- the tenant
- the originating task
- the rollback action
- the protected deployment/action
- the Kubernetes cluster
- the namespace
- the workload being rolled back
- the deterministic rollback target/reference

The rollback target/reference must be represented by typed fields rather
than shell commands, raw kubectl arguments, or arbitrary Kubernetes API
payloads.

M1 will use the following typed rollback-action fields:

- `schema_version`
- `action_type`
- `action_id`
- `task_id`
- `tenant_id`
- `idempotency_key`
- `cluster`
- `namespace`
- `workload_name`
- `source_action_id`
- `rollback_state_ref`

`source_action_id` identifies the forward `DeploymentAction` that
created the rollback requirement.

`rollback_state_ref` identifies the persisted pre-execution state that
the Kubernetes execution boundary captured for this task step.

The rollback action itself does not contain the full Kubernetes
Deployment object.

A rollback action must not contain:

- shell commands
- arbitrary kubectl arguments
- arbitrary Kubernetes API requests
- LLM-generated execution instructions

---

## 4. Deterministic Rollback Planning

Stage 2 Risk Assessment is responsible for determining whether rollback
is feasible and, when feasible, producing the typed rollback plan.

Rollback planning is deterministic.

For an M1 deployment, rollback planning must operate only on information
available within the deterministic planning/risk boundary.

The planner and Risk Engine must not rely on LLM confidence or
LLM-generated execution instructions.

If the required rollback information cannot be represented safely by the
supported typed action contract:

    rollback_feasible = false
    rollback_plan = null

The system must not invent a rollback target.

The distinction is intentional:

- `rollback_plan` describes the typed operation Jarvis intends to use
  for rollback.
- The infrastructure execution boundary is responsible for obtaining
  and preserving the actual pre-mutation Kubernetes state required to
  execute that operation safely.

---

## 5. Execution-State Persistence

Rollback information must not be added directly to the core `TaskModel`
as an opaque Kubernetes snapshot.

ADR-004 defines `task_steps` as the intended persistence boundary for
execution-step state and idempotency. Rollback-specific execution
metadata should therefore be associated with the relevant task step
rather than expanding the core task record with infrastructure-specific
state.

The persisted execution metadata must remain:

- tenant-scoped
- task-scoped
- deterministic
- auditable
- sufficient for crash recovery

The concrete physical schema for rollback execution metadata will be
defined when the task-step persistence implementation is introduced.

The existing `TaskRepository` abstraction remains the boundary for
durable task persistence.

---

## 6. Pre-Execution Kubernetes State

The Kubernetes execution boundary must capture the relevant
pre-mutation state before a forward DeploymentAction modifies an existing
Deployment.

The capture operation must occur after all authorization, policy,
simulation, and execution-controller validation required by the normal
pipeline has passed, but before the Kubernetes mutation occurs.

Conceptually:

    Execution Controller
          |
          v
    Kubernetes Executor
          |
          +--> capture pre-execution state
          |
          +--> execute DeploymentAction
          |
          +--> verify resulting state

The captured state is infrastructure execution data, not Risk Engine
input.

For a new Deployment where no previous workload exists, rollback
feasibility may be false unless the supported rollback contract explicitly
defines a safe restoration behavior.

The exact Kubernetes state representation and storage mechanism remain
part of the concrete rollback implementation.

---

## 7. Execution Safety

Rollback actions are subject to the same execution-control principles
as forward actions.

Before execution, the Execution Controller must validate:

- action schema
- allowed action type
- tenant ownership
- task state
- target cluster
- target namespace
- resource parameters
- authorization/policy
- idempotency

Rollback execution must use the Kubernetes Python client through the
typed execution tool defined by ADR-003.

No rollback path may bypass the Execution Controller.

---

## 8. Simulation

Rollback plans must be representable within the existing simulation
boundary before execution.

Simulation must remain deterministic and must not modify or contact
Kubernetes state.

Rollback simulation and rollback execution are separate concerns.

Simulation validates that the typed rollback operation is structurally
and policy-valid; it does not replace capture of actual pre-execution
Kubernetes state.

---

## 9. Failure and Recovery

The existing Task state machine provides:

    ROLLING_BACK
    ROLLED_BACK
    ROLLBACK_TIMED_OUT
    ROLLBACK_FAILED
    PARTIALLY_EXECUTED

These states remain the lifecycle boundary for rollback execution.

Rollback failure must not silently report the original operation as
successful.

The durable task-step execution metadata and rollback information must
remain available for recovery and human investigation.

Idempotency must prevent the same rollback step from being executed
multiple times after retries or process recovery.

---

## 10. Testing Strategy

The rollback implementation will require:

- RollbackAction schema validation tests
- deterministic rollback-plan generation tests
- planner-drift tests
- rollback feasibility tests
- pre-execution state capture tests
- task-step persistence round-trip tests
- tenant-scoping tests
- simulation tests
- Execution Controller validation tests
- rollback failure/timeout state-transition tests
- idempotency and crash-recovery tests

Tests must verify that rollback actions cannot bypass the Execution
Controller.

Tests must also verify that a rollback target is never invented when
the required pre-execution state is unavailable.

---

## 11. Consequences

### Positive

- Rollback becomes an explicit typed operation.
- Rollback behavior remains deterministic.
- LLM output cannot directly control rollback execution.
- Infrastructure state capture remains inside the infrastructure boundary.
- The core Task record remains infrastructure-agnostic.
- Existing bounded-autonomy and execution-control boundaries remain intact.
- Rollback execution can be made recoverable and idempotent.

### Negative

- Additional domain and persistence models are required.
- Rollback planning adds deterministic infrastructure logic.
- Kubernetes pre-execution state must be captured before mutation.
- Rollback execution increases execution-controller and executor
  complexity.
- The exact Kubernetes rollback target representation still needs to be
  finalized.

---

## 12. Scope

This ADR defines the architectural contract for deterministic Kubernetes
rollback actions and rollback execution metadata.

It does not define:

- automatic rollback triggers
- multi-cluster rollback
- cross-workload transactional rollback
- rollback of arbitrary Kubernetes resources
- production disaster-recovery procedures
- advanced deployment-history management
- the final physical schema of `task_steps`
- advanced Kubernetes deployment-history storage

These capabilities require separate architecture decisions or later
implementation contracts.

---

## 13. Deferred Decisions

The following remain deferred:

- exact physical representation of the persisted rollback state
- physical persistence schema for rollback execution metadata
- automatic rollback triggers
- multi-workload transactional rollback
- cross-cluster rollback
- rollback across unrelated infrastructure providers
- advanced deployment/version history storage
- production-scale rollback orchestration

These decisions must be finalized before the corresponding implementation
is introduced.

---

## 14. Implementation Sequence

Implementation will proceed incrementally:

1. Finalize the concrete `RollbackAction` domain contract.
2. Define the deterministic rollback-target semantics.
3. Define the pre-execution Kubernetes state representation.
4. Add task-step persistence for rollback execution metadata.
5. Add deterministic rollback-plan generation.
6. Integrate rollback output into Stage 2 risk assessment.
7. Add simulation support.
8. Add Execution Controller validation.
9. Implement Kubernetes pre-execution state capture.
10. Implement Kubernetes rollback execution.
11. Add rollback failure, timeout, idempotency, and recovery tests.

---

## 15. Relationship to LLD v1.1

This ADR fills an implementation-level gap in LLD v1.1.

LLD v1.1 requires rollback feasibility and rollback-plan generation but
does not define:

- the concrete `RollbackAction` schema
- the rollback-target representation
- the pre-execution Kubernetes state representation
- the physical persistence representation

This ADR makes the architectural boundaries explicit while preserving
the LLD v1.1 requirements and bounded-autonomy architecture.

The unresolved concrete fields remain intentionally deferred rather than
being invented without an implementation contract.

If future rollback requirements conflict with this ADR or LLD v1.1, the
architecture must be reviewed before implementation proceeds.
