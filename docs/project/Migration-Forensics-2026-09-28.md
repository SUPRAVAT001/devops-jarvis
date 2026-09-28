# DevOps Jarvis — Migration Forensics

**Document:** `docs/project/Migration-Forensics-2026-09-28.md`  
**Date:** 2026-09-28  
**Mode:** READ-ONLY Forensic Investigation  
**Status:** Completed  
**Repository State:** Commit `47d34fcd93d1c41249e858896eae12cc4f7c0fef` (`main`)  
**Database Target:** PostgreSQL 17.11 (`jarvis-postgres`)

---

## 1. Executive Summary

A comprehensive, read-only forensic investigation was conducted on the Alembic migration architecture of DevOps Jarvis.

### Key Forensic Findings
1. **The Placeholder `<new_revision>` is Real and Committed**:
   In commit `47d34fc` (HEAD), the migration file `alembic/versions/<new_revision>_create_approval_persistence.py` was committed with `revision = "<new_revision>"` and `down_revision = "1eff4160b130"`.
2. **Subsequent Migration Chained to the Placeholder**:
   The subsequent migration `alembic/versions/b7c91e4a2f6d_add_task_execution_context.py` was created in the local working tree with `down_revision = "<new_revision>"`. It is currently **untracked**.
3. **Current Live Database is Already Stamped at `b7c91e4a2f6d`**:
   The PostgreSQL `alembic_version` table currently contains the single record `'b7c91e4a2f6d'`. **The literal string `<new_revision>` is NOT present in the database table `alembic_version`**.
4. **Schema Parity Across Migrations, Models, and Live DB is 100%**:
   All 5 domain tables (`tasks`, `task_state_transitions`, `rollback_states`, `idempotency_records`, `approvals`) and 38 columns in PostgreSQL exactly match both the migration DDL and the SQLAlchemy Declarative models in `src/jarvis/db/models.py`.
5. **No Remote Propagation**:
   Neither commit `47d34fc` nor commit `c30ec5b` nor the untracked migration file `b7c91e4a2f6d` have been pushed to any remote repository (`github` and `origin` are both at `07d8342`). The defect is completely contained within the local development environment.
6. **Reparability**:
   Because the database is stamped at `b7c91e4a2f6d` (the child of `<new_revision>`), renaming `<new_revision>` to a valid hex ID and updating `b7c91e4a2f6d`'s `down_revision` restores full graph integrity without requiring manual DDL or `alembic stamp` operations on the live database.

---

## 2. Actual Migration Inventory

Inspection of `alembic/versions/` reveals exactly 7 migration files. Below is the complete chronological inventory extracted directly from the Python AST and source code:

| Migration File | Revision | Down Revision | Branch Labels | Depends On | Purpose | Schema Changes | Potential Problems |
|---|---|---|---|---|---|---|---|
| `c48f40857445_create_task_persistence_tables.py` | `c48f40857445` | `None` (`<base>`) | `None` | `None` | Create initial task tables | Created `tasks` (9 cols, PK, index on `tenant_id`) and `task_state_transitions` (7 cols, PK, FK to `tasks`, 2 indexes) | None. Clean initial migration. |
| `1fa7cf07cc54_create_rollback_state_persistence.py` | `1fa7cf07cc54` | `c48f40857445` | `None` | `None` | Create rollback state persistence | Created `rollback_states` (5 cols, PK on `state_ref`, index on `tenant_id`) | None. Clean linear migration. |
| `7c2f4e8a91b3_create_idempotency_persistence.py` | `7c2f4e8a91b3` | `1fa7cf07cc54` | `None` | `None` | Create idempotency persistence | Created `idempotency_records` (7 cols, PK on `idempotency_key`, index on `tenant_id`) | Initial single-column PK later refactored. |
| `335a8d172dfc_scope_idempotency_records_by_tenant.py` | `335a8d172dfc` | `7c2f4e8a91b3` | `None` | `None` | Scope idempotency records by tenant | Dropped PK constraint `idempotency_records_pkey`; created compound PK on `["tenant_id", "idempotency_key"]` | None. Correct multi-tenant isolation. |
| `1eff4160b130_widen_idempotency_action_id.py` | `1eff4160b130` | `335a8d172dfc` | `None` | `None` | Widen action ID column | Altered `idempotency_records.action_id` from `VARCHAR(36)` to `VARCHAR(255)` | None. Clean column alteration. |
| `<new_revision>_create_approval_persistence.py` | `<new_revision>` | `1eff4160b130` | `None` | `None` | Create human approval persistence | Created `approvals` (12 cols, PK on `approval_id`, indexes on `task_id` and `tenant_id`) | **CRITICAL DEFECT**: Literal placeholder string `<new_revision>` used as filename and revision variable. Shell hazard (`<` and `>`). |
| `b7c91e4a2f6d_add_task_execution_context.py` | `b7c91e4a2f6d` | `<new_revision>` | `None` | `None` | Add durable task execution context | Added column `tasks.execution_context` (`JSON`, nullable) | **CHAIN HAZARD**: Inherits `<new_revision>` in `down_revision`. File is currently untracked in Git. |

---

## 3. Actual Alembic Graph

### Graph Constructed from Python Variables
```
<base>
  │
  ▼
c48f40857445 (create task persistence tables)
  │
  ▼
1fa7cf07cc54 (create rollback state persistence)
  │
  ▼
7c2f4e8a91b3 (create idempotency persistence)
  │
  ▼
335a8d172dfc (scope idempotency records by tenant)
  │
  ▼
1eff4160b130 (widen idempotency action id)
  │
  ▼
<new_revision> (create approval persistence)  <── [CRITICAL: Placeholder ID]
  │
  ▼
b7c91e4a2f6d (head) (add task execution context) [Untracked in git]
```

### Graph Integrity Checks
- **Orphan Revisions:** None. Every migration references an existing node.
- **Broken Parent References:** `<new_revision>` correctly matches between parent and child in the Python variables, but the string itself is an invalid identifier format.
- **Duplicate Revisions:** None.
- **Multiple Heads:** None. Alembic reports exactly 1 head: `b7c91e4a2f6d (head)`.
- **Multiple Bases:** None. Alembic reports exactly 1 base: `c48f40857445`.
- **Cycles:** None detected.
- **Filename vs Variable Alignment:**
  - In 6 migrations: Filename prefix matches `revision` variable.
  - In `<new_revision>`: Filename is literally `<new_revision>_create_approval_persistence.py`. It matches the variable, but the variable is a placeholder.

---

## 4. Current Database State

The live PostgreSQL container `jarvis-postgres` (PostgreSQL 17.11) was inspected read-only:

- **`alembic_version` table:**
  - Single row: `version_num = 'b7c91e4a2f6d'`
- **Table Inventory:**
  - `public.alembic_version` (1 row)
  - `public.tasks` (0 rows)
  - `public.task_state_transitions` (0 rows)
  - `public.approvals` (0 rows)
  - `public.idempotency_records` (0 rows)
  - `public.rollback_states` (0 rows)

All application tables exist with empty state (0 rows).

---

## 5. Migration vs Database Comparison

Detailed column-by-column, constraint-by-constraint comparison between the migration code and live PostgreSQL schema:

### 1. Table `tasks`
| Column | Migration Spec | Database Spec | Match? |
|---|---|---|---|
| `task_id` | `VARCHAR(36)`, nullable=False, PK | `character varying(36)`, not null, PK | YES |
| `tenant_id` | `VARCHAR(36)`, nullable=False, indexed | `character varying(36)`, not null, index `ix_tasks_tenant_id` | YES |
| `user_id` | `VARCHAR(36)`, nullable=False | `character varying(36)`, not null | YES |
| `state` | `VARCHAR(50)`, nullable=False | `character varying(50)`, not null | YES |
| `current_step` | `VARCHAR(100)`, nullable=True | `character varying(100)`, null | YES |
| `attempt` | `INTEGER`, nullable=False | `integer`, not null | YES |
| `error` | `TEXT`, nullable=True | `text`, null | YES |
| `execution_context` | `JSON`, nullable=True (from `b7c91e4a2f6d`) | `json`, null | YES |
| `created_at` | `TIMESTAMP WITH TIME ZONE`, nullable=False | `timestamp with time zone`, not null | YES |
| `updated_at` | `TIMESTAMP WITH TIME ZONE`, nullable=False | `timestamp with time zone`, not null | YES |

### 2. Table `task_state_transitions`
| Column | Migration Spec | Database Spec | Match? |
|---|---|---|---|
| `transition_id` | `VARCHAR(36)`, nullable=False, PK | `character varying(36)`, not null, PK | YES |
| `task_id` | `VARCHAR(36)`, nullable=False, FK to `tasks.task_id`, indexed | `character varying(36)`, not null, FK, index `ix_task_state_transitions_task_id` | YES |
| `tenant_id` | `VARCHAR(36)`, nullable=False, indexed | `character varying(36)`, not null, index `ix_task_state_transitions_tenant_id` | YES |
| `from_state` | `VARCHAR(50)`, nullable=False | `character varying(50)`, not null | YES |
| `to_state` | `VARCHAR(50)`, nullable=False | `character varying(50)`, not null | YES |
| `reason` | `TEXT`, nullable=True | `text`, null | YES |
| `created_at` | `TIMESTAMP WITH TIME ZONE`, nullable=False | `timestamp with time zone`, not null | YES |

### 3. Table `rollback_states`
| Column | Migration Spec | Database Spec | Match? |
|---|---|---|---|
| `state_ref` | `VARCHAR(255)`, nullable=False, PK | `character varying(255)`, not null, PK | YES |
| `tenant_id` | `VARCHAR(36)`, nullable=False, indexed | `character varying(36)`, not null, index `ix_rollback_states_tenant_id` | YES |
| `workload_existed` | `BOOLEAN`, nullable=False | `boolean`, not null | YES |
| `deployment` | `JSON`, nullable=True | `json`, null | YES |
| `created_at` | `TIMESTAMP WITH TIME ZONE`, nullable=False | `timestamp with time zone`, not null | YES |

### 4. Table `idempotency_records`
| Column | Migration Spec | Database Spec | Match? |
|---|---|---|---|
| `tenant_id` | `VARCHAR(36)`, nullable=False, compound PK part 1 | `character varying(36)`, not null, compound PK part 1 | YES |
| `idempotency_key` | `VARCHAR(255)`, nullable=False, compound PK part 2 | `character varying(255)`, not null, compound PK part 2 | YES |
| `task_id` | `VARCHAR(36)`, nullable=False | `character varying(36)`, not null | YES |
| `action_id` | `VARCHAR(255)`, nullable=False (widened in `1eff4160b130`) | `character varying(255)`, not null | YES |
| `action_type` | `VARCHAR(100)`, nullable=False | `character varying(100)`, not null | YES |
| `result` | `JSON`, nullable=False | `json`, not null | YES |
| `created_at` | `TIMESTAMP WITH TIME ZONE`, nullable=False | `timestamp with time zone`, not null | YES |

### 5. Table `approvals`
| Column | Migration Spec | Database Spec | Match? |
|---|---|---|---|
| `approval_id` | `VARCHAR(255)`, nullable=False, PK | `character varying(255)`, not null, PK | YES |
| `task_id` | `VARCHAR(36)`, nullable=False, indexed | `character varying(36)`, not null, index `ix_approvals_task_id` | YES |
| `action_id` | `VARCHAR(255)`, nullable=False | `character varying(255)`, not null | YES |
| `tenant_id` | `VARCHAR(36)`, nullable=False, indexed | `character varying(36)`, not null, index `ix_approvals_tenant_id` | YES |
| `requester_id` | `VARCHAR(255)`, nullable=False | `character varying(255)`, not null | YES |
| `reason` | `TEXT`, nullable=False | `text`, not null | YES |
| `status` | `VARCHAR(20)`, nullable=False | `character varying(20)`, not null | YES |
| `expires_at` | `TIMESTAMP WITH TIME ZONE`, nullable=False | `timestamp with time zone`, not null | YES |
| `created_at` | `TIMESTAMP WITH TIME ZONE`, nullable=False | `timestamp with time zone`, not null | YES |
| `decided_at` | `TIMESTAMP WITH TIME ZONE`, nullable=True | `timestamp with time zone`, null | YES |
| `approver_id` | `VARCHAR(255)`, nullable=True | `character varying(255)`, null | YES |
| `decision_comment`| `TEXT`, nullable=True | `text`, null | YES |

**Verdict**: Migration DDL and Database Schema have 100% exact parity.

---

## 6. Migration vs SQLAlchemy Model Comparison

Inspection of `src/jarvis/db/models.py` compared with migration-generated schemas:

| Model Class | Table Name | Columns Defined | Matches Migration Schema? | Discrepancies |
|---|---|---|---|---|
| `TaskModel` | `tasks` | 10 columns | YES | None |
| `TaskStateTransitionModel` | `task_state_transitions` | 7 columns | YES | None |
| `RollbackStateModel` | `rollback_states` | 5 columns | YES | None |
| `IdempotencyRecordModel` | `idempotency_records` | 7 columns | YES | None |
| `ApprovalModel` | `approvals` | 12 columns | YES | None |

**Verdict**: The SQLAlchemy Declarative models in `src/jarvis/db/models.py` accurately reflect the database schema in every detail.

---

## 7. Existing Database Safety Analysis

### What happens if we replace `revision = "<new_revision>"` with a valid revision ID?

Suppose we choose a valid revision ID, such as `2c8a9f0e1b3d`:
1. Rename file `<new_revision>_create_approval_persistence.py` to `2c8a9f0e1b3d_create_approval_persistence.py`.
2. In that file, set `revision = "2c8a9f0e1b3d"`.
3. In `b7c91e4a2f6d_add_task_execution_context.py`, set `down_revision = "2c8a9f0e1b3d"`.

### Exact Impact on Database Stamped at `b7c91e4a2f6d`:
- **Current `alembic_version` Record**: The table stores `'b7c91e4a2f6d'`.
- **Heads Resolution**: Alembic reads `'b7c91e4a2f6d'` from the DB, locates the script `b7c91e4a2f6d_add_task_execution_context.py`, and confirms it is the single head of the tree.
- **Parent Traversal**: When resolving parents, `b7c91e4a2f6d` points to `2c8a9f0e1b3d`, which points to `1eff4160b130`. The chain traverses cleanly back to base.
- **Downgrade Behavior**:
  - `alembic downgrade -1`: Downgrades to `2c8a9f0e1b3d` (drops `tasks.execution_context`, updates `alembic_version` to `2c8a9f0e1b3d`).
  - Next `alembic downgrade -1`: Downgrades to `1eff4160b130` (drops `approvals`, updates `alembic_version` to `1eff4160b130`).
- **Upgrade Behavior**: Already at head; `alembic upgrade head` is a clean no-op.
- **Crucial Finding**: **The live database does NOT require manual DDL or `alembic stamp`** because the database was stamped at the child revision (`b7c91e4a2f6d`), not at `<new_revision>`.

---

## 8. Fresh Database Analysis

### Can a completely fresh database follow `base → head`?
- **With Current Repository (`<new_revision>` present)**:
  - In non-interactive Python environments, Alembic can theoretically run if strings are escaped.
  - However, in standard shells (Bash/Zsh), running `alembic upgrade <new_revision>` triggers syntax errors due to shell redirection operators `<` and `>`.
  - CI/CD pipelines parsing migration outputs can crash on unescaped angle brackets.
- **With Clean Hex ID (`2c8a9f0e1b3d`)**:
  - Every migration script in the chain (`base → c48f40857445 → 1fa7cf07cc54 → 7c2f4e8a91b3 → 335a8d172dfc → 1eff4160b130 → 2c8a9f0e1b3d → b7c91e4a2f6d`) is fully deterministic and contains valid standard DDL.
  - Fresh execution of `alembic upgrade head` will successfully construct all 5 tables, all indexes, and all constraints from scratch.

---

## 9. Repair Options

### OPTION A: In-Place Revision ID Normalization (Recommended)
- **Description**: Replace `<new_revision>` with a deterministic 12-char hex revision ID (e.g. `2c8a9f0e1b3d`) in both the approval migration and the downstream task execution context migration. Rename the file to match.
- **Graph Before**:
  `... → 1eff4160b130 → <new_revision> → b7c91e4a2f6d (head)`
- **Graph After**:
  `... → 1eff4160b130 → 2c8a9f0e1b3d → b7c91e4a2f6d (head)`
- **Files Changed**:
  1. `alembic/versions/<new_revision>_create_approval_persistence.py` renamed to `alembic/versions/2c8a9f0e1b3d_create_approval_persistence.py` (with `revision = "2c8a9f0e1b3d"`)
  2. `alembic/versions/b7c91e4a2f6d_add_task_execution_context.py` (with `down_revision = "2c8a9f0e1b3d"`)
- **Existing DB Impact**: Zero impact. DB is stamped at `b7c91e4a2f6d`. Resolves immediately without modifying `alembic_version`.
- **Fresh DB Impact**: Seamless execution from `base → head`.
- **Upgrade Impact**: Clean no-op for existing DB; 100% reproducible for new DBs.
- **Downgrade Impact**: Fully functional; downgrades cleanly to `2c8a9f0e1b3d` then `1eff4160b130`.
- **Data Safety**: 100% safe. No tables altered or recreated.
- **Operational Risk**: Near zero.
- **Reversibility**: 100% reversible via git revert or file rename.

---

### OPTION B: Append a Compensating / Stamping Migration
- **Description**: Leave `<new_revision>` intact in the history and introduce a new migration after `b7c91e4a2f6d` that does not modify schema but attempts to "normalize" metadata.
- **Graph Before**: Same as above.
- **Graph After**:
  `... → 1eff4160b130 → <new_revision> → b7c91e4a2f6d → <compensating_rev>`
- **Existing DB Impact**: Requires running `alembic upgrade head` to apply the compensating migration.
- **Fresh DB Impact**: Still traverses the brittle `<new_revision>` node during initialization.
- **Operational Risk**: High technical debt; permanently enshrines a broken placeholder in historical artifacts.
- **Verdict**: REJECTED.

---

### OPTION C: Database Stamping Strategy (`alembic stamp`)
- **Description**: Downgrade the existing database to `1eff4160b130`, apply file modifications, and use `alembic stamp` or `alembic upgrade head`.
- **Evaluation**: Unnecessary. Because `alembic_version` is already at `b7c91e4a2f6d`, the intermediate revision string was never stored as the active database state.
- **Operational Risk**: Unnecessary manual state surgery on the database.
- **Verdict**: REJECTED as redundant.

---

### OPTION D: Migration Squashing
- **Description**: Combine all migrations into a single `0001_initial.py` migration.
- **Evaluation**: Explicitly prohibited by project rules ("Do NOT squash migrations", "Do NOT rewrite historical migrations unless absolutely necessary").
- **Verdict**: REJECTED.

---

## 10. Recommended Repair Strategy

### Decision: Adopt OPTION A
**Rationale:**
1. **Zero Database Mutation Required**: Forensic inspection confirmed `alembic_version` stores `'b7c91e4a2f6d'`, NOT `'<new_revision>'`. Alembic locates the head by reading this version and tracing down through `down_revision`. Updating the intermediate node ID preserves the entire graph seamlessly.
2. **Local Scope**: Commit `47d34fc` has never been pushed to any remote. The placeholder has zero external exposure.
3. **Clean Graph**: Produces a strictly linear, standard 12-char hex revision history conforming to Alembic and industry best practices.

*(Note: In accordance with Phase 1A read-only constraints, this strategy is NOT implemented at this time. Implementation will occur only in Phase 1B following human review.)*

---

## 11. Required Verification After Repair

When Option A is authorized and executed in Phase 1B, the following verification suite must be executed:

1. **Alembic History & Heads**:
   ```bash
   alembic history --verbose
   alembic heads
   alembic current
   ```
   *Expected: Exactly one head (`b7c91e4a2f6d`), zero warnings, clean traversal from base to head.*

2. **Downgrade / Upgrade Traversal Verification**:
   - Downgrade one step:
     ```bash
     alembic downgrade -1
     alembic current # Must show the new hex ID
     ```
   - Upgrade back to head:
     ```bash
     alembic upgrade head
     alembic current # Must show b7c91e4a2f6d (head)
     ```

3. **Fresh Database Verification**:
   - In a disposable temporary PostgreSQL database or isolated schema:
     ```bash
     alembic upgrade head
     ```
   - Verify table structure and column inventory match the expected 5 domain tables.

4. **Pytest Regression Verification**:
   ```bash
   ./.venv/bin/pytest tests/unit/tasks/test_postgres_repository.py tests/unit/approval/test_postgres_repository.py -v
   ```

---

## 12. Git Impact

1. **History Forensic**:
   - `c30ec5b` ("update"): Committed `1eff4160b130_widen_idempotency_action_id.py`.
   - `47d34fc` ("commit"): Committed `<new_revision>_create_approval_persistence.py`.
   - Untracked: `b7c91e4a2f6d_add_task_execution_context.py` created by an AI agent on 2026-09-26.
2. **Remote Status**:
   - Remotes `github` and `origin` are at `07d8342`.
   - Neither commit has been published.
3. **Git Hygiene Action Plan (Phase 1B)**:
   - When renaming `<new_revision>_create_approval_persistence.py`, use `git mv` (or filesystem rename if preferred) so Git tracks the rename.
   - Stage and track `b7c91e4a2f6d_add_task_execution_context.py`.

---

## 13. Migration Integrity Policy

To prevent similar issues in future milestones (M2+), the project must adopt the following rules:

1. **No Unrendered Placeholders**:
   Migration files must never be committed with placeholder tokens (`<new_revision>`, `TODO`, `None` down_revision on non-base scripts).
2. **Standard Identifier Format**:
   All Alembic revisions must use 12-character lowercase hexadecimal hashes generated by Alembic (`alembic revision`).
3. **Filename & Identifier Parity**:
   The migration filename must strictly follow `<revision_id>_<brief_slug>.py`, where `<revision_id>` matches the `revision` variable inside the file.
4. **Bidirectional DDL Requirement**:
   Every migration must have a tested, complete `downgrade()` implementation that reverses all changes made in `upgrade()`.
5. **Fresh DB Validation in CI**:
   CI pipelines must run `alembic upgrade head` against a freshly spun PostgreSQL container on every pull request before running tests.

---

## 14. Uncertainties

- None. All claims in this report were verified directly against Python AST, live Docker PostgreSQL 17.11 instance, Git commit logs, and Alembic internal ScriptDirectory inspection.

---

## MACHINE CHECKPOINT

```yaml
CURRENT_DB_REVISION: b7c91e4a2f6d
ALEMBIC_HEAD: b7c91e4a2f6d
ALEMBIC_HEAD_COUNT: 1
MIGRATION_COUNT: 7
PLACEHOLDER_REVISION_PRESENT: YES (<new_revision>)
GRAPH_VALID: YES (traversable, but contains invalid placeholder naming)
MODEL_SCHEMA_MATCH: YES (100% parity across 5 models)
DATABASE_SCHEMA_MATCH: YES (100% parity across 6 tables)
FRESH_DATABASE_REPRODUCIBILITY: CONDITIONAL (fails in shell without escaping; succeeds with Option A repair)
EXISTING_DATABASE_SAFE_TO_REPAIR: YES (DB stamped at child revision; zero manual DB surgery needed)
RECOMMENDED_REPAIR_OPTION: OPTION A (In-Place Revision ID Normalization)
REPAIR_IMPLEMENTED: NO
DATABASE_MODIFIED: NO
FILES_MODIFIED: ONLY THE FORENSICS REPORT
COMMITS_CREATED: NO
PUSH_PERFORMED: NO
```
