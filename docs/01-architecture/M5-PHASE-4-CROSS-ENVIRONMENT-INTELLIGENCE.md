# M5 Phase 4 — Cross-Environment Change Impact & Engineering Reasoning

**Status:** COMPLETE & GREEN  
**Milestone:** M5 Phase 4  
**Authoritative Reference:** M1 LLD v1.1  
**Timestamp:** October 2026  

---

## 1. Executive Summary

M5 Phase 4 adds deterministic **Cross-Environment Change Impact & Engineering Reasoning** to DevOps Jarvis. Modern cloud systems span multiple deployment stages (`development`, `staging`, `production`), multiple Kubernetes clusters, and ongoing pipeline promotions. When an incident or performance degradation occurs in production, operators must rapidly determine:
1. What upstream changes (deployments, replica adjustments, configuration changes) occurred prior to the incident?
2. Did a change in staging precede the incident in production?
3. Is there evidence of a promotion lineage or artifact progression across environments?
4. Is there configuration, replica, or container image drift between environments?
5. What would be the prospective advisory blast radius if an upstream change is promoted?

M5 Phase 4 answers these questions deterministically using the PostgreSQL Engineering Context Graph, telemetry repositories, and structured reasoning pipelines.

---

## 2. Core Architectural Invariants & Safety Contracts

| Invariant | Description | Enforcement Mechanism |
|---|---|---|
| **Advisory Only (No Autonomous Actions)** | Cross-environment intelligence is purely observational and advisory. It **never** triggers, approves, or executes deployments, promotions, or rollbacks. | Domain model explicit field `advisory_disclaimer`; all services read-only; no hooks into execution orchestrator. |
| **Strict Non-Causal Attribution** | Temporal proximity between an upstream change and a downstream incident indicates correlation, **never** proven causation. | Model `CrossEnvironmentCorrelation` sets `evidence_classification = CORRELATED`; summaries explicitly state `"causality not asserted"`. |
| **Fail-Safe Unindexed Invariant** | If an environment or workload is unindexed in the context graph, the system explicitly reports `is_unknown = True`. It **never** fabricates parity or assumes safety. | `EnvironmentDrift` and `CrossEnvironmentImpactForecast` enforce `is_unknown=True` when nodes are missing. |
| **Stale Telemetry Tracking** | Telemetry and topology observations older than the freshness threshold (15 minutes) are marked `is_stale = True`. | Automatic timestamp inspection against UTC clock. |
| **Strict Multi-Tenant Isolation** | All cross-environment queries, lineages, drift detections, and correlations are strictly scoped to the authenticated tenant. | `tenant_id` mandatory in all domain models, service methods, and FastAPI dependency checks. |
| **Immutable Baseline Integrity** | M1 LLD v1.1 state machine, Stage 2 PlanRisk authority, and zero-mutation policies remain completely untouched. | Zero unauthorized Kubernetes mutation verified before and after execution. |

---

## 3. Subsystem Architecture & Components

```
                    ┌──────────────────────────────────────────────┐
                    │            Engineering Context Graph         │
                    │   (Nodes & Edges in Dev, Staging, Prod)      │
                    └──────────────────────┬───────────────────────┘
                                           │
                                           ▼
                    ┌──────────────────────────────────────────────┐
                    │    CrossEnvironmentIntelligenceService       │
                    ├──────────────────────────────────────────────┤
                    │ • detect_lineage()                           │
                    │ • detect_environment_drift()                 │
                    │ • forecast_change_impact()                   │
                    │ • correlate_cross_environment_events()       │
                    │ • build_cross_environment_context()          │
                    └──────┬───────────────┬────────────────┬──────┘
                           │               │                │
            ┌──────────────▼────────┐      │      ┌─────────▼─────────────┐
            │   FastAPI REST APIs   │      │      │  MultiSourceEvidence  │
            │   (/engineering-      │      │      │       Selector        │
            │     context/...)      │      │      │     (RCA Context)     │
            └──────────────┬────────┘      │      └─────────┬─────────────┘
                           │               │                │
                           ▼               ▼                ▼
                    ┌──────────────────────────────────────────────┐
                    │       Web Console UI (web/index.html)        │
                    │ • Engineering Context Deep Inspector         │
                    │ • Cross-Environment Intelligence Cards       │
                    │ • Promotion Lineages & Environment Drift     │
                    │ • RCA Context Cross-Environment Signals      │
                    └──────────────────────────────────────────────┘
```

### 3.1 Domain Models (`src/jarvis/domain/cross_environment.py`)

- **`EnvironmentType`**: Enum spanning `DEVELOPMENT`, `STAGING`, `PRODUCTION`, `CANARY`, `UNKNOWN`.
- **`EvidenceClassification`**: Classification of epistemic strength:
  - `OBSERVED`: Directly verified from audit logs or cluster states.
  - `CORRELATED`: Temporal or structural correlation with mathematical proof.
  - `INFERRED`: Derived via deterministic heuristic (e.g. version tag progression).
  - `UNKNOWN`: Missing or unverifiable observation.
- **`ChangeLineage`**: Represents the progression of a workload's artifact or configuration across environments:
  - `workload_name`: Subject workload.
  - `source_environment` and `target_environment`.
  - `source_version` and `target_version`.
  - `is_promotion`: Boolean confirming sequential promotion.
  - `divergent_versions`: Boolean flag if environments diverge unexpectedly.
  - `confidence`: Normalized confidence score `[0.0, 1.0]`.
- **`EnvironmentDrift`**: Deterministic comparison of configuration, image, and replica counts:
  - `image_drift`: Boolean flag and respective source/target images.
  - `replica_drift`: Boolean flag and respective source/target replica counts.
  - `config_drift`: Boolean flag for environment variable / config differences.
  - `is_unknown`: Boolean flag when either environment is missing topology data.
- **`CrossEnvironmentImpactForecast`**: Prospective advisory blast radius of promoting an upstream change:
  - `target_environment`: Target of prospective promotion (default `production`).
  - `related_production_workloads` and `related_production_resources`: Identified affected entities.
  - `blast_radius_classification`: Advisory classification (`ISOLATED`, `NAMESPACE`, `CLUSTER`, `MULTI_CLUSTER`).
  - `advisory_disclaimer`: Mandatory non-autonomous advisory disclosure.
- **`CrossEnvironmentCorrelation`**: Temporal correlation between an upstream change and downstream incident:
  - `time_delta_seconds`: Seconds elapsed between upstream change and downstream observation.
  - `evidence_strength`: Normalized strength score based on attribute overlap and temporal proximity.
  - `description`: Plaintext summary explicitly stating non-causal attribution.
- **`CrossEnvironmentContext`**: Complete composite package aggregating lineages, drift evaluations, correlations, and prospective impact forecasts.

### 3.2 Service Implementation (`src/jarvis/graph/cross_environment.py`)

The `CrossEnvironmentIntelligenceService` provides:
1. **`detect_lineage()`**: Scans recorded changes and context graph nodes across environments for shared correlation IDs, commit SHAs, or sequential version progression.
2. **`detect_environment_drift()`**: Queries context nodes for a given workload across two environments and compares image tags, replica counts, and configuration properties.
3. **`forecast_change_impact()`**: Performs multi-hop graph traversal in the target environment starting from the target workload to calculate potential blast radius without performing any mutations.
4. **`correlate_cross_environment_events()`**: Queries preceding changes in upstream environments within a configurable time window (default 24 hours) prior to an observation.
5. **`build_cross_environment_context()`**: Deterministically joins all four analyses into a unified composite object.

### 3.3 RCA Structured Context Integration (`src/jarvis/rca/context.py`)

The `MultiSourceEvidenceSelector` automatically enriches the diagnostic context for root-cause analysis:
- Cross-environment change lineages are ingested into `StructuredRCAContext.change_lineages`.
- Inter-environment drift assessments are stored in `StructuredRCAContext.environment_drift`.
- Upstream change correlations are attached to `StructuredRCAContext.cross_environment_correlations`.
- Diagnostic hypotheses generated by the RCA engine reference these upstream events as non-causal contextual evidence.

### 3.4 Cryptographic Image Digest Provenance (M5.4 Hardening / GAP-4)

To prevent mutable tag overwrite ambiguities (e.g., `checkout-api:1.3.0` overwritten across environments) and enable cryptographic pre-change provenance for M5.5:
1. **Domain Contract**:
   - `ChangeRecord.image_digest: str | None`: Normalized `sha256:<64 hex characters>` container image digest.
   - `ChangeLineage.source_digest` and `ChangeLineage.target_digest`: Immutable cryptographic identities per environment.
   - Strict regex validation (`^sha256:[a-fA-F0-9]{64}$`), case-normalized to lowercase hex. Malformed strings, non-hex characters, URLs, and potential secrets are strictly rejected.
2. **Database Persistence**:
   - Reversible Alembic migration `d2e3f4a5b6c7_add_image_digest_to_change_records.py`.
   - Nullable `image_digest` column (`String(128)`) with tenant-scoped compound index `ix_change_rec_tenant_digest`.
   - Backward compatible with existing records (`image_digest = None`).
3. **5-Tier Evidence Hierarchy**:
   - **Tier 1 (Strong Artifact Identity)**: Same image digest + forward environment progression + chronological order (`confidence = 0.90`, `matching_image_digest`).
   - **Tier 2 (Strongest Promotion Evidence)**: Same image digest + matching pipeline correlation ID (`confidence = 0.98`, `matching_image_digest` + `pipeline_correlation_id`).
   - **Tier 3 (Weaker Tag Promotion)**: Identical version tag without digest (`confidence = 0.85` with correlation ID, `0.70` without).
   - **Divergent Digest Guard**: If two changes share a tag (e.g. `1.3.0`) but have different digests (`sha256:A != sha256:B`), the system explicitly records `digest_divergence` and sets `is_promotion = False` (`DRIFTED_VERSION`, `confidence = 0.95`).
   - **Tier 4 (Correlation/Inferred Only)**: Workload without version or digest (`confidence = 0.40`).
4. **Epistemic Invariant**:
   - Digest equality proves *artifact identity*, not promotion. Promotion requires chronological sequence and forward environment progression.
   - Missing digest never fabricates one or derives fake digests from tags.

---

## 4. REST API Surface (`src/jarvis/api/app.py`)

All endpoints are authenticated and tenant-scoped:

| Endpoint | Method | Purpose |
|---|---|---|
| `/api/v1/engineering-context/change-lineage/{workload_name}` | `GET` | Retrieve sequential change & promotion lineages across environments (includes `source_digest`, `target_digest`). |
| `/api/v1/engineering-context/changes` | `GET` | List recent change records (includes `image_digest`). |
| `/api/v1/engineering-context/cross-environment-impact/{change_id}` | `GET` | Prospective advisory impact forecast for promoting an upstream change. |
| `/api/v1/engineering-context/environment-drift` | `GET` | Compare image, replica, and configuration drift between environments. |
| `/api/v1/engineering-context/change-correlations` | `GET` | Temporal correlation between upstream changes and an incident. |
| `/api/v1/engineering-context/cross-environment/{workload_name}` | `GET` | Assemble unified composite cross-environment intelligence package. |

---

## 5. Web Console UI (`web/index.html`)

The DevOps Jarvis dashboard provides visual engineering intelligence:
1. **Engineering Context Deep Inspector**:
   - Dedicated `✦ Cross-Environment Engineering Intelligence (M5.4)` section.
   - Promotion & Change Lineage display with sequence arrows and commit SHA tags.
   - Environment Drift card comparing Staging vs Production (image tags, replicas, divergence summary).
   - Prospective Promotion Impact Forecast card with clear advisory disclaimer.
   - Temporal correlations list highlighting upstream changes.
2. **Resource Topology Table**:
   - `Cross-Env` button alongside `Deep Context` for single-click workload intelligence.
3. **Incident Detail & RCA View**:
   - `✦ CROSS-ENVIRONMENT SIGNALS & LINEAGE (M5.4)` box in the structured evidence section.

---

## 6. Verification and Testing Results

### 6.1 Test Suite Summary
- **Total Test Baseline:** 1038 passed, 3 skipped, 1 warning (100% passing, 0 failures, 0 regressions).
- **Hardening Unit & Domain Tests Added (25 tests):**
  - `tests/unit/domain/test_graph_domain.py` (image digest regex validation, case normalization, rejection of URLs/secrets/malformed hashes, backward compatibility)
  - `tests/unit/domain/test_cross_environment_domain.py` (`ChangeLineage` digest support, evidence types `matching_image_digest` and `digest_divergence`)
  - `tests/unit/graph/test_graph_repository.py` (persistence and retrieval of `image_digest`, tenant isolation)
  - `tests/unit/graph/test_cross_environment_service.py` (5-tier evidence hierarchy, same digest promotion, digest + correlation ID, tag collision divergence guard, missing digest handling)
  - `tests/unit/api/test_cross_environment_api.py` (REST API serialization of `source_digest`, `target_digest`)
- **Integration E2E Tests (`tests/integration/test_m5_4_cross_environment_e2e.py`):**
  - `test_m5_4_full_cross_environment_lifecycle`
  - `test_m5_4_image_digest_provenance_e2e` (DEV -> STAGING same digest vs STAGING -> PROD tag collision divergence)

### 6.2 Live Verification Script (`scripts/verify_m5_4_live.py`)
Executed live against PostgreSQL, FastAPI, and Minikube:
- Captured before/after cluster state: exactly 16 pods (zero unauthorized mutations).
- Verified live system status: Kubernetes and PostgreSQL connected.
- Seeded 3-environment topology and change records.
- Verified change lineage API (`development -> staging`, confidence 0.95).
- Verified environment drift API (image and replica drift confirmed).
- Verified fail-safe invariant on unindexed environments (`is_unknown=True`).
- Verified advisory impact forecast and mandatory disclaimer.
- Verified cross-environment temporal correlation with non-causal attribution.
- Verified unified cross-environment context assembly.
- Verified strict tenant isolation.

### 6.3 Playwright Browser QA (`scripts/test_browser_m5_4.py`)
Executed with headless Chromium:
- Verified rendering of `✦ Cross-Environment Engineering Intelligence (M5.4)` card.
- Verified display of Change Lineage sequence and Environment Drift indicators.
- Verified Prospective Impact Forecast & non-autonomous advisory disclaimers.
- Verified Incident RCA view displays cross-environment signals.
- Confirmed **0 console errors** and **0 network failures**.
- Captured artifacts:
  - `docs/project/m5_4_01_cross_environment_card.png`
  - `docs/project/m5_4_02_incident_cross_environment.png`

---

## 7. Security & Governance Invariants

DevOps Jarvis adheres strictly to the M1 LLD v1.1 governance baseline:
- No background workers or LLM prompts may initiate code deployments, promotions, or rollbacks without an approved M1 task and Stage 2 simulation pass.
- Cross-environment intelligence is strictly descriptive and advisory.
