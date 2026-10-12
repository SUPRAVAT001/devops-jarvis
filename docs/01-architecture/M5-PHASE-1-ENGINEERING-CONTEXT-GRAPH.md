# M5 Phase 1 — Engineering Context Graph & Change Intelligence

## 1. Objective

The objective of **Milestone 5 Phase 1** is to give **DevOps Jarvis** a structured, deterministic representation of its engineering environment. By building a unified, multi-source context layer, Jarvis gains the capability to understand:

- What infrastructure and software resources exist in the cluster fleet
- How resources relate (containment, routing, selection, configuration, and dependencies)
- What changed recently (deployments, image updates, replica adjustments, configuration edits, failovers, tasks)
- What operational events, incidents, and health/drift findings affect those resources
- What historical remediation and post-incident learning context exists
- What the likely advisory blast radius of an anomaly or change is

Crucially, this phase establishes the **structured context layer first**, while preserving the authoritative deterministic safety and control plane. M5 intelligence feeds the control plane — it never bypasses it.

---

## 2. Scope

- **Deterministic Context Graph Data Model**: `ContextNode`, `ContextEdge`, `ChangeRecord`, `TemporalCorrelation`, `ImpactAnalysis`, and `EngineeringContext`.
- **Relational Persistence**: PostgreSQL tables `context_nodes`, `context_edges`, and `change_records` with strict tenant scoping and migration support (`c1d2e3f4a5b6`).
- **Deterministic Topology Builder & Cycle-Safe Traversal**: Ingestion of Kubernetes namespaces, workloads, services, and configs into typed nodes and edges.
- **Change Intelligence Engine**: Deterministic tracking of change events and non-causal temporal and structural correlation with observations.
- **Advisory Blast-Radius Analyzer**: Advisory calculation of direct vs transitive impact, affected namespaces, and classification (`ISOLATED`, `NAMESPACE`, `CLUSTER`, `MULTI_CLUSTER`, `UNKNOWN`).
- **Engineering Context Service**: Cross-milestone composition layer combining M2 (Incidents, RCA, Evidence), M3 (Cluster Registry, Routing), M4.1 (Control Loop), M4.2 (Post-Incident Memory), and M4.3 (Health & Drift Intelligence).
- **Tenant-Scoped REST APIs**: Endpoints under `/api/v1/engineering-context/*`.
- **Frontend Dashboard**: Operator interface in `web/index.html` featuring topology inventory, change timeline, and deep context inspection with advisory blast-radius visualization.

---

## 3. Non-Goals

The following capabilities are explicitly out of scope for M5 Phase 1:
- Multi-agent orchestration frameworks (LangGraph, AutoGen, CrewAI).
- Autonomous infrastructure mutation or code modifications.
- LLM-generated topology as authoritative ground truth.
- Asserting causal relationships (`caused_by`) without deterministic mathematical/forensic proof.
- Bypassing the M1 `RiskEngine`, `PolicyEngine` (OPA), `ApprovalWorkflow`, `ExecutionController`, or `KubernetesExecutor`.
- Migration to a standalone graph database (e.g. Neo4j).
- Autonomous policy or approval adjustments.

---

## 4. Architecture

```mermaid
graph TD
    subgraph "Authoritative Platform Registries (M1-M4)"
        K8s["Kubernetes API / Minikube Fleet"]
        Incidents["M2 Incidents & Evidence"]
        Health["M4.3 Health & Drift Findings"]
        Memory["M4.2 Post-Incident Learning"]
        Tasks["M1 Tasks & Remediation"]
    end

    subgraph "M5 Phase 1 — Context & Intelligence Core"
        Topo["Deterministic Topology Builder"]
        Traversal["Cycle-Safe Graph Traversal"]
        ChangeEng["Change Intelligence Engine"]
        Blast["Advisory Blast-Radius Analyzer"]
        Repo["PostgresContextGraphRepository<br/>(Strict Tenant Isolation)"]
        Service["EngineeringContextService"]
    end

    subgraph "Interfaces & Control Plane"
        API["FastAPI /api/v1/engineering-context/*"]
        UI["Web UI Dashboard (web/index.html)"]
        ControlPlane["M1 Deterministic Safety & Control Plane<br/>(RiskEngine, PolicyEngine, Approval)"]
    end

    K8s -->|Observed State| Topo
    Tasks -->|Observed Changes| ChangeEng
    Incidents & Health & Memory -->|Advisory Signals| Service

    Topo --> Repo
    ChangeEng --> Repo
    Repo --> Traversal
    Traversal --> Blast
    Blast --> Service
    ChangeEng --> Service

    Service --> API
    API --> UI
    Service -.->|Advisory Context Only| ControlPlane
```

---

## 5. Data Model

All models are defined in `src/jarvis/domain/graph.py` with strict Pydantic v2 schemas (`extra="forbid"`) and UTC timestamp enforcement:

### 5.1 ContextNode
Represents a physical or logical entity in the engineering topology:
- `node_id`: Unique identifier (UUID).
- `tenant_id`: Mandatory tenant scope.
- `node_type`: Strongly-typed taxonomy (`NodeType`).
- `external_id`: Natural identifier from source system (e.g., `cluster/ns/workload`).
- `name`: Human-readable display name.
- `namespace`, `cluster_id`, `environment`: Cluster coordinates.
- `labels`, `properties`: Sanitized metadata (passwords, tokens, and kubeconfig redacted).
- `observed_at`, `created_at`, `updated_at`: Verification timestamps.
- `is_active`: Lifecycle flag.

### 5.2 ContextEdge
A typed, directed relationship between two nodes:
- `edge_id`, `tenant_id`: Identification and tenant isolation.
- `source_node_id`, `target_node_id`: Endpoints (foreign keys with cascade delete).
- `edge_type`: Strongly-typed relation (`EdgeType`).
- `confidence`: `ConfidenceLevel` (`FACT`, `HIGH`, `MEDIUM`, `LOW`, `UNKNOWN`).
- `rationale`: Human/audit explanation for the link.
- `temporal_offset_seconds`: Time delta for temporal links.
- `properties`: Sanitized metadata.

### 5.3 ChangeRecord
A deterministic ledger entry of an observed configuration or state alteration:
- `change_id`, `tenant_id`: Identity and scope.
- `change_kind`: `ChangeKind` (`workload_deployed`, `image_changed`, `replica_changed`, `configuration_changed`, `failover_executed`, `rollback_executed`, etc.).
- `source_type`, `source_id`: Originating entity (e.g. task ID, deployment).
- `target_resource_id`, `workload_name`, `namespace`, `cluster_id`: Resource coordinates.
- `description`: Factual description of the event.
- `previous_value`, `new_value`: Before/after state.
- `changed_at`: Authoritative event timestamp.
- `correlation_id`, `causation_id`: Distributed tracing metadata.

### 5.4 TemporalCorrelation
A structured non-causal association between a change and an observation:
- `change_id`, `observation_id`, `observation_type`: Correlated entities.
- `time_delta_seconds`: Signed elapsed seconds between change and observation.
- `shared_resources`: Structural overlap (workload name, namespace).
- `description`: Strictly non-causal explanation.

### 5.5 ImpactAnalysis
Advisory blast-radius evaluation:
- `subject_node_id`, `subject_type`: Target entity.
- `blast_radius_classification`: `ISOLATED`, `NAMESPACE`, `CLUSTER`, `MULTI_CLUSTER`, or `UNKNOWN`.
- `directly_affected_node_ids`, `transitively_affected_node_ids`: Discovered affected nodes.
- `affected_namespaces`, `affected_clusters`: Scope boundaries.
- `total_potentially_affected`: Total count.
- `max_dependency_depth`: Maximum explored traversal depth.
- `topology_complete`: Boolean indicator of manifest completeness.
- `analysis_notes`: Advisory guidance with explicit boundary warnings.

### 5.6 EngineeringContext
The primary aggregate composing multi-source intelligence:
- Combines identity, upstream dependencies, downstream related services, recent changes, active health and drift findings, related incidents, post-incident learning IDs, temporal correlations, and advisory impact analysis.

---

## 6. Node Types

Defined in `NodeType`:
- `tenant`, `environment`, `cluster`, `namespace`
- `workload`, `pod`, `service`, `deployment`
- `configuration`, `dependency`, `infrastructure_resource`
- `operational_event`, `incident`, `health_finding`, `drift_finding`
- `remediation_proposal`, `task`, `change`

---

## 7. Edge Types

Defined in `EdgeType`:
- `contains`: Structural hierarchy (Cluster -> Namespace -> Workload).
- `runs_on`: Execution hosting (Pod -> Node/Cluster).
- `selects`: Kubernetes service label selector match.
- `routes_to`: Ingress or service traffic delivery.
- `depends_on`: Upstream functional dependency.
- `configured_by`: Association with ConfigMap, Secret, or environment setting.
- `changed_by`: Association between a resource and a change record.
- `affected_by`: Downstream degradation correlation.
- `correlated_with`: Temporal or statistical correlation.
- `associated_with`: General non-causal association.
- `generated_from`: Provenance relation.
- `remediation_for`: Task/proposal targeting an incident.
- `observed_on`: Observation/finding anchored to a resource.

---

## 8. Fact vs Inference Boundary

The graph rigorously maintains the boundary between verified facts and inferences:
1. **Deterministic Facts (`ConfidenceLevel.FACT`)**:
   - Manifest relationships: Service selectors, namespace containment, pod templates, ConfigMap mounts.
   - Authoritative ledger items: Completed task execution records, image hash updates.
2. **Inferences (`ConfidenceLevel.HIGH`, `MEDIUM`, `LOW`)**:
   - Temporal correlations between a change and a subsequent health degradation.
   - Structural overlaps across shared namespaces.
3. **Causal Invariance**:
   - The edge type `caused_by` is intentionally forbidden from the schema.
   - Descriptions must adhere to factual templates: *"Change X occurred 42.0 seconds before HealthFinding Y on workload Z"*, never asserting unproven causality.

---

## 9. Change Intelligence

The `ChangeIntelligenceEngine` provides:
- Recording of changes with before/after state transitions.
- Automatic creation of a `ContextNode` of type `change` and a `changed_by` edge to the affected workload.
- Temporal and structural correlation against health findings and incidents within configurable sliding windows (default: 15 minutes).
- Generation of non-causal `TemporalCorrelation` records and graph edges.

---

## 10. Impact Analysis & Blast-Radius Model

The `BlastRadiusAnalyzer` computes advisory impact scope via cycle-safe, breadth-first graph traversal of downstream dependents:
- **Direct Impact (Depth = 1)**: Services directly selecting the workload, or configurations directly consumed.
- **Transitive Impact (Depth > 1)**: Upstream consumers or dependent workloads traversing transitive `depends_on` or `routes_to` links.
- **Taxonomy**:
  - `ISOLATED`: Zero downstream dependents; only the target is affected.
  - `NAMESPACE`: Dependents confined entirely within the target's namespace.
  - `CLUSTER`: Dependents cross namespaces within the same cluster.
  - `MULTI_CLUSTER`: Dependents span multiple clusters.
  - `UNKNOWN`: Incomplete topology data or subject node missing.

---

## 11. Tenant Isolation & Security Invariants

1. **Mandatory Tenant Predicate**: Every database query on `context_nodes`, `context_edges`, and `change_records` includes a `tenant_id` filter.
2. **Cross-Tenant Access Prevention**: Cross-tenant queries return `None` or empty lists; cross-tenant edge traversal is impossible.
3. **Automated Secret Scrubbing**: All properties, labels, and metadata dictionaries are sanitized upon ingestion; passwords, tokens, API keys, private keys, and kubeconfig strings are replaced with `[REDACTED]`.
4. **Pure Observation Path**: The context service uses standard read-only client libraries. Subprocess execution, `os.system`, `shell=True`, and arbitrary `kubectl` invocations are strictly forbidden.
5. **Advisory Barrier**: Graph and impact data are marked advisory. They inform operator understanding and feed future reasoning, but cannot approve tasks, authorize remediation, or bypass the `PolicyEngine`.

---

## 12. API Contracts

All endpoints require JWT authentication with tenant scoping:

| Method | Path | Summary |
|---|---|---|
| `GET` | `/api/v1/engineering-context/resources` | List context nodes with optional type/namespace filters |
| `GET` | `/api/v1/engineering-context/resources/{resource_id}` | Retrieve details for a single context node |
| `GET` | `/api/v1/engineering-context/dependencies/{resource_id}` | Traverse upstream and downstream topology dependencies |
| `GET` | `/api/v1/engineering-context/impact/{resource_id}` | Compute advisory blast radius and affected scope |
| `GET` | `/api/v1/engineering-context/changes` | List recorded change events |
| `GET` | `/api/v1/engineering-context/changes/{change_id}` | Retrieve a specific change record |
| `GET` | `/api/v1/engineering-context/workloads/{workload_id}` | Assemble composite engineering context for a workload |
| `GET` | `/api/v1/engineering-context/incidents/{incident_id}` | Assemble engineering context centered on an incident |
| `POST` | `/api/v1/engineering-context/sync` | Ingest and synchronize observed Kubernetes manifests |

---

## 13. PostgreSQL Design & Migrations

Alembic migration `c1d2e3f4a5b6` creates:
- `context_nodes`: Indexed by `tenant_id`, `(tenant_id, node_type, external_id)` (unique), `namespace`, `cluster_id`.
- `context_edges`: Indexed by `tenant_id`, `source_node_id`, `target_node_id`, `edge_type`, and unique relation constraint `(tenant_id, source_node_id, target_node_id, edge_type)`. Foreign keys cascade on delete.
- `change_records`: Indexed by `tenant_id`, `workload_name`, `changed_at`, `change_kind`.

---

## 14. Testing & Verification Summary

- **Unit Tests**:
  - `tests/unit/domain/test_graph_domain.py`: 10 passed
  - `tests/unit/graph/test_graph_repository.py`: 5 passed
  - `tests/unit/graph/test_topology_and_traversal.py`: 4 passed
  - `tests/unit/graph/test_change_intelligence.py`: 3 passed
  - `tests/unit/graph/test_impact_and_blast_radius.py`: 4 passed
  - `tests/unit/graph/test_engineering_context_service.py`: 3 passed
  - `tests/unit/graph/test_graph_security.py`: 6 passed
  - `tests/unit/api/test_engineering_context_api.py`: 7 passed
- **Integration & E2E Tests**:
  - `tests/integration/test_m5_engineering_context_e2e.py`: 1 passed
  - `tests/integration/test_m5_live_minikube_verification.py`: 1 passed
- **Live Minikube Verification**:
  - Successfully observed live namespaces (`development`, `staging`, `kube-system`, `jarvis-test`) and deployments.
  - Populated PostgreSQL context graph.
  - Verified zero replica or image mutations across the live cluster.
- **Browser QA**:
  - Automated Playwright verification (`tests/integration/run_browser_qa.py`) passed with 0 console errors and 0 uncaught exceptions.
  - Captured `engineering_context_ui.png` and `engineering_context_inspection.png`.

---

## 15. Known Limitations & Next Steps

### Known Limitations
- Graph relationships currently model intra-cluster and direct dependency links; complex service mesh tracing correlations will be expanded in Phase 2.
- In-memory traversal is optimized for enterprise namespace/cluster scales (< 100,000 nodes); large-scale hyperscale graph partitioning is reserved for future phases.

### Recommended Next M5 Phase
- **M5 Phase 2 — Multi-Modal Evidence & Structured RCA Context**: Feed the deterministic `EngineeringContext` graph directly into the AI RCA engine as structured evidence, enabling automated hypothesis generation grounded in topological and change facts without compromising deterministic authorization boundaries.
