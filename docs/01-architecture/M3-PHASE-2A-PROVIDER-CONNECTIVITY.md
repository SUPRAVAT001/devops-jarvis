# DevOps Jarvis — M3 Phase 2A: Provider-Neutral Cloud Cluster Connectivity Foundation

## 1. Executive Summary

Milestone 3 Phase 2A introduces a provider-neutral cluster connectivity abstraction for DevOps Jarvis. This architectural foundation decouples cluster connection lifecycle, credential resolution, health verification, and operational capabilities from core orchestration components (`ExecutionController`, `KubernetesExecutor`, `OrchestrationService`, `PolicyEngine`, `RiskEngine`).

Local Minikube connectivity has been cleanly extracted into a concrete `MinikubeClusterProvider` adapter, leaving the control plane fully provider-agnostic. The abstraction is architected to seamlessly support future cloud providers (AWS EKS, Google GKE, Azure AKS) without spreading provider branches (`if provider == ...`) across business logic.

> [!IMPORTANT]
> **Explicit Scope Boundary**: AWS EKS, Google GKE, Azure AKS, IRSA, Workload Identity, and Managed Identity are **NOT** implemented in this phase. Phase 2A establishes the strict architectural abstraction and extracts the verified local Minikube adapter.

---

## 2. Target Architecture

```
ExecutionController
        ↓
Authorized Cluster (Resolved by ClusterResolver)
        ↓
DefaultClusterClientFactory
        ↓
ClusterProviderRegistry
        ↓
ClusterProvider Adapter (e.g. MinikubeClusterProvider)
        ↓
CredentialProviderRegistry
        ↓
CredentialProvider Adapter (e.g. KubeconfigCredentialProvider)
        ↓
ClusterConnection (In-Memory Typed Context)
        ↓
Typed Kubernetes Client (client.ApiClient, AppsV1Api, CoreV1Api)
        ↓
KubernetesExecutor
```

### Component Flow

1. **Target Authorization**: `ClusterResolver` and `ExecutionController` resolve and authorize the durable `Cluster` domain model.
2. **Factory Delegation**: `DefaultClusterClientFactory` requests a connection from `ClusterProviderRegistry` based on `cluster.provider`.
3. **Provider Dispatch**: The matching `ClusterProvider` validates the cluster and delegates credential resolution to `CredentialProviderRegistry` based on the scheme of `cluster.credential_ref`.
4. **Credential Resolution**: `CredentialProvider` returns safe `CredentialMaterial` without exposing raw tokens, private keys, or passwords.
5. **Connection Context**: The provider establishes a verified, typed `ClusterConnection` enclosing Kubernetes API clients (`ApiClient`, `AppsV1Api`, `CoreV1Api`) and declared `ProviderCapabilities`.
6. **Execution Boundary**: `KubernetesExecutor` consumes the typed API client without ever knowing how authentication material or endpoints were obtained.

---

## 3. Provider Abstraction (`ClusterProvider`)

Located in [`src/jarvis/cluster/provider.py`](file:///home/sdash/devops-jarvis/src/jarvis/cluster/provider.py).

### Interface Definition

```python
@runtime_checkable
class ClusterProvider(Protocol):
    @property
    def provider_type(self) -> str:
        """The canonical provider identifier (e.g. 'minikube', 'eks', 'gke', 'aks')."""
        ...

    @property
    def capabilities(self) -> ProviderCapabilities:
        """Declared operational capabilities for this provider."""
        ...

    def validate_cluster(self, cluster: Cluster) -> None:
        """Validate cluster configuration against provider invariants."""
        ...

    def get_connection_metadata(self, cluster: Cluster) -> dict[str, Any]:
        """Return non-sensitive connection and topology metadata."""
        ...

    def create_connection(self, cluster: Cluster) -> ClusterConnection:
        """Establish a verified typed connection to the target cluster."""
        ...

    def health_check(self, cluster: Cluster) -> ClusterHealthCheckResult:
        """Perform a deterministic, non-mutating health check."""
        ...

    def close(self, connection: ClusterConnection) -> None:
        """Close client sessions and release underlying resources."""
        ...
```

### Cluster Provider Registry

`ClusterProviderRegistry` maintains provider registrations and enforces strict fail-closed lookup:
- Maps canonical provider names (`minikube`, `kind`, `local`) to concrete provider instances.
- Raises `UnsupportedClusterProviderError` if an unconfigured provider is requested.
- Prohibits silent fallbacks to default or alternate providers.

---

## 4. Credential Abstraction (`CredentialProvider`)

Located in [`src/jarvis/cluster/credentials.py`](file:///home/sdash/devops-jarvis/src/jarvis/cluster/credentials.py).

### Opaque Reference Invariant

The `credential_ref` stored on the `Cluster` model is strictly an opaque reference:
- Local reference: `kubeconfig:cluster-development`
- Test reference: `mock:test-context`
- Future cloud references: `aws-irsa:eks-cluster-id`, `gcp-workload-identity:gke-cluster-id`

Raw secret tokens, passwords, private keys (`-----BEGIN RSA PRIVATE KEY-----`), raw kubeconfig YAML (`apiVersion: v1`), and arbitrary filesystem paths (`/etc/kubernetes/admin.conf`, `../../secret`) are rejected by domain validators and credential providers.

### Protocol and Registry

```python
class CredentialProvider(Protocol):
    @property
    def scheme(self) -> str:
        ...

    def validate_reference(self, reference: str) -> None:
        ...

    def resolve(self, reference: str) -> CredentialMaterial:
        ...
```

`CredentialMaterial` holds resolved execution context (e.g. `context_name`) and enforces that no raw secret material leaks into metadata keys.

---

## 5. Local Minikube Adapter (`MinikubeClusterProvider`)

Located in [`src/jarvis/cluster/provider.py`](file:///home/sdash/devops-jarvis/src/jarvis/cluster/provider.py).

### Capabilities
- Provider identifier: `minikube` (with aliases `kind`, `local`).
- Resolves context references via `KubeconfigCredentialProvider`.
- Instantiates typed `client.ApiClient` via official Kubernetes client configuration.
- Completely avoids shell commands (`subprocess`, `os.system`, `os.popen`) and never invokes `kubectl`.
- Provides deterministic cleanup via `close()`.

---

## 6. Client Factory Delegation

Located in [`src/jarvis/cluster/client_factory.py`](file:///home/sdash/devops-jarvis/src/jarvis/cluster/client_factory.py).

`DefaultClusterClientFactory` has been refactored from hardcoded kubeconfig loader logic into a delegating coordinator:
1. Retains full backward compatibility with `get_api_client()`, `get_apps_api()`, and `get_core_api()`.
2. Adds `get_connection()` returning the complete `ClusterConnection` context.
3. Adds `health_check()` delegating to the cluster provider.
4. Adds `get_capabilities()` exposing provider capabilities.
5. Retains test client registration (`register_test_client()`) for unit and integration testing without live clusters.

---

## 7. Cluster Connectivity Result (`ClusterConnection`)

Located in [`src/jarvis/cluster/connection.py`](file:///home/sdash/devops-jarvis/src/jarvis/cluster/connection.py).

`ClusterConnection` represents an active in-memory connection:
- `cluster_id`: durable cluster UUID
- `cluster_name`: human-readable cluster name
- `provider`: provider type string
- `environment`: operational tier (development, staging, production)
- `connection_status`: enum (`CONNECTED`, `DEGRADED`, `DISCONNECTED`, `FAILED`)
- `api_client`: Kubernetes Python `ApiClient`
- `apps_api`: typed `AppsV1Api`
- `core_api`: typed `CoreV1Api`
- `capabilities`: typed `ProviderCapabilities`
- `connected_at`: UTC timestamp

### Invariants:
- Never serialized into PostgreSQL.
- Never returned via API responses.
- Masks API clients and raw objects in `__repr__` and `to_safe_dict()`.

---

## 8. Non-Mutating Health Checking

Located in [`src/jarvis/cluster/provider.py`](file:///home/sdash/devops-jarvis/src/jarvis/cluster/provider.py).

`MinikubeClusterProvider.health_check(cluster)`:
- Invokes a read-only query against the cluster (`VersionApi.get_code()` or `CoreV1Api.get_api_resources()`) with a 3.0s timeout.
- Measures round-trip API latency in milliseconds.
- Returns structured `ClusterHealthCheckResult`:
  - `status`: `HEALTHY`, `UNHEALTHY`, or `UNAVAILABLE`
  - `latency_ms`: measured float latency
  - `message`: diagnostic summary
  - `checked_at`: UTC timestamp
- **Invariant**: Health checks NEVER mutate cluster infrastructure (no pods, deployments, configmaps, or namespaces are written).
- **Invariant**: Health status is deterministic and structured; never decided by an LLM.

---

## 9. Capability Discovery (`ProviderCapabilities`)

Located in [`src/jarvis/cluster/connection.py`](file:///home/sdash/devops-jarvis/src/jarvis/cluster/connection.py).

Provides typed flags representing supported cluster operations:
- `supports_deployment: bool = True`
- `supports_rollback: bool = True`
- `supports_scale: bool = True`
- `supports_logs: bool = True`
- `supports_metrics: bool = False` (requires metric-server)
- `supports_namespace_operations: bool = True`

### Governance Integration
`ExecutionController` evaluates `ProviderCapabilities` during action target validation:
- Validates `supports_deployment` before executing `DEPLOY_WORKLOAD`.
- Validates `supports_rollback` before executing `ROLLBACK_WORKLOAD`.
- Fails closed with structured `PermissionError` if an operation requires an unsupported capability.

---

## 10. Security Boundaries

| Invariant | Enforcement Mechanism |
| :--- | :--- |
| **No Raw Credentials** | Field validators reject `apiVersion:`, `kind: Config`, `-----BEGIN`, tokens, and passwords in `credential_ref`. |
| **No Arbitrary Paths** | Rejects absolute paths (`/`), Windows slashes (`\`), and traversal (`..`). Only opaque `<scheme>:<ref>` allowed. |
| **No Shell / Subprocess** | AST analysis verifies zero imports of `subprocess` and zero calls to `os.system`, `os.popen`, or `kubectl`. |
| **Fail Closed** | Unknown providers trigger `UnsupportedClusterProviderError`; no silent fallbacks. |
| **Tenant Isolation** | Scoped lookups in `ClusterRepository` and tenant checks in `ExecutionController` prevent cross-tenant access. |
| **Controller Gate** | Provider adapters cannot execute actions; `ExecutionController` remains the sole execution boundary. |
| **Policy Enforcement** | Policy evaluation runs before connection dispatch; denied policies halt execution immediately. |
| **Safe API Responses** | `ClusterConnection.to_safe_dict()` strips client handles and credential references. |

---

## 11. Future Cloud Provider Integration Points

When implementing AWS EKS, Google GKE, and Azure AKS in future milestones, the extension points are clearly defined:

1. **AWS EKS**:
   - Provider: `EKSClusterProvider` (provider type: `eks` or `aws-eks`)
   - Credential Provider: `AwsIrsaCredentialProvider` (scheme: `aws-irsa:<role-arn>`)
   - Uses `boto3` / AWS STS token generator to construct typed `client.ApiClient`.

2. **Google GKE**:
   - Provider: `GKEClusterProvider` (provider type: `gke` or `google-gke`)
   - Credential Provider: `GcpWorkloadIdentityCredentialProvider` (scheme: `gcp-workload-identity:<sa>`)
   - Uses `google-auth` token refresh to construct typed `client.ApiClient`.

3. **Azure AKS**:
   - Provider: `AKSClusterProvider` (provider type: `aks` or `azure-aks`)
   - Credential Provider: `AzureManagedIdentityCredentialProvider` (scheme: `azure-managed-identity:<client-id>`)
   - Uses `azure-identity` DefaultAzureCredential to construct typed `client.ApiClient`.

Neither `ExecutionController`, `KubernetesExecutor`, nor `OrchestrationService` will need any provider-specific code changes when these cloud adapters are added.
