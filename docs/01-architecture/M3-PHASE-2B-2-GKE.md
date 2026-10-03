# DevOps Jarvis — M3 Phase 2B-2: Google GKE Provider & Workload Identity Federation

## 1. Executive Summary

DevOps Jarvis Milestone 3 Phase 2B-2 introduces native support for **Google Kubernetes Engine (GKE)** clusters along with **Google Cloud Workload Identity Federation** and short-lived credential management.

This milestone proves the extensibility of the provider-neutral architecture established in M3 Phase 2A and Phase 2B-1:
- **`GKEClusterProvider`** implements the provider-neutral `ClusterProvider` protocol.
- **`GcpWorkloadIdentityCredentialProvider`** implements the `CredentialProvider` protocol for opaque Workload Identity references (`gcp-workload-identity:<ident>`).
- **`GcpShortLivedCredential`** manages short-lived Google OAuth2/STS access tokens with bounded lifetime, proactive refresh, and zero secret persistence.
- The core control plane (`ExecutionController`, `OrchestrationService`, `PolicyEngine`, `RiskEngine`, `RecoveryEvaluator`, `Planner`, `RemediationBridge`, `ClusterResolver`) remains **100% provider-agnostic** with **zero** cloud-specific branching logic (`if provider == "gcp-gke"`).

> **Cloud Status Notice:** 
> - **Local Minikube / Kind:** Fully supported (Phase 2A).
> - **AWS EKS:** Fully supported (Phase 2B-1).
> - **Google GKE:** Fully supported (Phase 2B-2).
> - **Azure AKS:** **NOT** implemented yet (fail-closed non-goal).

---

## 2. Architectural Boundary & Invariants

```
ExecutionController
       ↓
Authorized Cluster Record (provider="gcp-gke")
       ↓
ClusterProviderRegistry
       ↓
GKEClusterProvider (canonical: "gcp-gke", alias: "gke")
       ↓
CredentialProviderRegistry
       ↓
GcpWorkloadIdentityCredentialProvider (schemes: "gcp-workload-identity", "gcp-mock")
       ↓
GcpShortLivedCredential (In-Memory, Bounded TTL, Auto-Refresh)
       ↓
Typed kubernetes.client.ApiClient
       ↓
KubernetesExecutor
```

### Security Invariants:
1. **Zero GCP Service-Account JSON in PostgreSQL or Storage:** No private keys (`-----BEGIN PRIVATE KEY-----`), service account JSON keys (`{"type": "service_account"...}`), OAuth access tokens (`ya29.`), or refresh tokens (`1//0`) are ever persisted to PostgreSQL, logs, or disk.
2. **Opaque References Only:** Cluster records store only opaque references (e.g. `gcp-workload-identity:jarvis-operator` or `gcp-mock:test-operator`).
3. **No Shell or Subprocess Execution:** Neither the `gcloud` CLI nor `kubectl` is executed via shell/subprocess. The Kubernetes API client is constructed via typed Python SDK (`kubernetes.client.Configuration` and `kubernetes.client.ApiClient`).
4. **No LLM Credential Generation:** The LLM is never permitted to select credentials, configure Workload Identity pools, or construct GCP connection parameters.
5. **No Credential Leakage:** Credentials are excluded from logs, `__repr__`, exception messages, REST API responses, and frontend state.
6. **Bounded Credential Lifetime:** Short-lived tokens have a deterministic TTL (default 3600 seconds / 1 hour) and automatically refresh upon expiry.
7. **Strict Fail-Closed Behavior:** Unsupported regions, mismatched endpoints, cross-tenant requests, and invalid references fail closed immediately.

---

## 3. GKE Provider Architecture (`GKEClusterProvider`)

`GKEClusterProvider` implements the provider-neutral `ClusterProvider` protocol:

```python
class GKEClusterProvider(ClusterProvider):
    provider_type = "gcp-gke"
    
    def validate_cluster(self, cluster: Cluster) -> None: ...
    def get_connection_metadata(self, cluster: Cluster) -> dict[str, Any]: ...
    def create_connection(self, cluster: Cluster, credential_material: CredentialMaterial | None = None) -> ClusterConnection: ...
    def health_check(self, cluster: Cluster, connection: ClusterConnection | None = None) -> ClusterHealthCheckResult: ...
    def capabilities(self, cluster: Cluster) -> ProviderCapabilities: ...
    def close(self, connection: ClusterConnection) -> None: ...
```

### Supported Provider Aliases:
- `gcp-gke` (canonical)
- `gke` (alias)

---

## 4. GCP Cluster Domain Metadata & Endpoint Verification

GKE clusters require strict verification before establishing a client connection:

1. **Region / Zone Format:** Must match regex `^[a-z]+-[a-z0-9]+[0-9](-[a-z])?$` (supporting both regional clusters like `us-central1` and zonal clusters like `us-central1-a`) and belong to the authorized region whitelist (`us-central1`, `us-east1`, `europe-west1`, `asia-south1`, etc.).
2. **Project ID Validation:** When specified, `cluster.project_id` must match standard GCP project identifier syntax `^[a-z][a-z0-9-]{4,28}[a-z0-9]$` (6 to 30 characters, lowercase alphanumeric and hyphens).
3. **Endpoint Format:** Must use `https://` with canonical Google Cloud GKE domains:
   - `https://*.container.googleapis.com`
   - `https://[A-Za-z0-9_.-]+\.([a-z]+-[a-z0-9]+[0-9](-[a-z])?)\.gke\.goog`
   - or internal reference: `gke://[cluster-name]` or `gke://projects/[project]/locations/[location]/clusters/[name]`
4. **Endpoint Consistency Verification:**
   - The region/location component embedded in the endpoint URL (e.g. `*.us-central1.gke.goog`) **must match** the cluster's declared `region`. Mismatches raise `UnsupportedGCPRegionError`.
   - When project is embedded in internal endpoint references, it **must match** `cluster.project_id`. Mismatches raise `UnauthorizedGCPProjectError`.
5. **Rejection of Unsafe Endpoints:**
   - Arbitrary IP endpoints (e.g. `https://192.168.1.1` or `https://34.120.55.10`) are rejected.
   - Plain HTTP (`http://`) is strictly rejected.
   - Unrelated external domains are rejected.

---

## 5. GCP Credential Provider & Workload Identity Lifecycle

`GcpWorkloadIdentityCredentialProvider` implements the provider-neutral `CredentialProvider` protocol for references with schemes:
- `gcp-workload-identity`: Google Cloud Workload Identity Federation / short-lived service account identity.
- `gcp-mock`: Deterministic mock identity for test suites and local sandboxes.

### Reference Sanitization:
Every reference is validated against injection attempts and unauthorized formats:
- Rejects service account JSON: `{"type": "service_account"...}`.
- Rejects private keys: `-----BEGIN`.
- Rejects OAuth access tokens: `ya29.`.
- Rejects refresh tokens: `1//0`.
- Rejects path traversals: `/`, `../`, `\`.

### Short-Lived Token Lifecycle (`GcpShortLivedCredential`):
- **Bounded Lifetime:** Initialized with UTC expiration time (`now + TTL`).
- **Expiration Tracking:** `is_expired(buffer_seconds=0)` determines expiration status.
- **Auto-Refresh:** When `get_token(ref)` is called, if the cached credential is within its refresh window (`min(60, TTL // 4)`), a new token is transparently acquired without restarting the client.
- **Secure Disposal:** Secret tokens are stored in private attributes (`_token`), stripped in `to_safe_dict()`, and omitted from `__repr__`.

---

## 6. Typed Kubernetes Client Construction

Connections are constructed strictly through Python SDK objects:

```python
config = client.Configuration()
config.host = endpoint_url
config.api_key = {"authorization": f"Bearer {token}"}
config.verify_ssl = False  # Or system trust store

api_client = client.ApiClient(configuration=config)
apps_api = client.AppsV1Api(api_client=api_client)
core_api = client.CoreV1Api(api_client=api_client)
```

No temporary kubeconfig files are written to disk; credentials remain entirely in process memory.

---

## 7. Deterministic Non-Mutating Health Checking

`GKEClusterProvider.health_check()` performs a deterministic, non-mutating check against the Kubernetes Core API:
- Calls `CoreV1Api(api_client).get_api_resources(_request_timeout=timeout_seconds)`.
- Returns a structured `ClusterHealthCheckResult`:
  - `status`: `HEALTHY` or `UNHEALTHY`.
  - `latency_ms`: Measured round-trip response time.
  - `checked_at`: Timestamp.
  - `metadata`: Contains provider type, cluster name, region, and project ID; **contains no credentials**.
- Never mutates cluster state.
- Never invokes LLM.

---

## 8. Capability Discovery

Capabilities are reported through typed `ProviderCapabilities`:

```python
ProviderCapabilities(
    supports_deployment=True,
    supports_rollback=True,
    supports_scale=True,
    supports_logs=True,
    supports_metrics=False,  # Unverified on generic GKE without metrics-server
    supports_namespace_operations=True,
    supports_health_check=True,
    supports_dry_run=True,
    custom_capabilities={
        "provider": "gcp-gke",
        "cloud": "gcp",
        "credential_type": "workload-identity-short-lived-token",
        "managed_control_plane": True,
    },
)
```

---

## 9. Cross-Provider Abstraction Consistency

All three supported cluster providers implement the identical protocol:

| Abstraction | Minikube / Local | AWS EKS | Google GKE |
|---|---|---|---|
| **Provider Protocol** | `ClusterProvider` | `ClusterProvider` | `ClusterProvider` |
| **Credential Protocol** | `CredentialProvider` | `CredentialProvider` | `CredentialProvider` |
| **Connection Model** | `ClusterConnection` | `ClusterConnection` | `ClusterConnection` |
| **Capabilities Model** | `ProviderCapabilities` | `ProviderCapabilities` | `ProviderCapabilities` |
| **Health Check Model** | `ClusterHealthCheckResult` | `ClusterHealthCheckResult` | `ClusterHealthCheckResult` |
| **Credential Type** | Context reference | Short-lived STS token | Short-lived OAuth2/WIF token |
| **Control Plane Contamination** | Zero | Zero | Zero |

AST analysis of the core control plane components confirms **zero** cloud provider branching in `ExecutionController`, `OrchestrationService`, `RiskEngine`, `PolicyEngine`, `RecoveryEvaluator`, `Planner`, `RemediationBridge`, and `ClusterResolver`.

---

## 10. Failure Modes & Typed Exceptions

| Exception | Cause | Outcome |
|---|---|---|
| `UnsupportedGCPRegionError` | Region/zone not in authorized whitelist or mismatched endpoint | Fail closed (HTTP 400/403) |
| `UnauthorizedGCPProjectError` | Project ID malformed, arbitrary IP endpoint, or tenant mismatch | Fail closed (HTTP 403) |
| `GKEClusterNotFoundError` | GKE cluster not found in repository | Fail closed (HTTP 404) |
| `GKEAuthenticationError` | Token acquisition failed or google-auth unavailable | Fail closed (HTTP 401) |
| `GKEConnectionError` | Network timeout or unreachable endpoint | Fail closed (HTTP 503) |
| `GKEClusterUnhealthyError` | Health check probe failed | Fail closed / marked UNHEALTHY |
| `GcpCredentialExpiredError` | Credential expired and refresh failed | Fail closed (HTTP 401) |

---

## 11. Testing & Verification

1. **Unit & Security Tests:** `tests/unit/cluster/test_gcp_gke.py` (34 passed, 1 skipped):
   - AST validation ensuring no `subprocess`, `os.system`, `gcloud`, or `kubectl` commands.
   - Rejection of service account JSON, private keys, and OAuth/refresh tokens.
   - Bounded TTL and auto-refresh verification.
   - Cross-tenant rejection.
   - Target-aware idempotency and approval resume target locking.
   - AST validation verifying zero cloud provider branching in the control plane.
2. **Mock GKE Flow:** End-to-end integration test verifying `ClusterResolver` → `GKEClusterProvider` → `GcpWorkloadIdentityCredentialProvider` → `ClusterConnection` → `health_check` without GCP network access.
3. **Optional Real GCP Integration:** Gated by `RUN_GCP_INTEGRATION=1`. Skipped by default.
