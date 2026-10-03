# DevOps Jarvis — M3 Phase 2B-1: AWS EKS Provider & Short-Lived IAM Credentials

## 1. Executive Summary

DevOps Jarvis Milestone 3 Phase 2B-1 introduces native support for **AWS Elastic Kubernetes Service (EKS)** clusters while strictly adhering to the short-lived IAM credential security model. 

Building directly upon the provider-neutral abstraction established in M3 Phase 2A, Phase 2B-1 implements `EKSClusterProvider` and `AwsCredentialProvider`. The control plane (`ExecutionController`, `OrchestrationService`, `PolicyEngine`, `RiskEngine`, `RecoveryEvaluator`) remains 100% provider-agnostic, with zero AWS-specific branching logic.

> **Status Notice:** Only **AWS EKS** is implemented in this phase. **Google Kubernetes Engine (GKE)** and **Azure Kubernetes Service (AKS)** are **NOT** implemented yet and remain strictly fail-closed.

---

## 2. Architectural Boundary & Invariants

```
ExecutionController
       ↓
Authorized Cluster Record (provider="aws-eks")
       ↓
ClusterProviderRegistry
       ↓
EKSClusterProvider
       ↓
CredentialProviderRegistry
       ↓
AwsCredentialProvider
       ↓
AwsShortLivedCredential (In-Memory, Bounded TTL, Auto-Refresh)
       ↓
Typed kubernetes.client.ApiClient
       ↓
KubernetesExecutor
```

### Security Invariants:
1. **Zero Long-Lived Credentials in PostgreSQL:** No `aws_access_key_id`, `aws_secret_access_key`, `session_token`, or EKS bearer tokens are stored in the database.
2. **Zero In-Cluster Secret Persistence:** Cluster records store only opaque credential references (e.g. `aws-irsa:jarvis-operator` or `aws-mock:test-operator`).
3. **No Shell or Subprocess Execution:** Neither the AWS CLI (`aws eks get-token`) nor `kubectl` is executed via shell/subprocess. The Kubernetes API client is constructed via typed Python SDK (`kubernetes.client.Configuration` and `kubernetes.client.ApiClient`).
4. **No LLM Credential Generation:** The LLM is never permitted to select credentials, configure IAM roles, or construct AWS connection parameters.
5. **No Credential Leakage:** Credentials are excluded from logs, `__repr__`, exception messages, REST API responses, and frontend state.
6. **Bounded Credential Lifetime:** Short-lived tokens have a deterministic TTL (default 15 minutes / 900 seconds) and automatically refresh upon expiry.
7. **Strict Fail-Closed Behavior:** Unsupported regions, mismatched endpoints, cross-tenant requests, and invalid references fail closed immediately.

---

## 3. Provider Architecture (`EKSClusterProvider`)

`EKSClusterProvider` implements the provider-neutral `ClusterProvider` protocol:

```python
class EKSClusterProvider(ClusterProvider):
    provider_type = "aws-eks"
    
    def validate_cluster(self, cluster: Cluster) -> None: ...
    def get_connection_metadata(self, cluster: Cluster) -> dict[str, Any]: ...
    def create_connection(self, cluster: Cluster, credential_material: CredentialMaterial) -> ClusterConnection: ...
    def health_check(self, cluster: Cluster, connection: ClusterConnection) -> ClusterHealthCheckResult: ...
    def capabilities(self, cluster: Cluster) -> ProviderCapabilities: ...
    def close(self, connection: ClusterConnection) -> None: ...
```

### Supported Provider Aliases:
- `aws-eks` (canonical)
- `eks` (alias)

---

## 4. AWS Cluster Domain Metadata & Endpoint Verification

AWS EKS clusters require strict verification before establishing a client connection:

1. **Region Format:** Must match standard AWS region regex `^[a-z]{2}-[a-z]+-\d+$` and belong to the authorized region whitelist (e.g. `us-east-1`, `us-east-2`, `us-west-2`, `eu-west-1`, `eu-central-1`, `ap-northeast-1`, `ap-southeast-1`).
2. **Endpoint Format:** Must use `https://` with a canonical AWS EKS subdomain `*.eks.amazonaws.com` or internal reference `eks://<cluster-name>`.
3. **Region Consistency Check:** The region component embedded in the endpoint URL (e.g. `*.us-east-1.eks.amazonaws.com`) **must match** the cluster's declared `region`. Mismatches raise `UnauthorizedAWSClusterError`.
4. **Endpoint Reference Validation:** Arbitrary remote endpoints, unencrypted `http://` schemes, and IP addresses are rejected with `InvalidClusterConfigurationError`.

---

## 5. AWS Credential Provider & Short-Lived Credential Lifecycle

`AwsCredentialProvider` implements the provider-neutral `CredentialProvider` protocol for references with schemes:
- `aws-irsa`: IAM Roles for Service Accounts.
- `aws-iam`: Standard IAM identity.
- `aws-mock`: Deterministic mock identity for test suites and local sandboxes.

### Reference Sanitization:
Every reference is validated against injection attempts and unauthorized formats:
- Rejects access keys: `AKIA...`, `ASIA...`.
- Rejects secrets: `secret`, `password`, `bearer`, `token`.
- Rejects private keys: `-----BEGIN`.
- Rejects path traversals: `/`, `../`, `\`.

### Short-Lived Token Lifecycle (`AwsShortLivedCredential`):
- **Bounded Lifetime:** Initialized with UTC expiration time (`now + TTL`).
- **Expiration Tracking:** `is_expired(buffer_seconds=0)` determines expiration status.
- **Auto-Refresh:** When `get_token(ref)` is called, if the cached credential is within its refresh window (`min(30, TTL // 4)`), a new token is transparently acquired without restarting the client.
- **Secure Disposal:** Secret tokens are stored in private attributes (`_token`), stripped in `to_safe_dict()`, and omitted from `__repr__`.

---

## 6. Typed Kubernetes Client Construction

Connections are constructed strictly through Python SDK objects:

```python
config = client.Configuration()
config.host = endpoint_url
config.api_key = {"authorization": f"Bearer {token}"}
if cluster.ca_data:
    config.ssl_ca_cert = write_temp_ca(cluster.ca_data)
else:
    config.verify_ssl = False  # Or system trust store

api_client = client.ApiClient(configuration=config)
```

No temporary kubeconfig files are written to disk; credentials remain entirely in process memory.

---

## 7. Deterministic Non-Mutating Health Checking

`EKSClusterProvider.health_check()` performs a deterministic, non-mutating check against the Kubernetes Core API:
- Calls `CoreV1Api(api_client).get_api_resources(_request_timeout=timeout_seconds)`.
- Returns a structured `ClusterHealthCheckResult`:
  - `status`: `HEALTHY`, `UNHEALTHY`, or `UNAVAILABLE`.
  - `latency_ms`: Measured round-trip response time.
  - `checked_at`: Timestamp.
  - `metadata`: Contains provider type, cluster name, and region; **contains no credentials**.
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
    supports_metrics=False,  # Unverified on generic EKS without metrics-server
    supports_namespace_operations=True,
    supports_health_check=True,
    supports_dry_run=True,
    custom_capabilities={
        "provider": "aws-eks",
        "cloud": "aws",
        "credential_type": "short-lived-token",
        "managed_control_plane": True,
    },
)
```

---

## 9. Tenant Isolation & Security Boundaries

1. **Tenant Context Validation:** `ClusterResolver` and `ExecutionController` enforce that the request tenant matches the cluster tenant. Cross-tenant access fails closed with `ClusterAuthorizationError`.
2. **Approval Target Locking:** Tasks requiring human approval persist the exact `cluster_id` in their `ExecutionContext`. When resumed, the original target cluster is re-loaded; targets cannot be swapped or redirected.
3. **Idempotency Scope:** Idempotency keys are salted with `cluster_id`, ensuring operations targeting different clusters are strictly isolated.

---

## 10. Failure Modes & Typed Exceptions

| Exception | Cause | Outcome |
|---|---|---|
| `UnsupportedAWSRegionError` | Region not in authorized whitelist or invalid format | Fail closed (HTTP 400/403) |
| `UnauthorizedAWSClusterError` | Endpoint does not match cluster region or tenant mismatch | Fail closed (HTTP 403) |
| `EKSClusterNotFoundError` | EKS cluster not found in repository | Fail closed (HTTP 404) |
| `EKSAuthenticationError` | Token acquisition failed or boto3 unavailable | Fail closed (HTTP 401) |
| `EKSConnectionError` | Network timeout or unreachable endpoint | Fail closed (HTTP 503) |
| `EKSClusterUnhealthyError` | Health check probe failed | Fail closed / marked UNHEALTHY |
| `CredentialExpiredError` | Credential expired and refresh failed | Fail closed (HTTP 401) |

---

## 11. Testing & Verification

1. **Unit & Security Tests:** `tests/unit/cluster/test_aws_eks.py` (29 passed, 1 skipped):
   - AST validation ensuring no `subprocess`, `os.system`, or shell commands in `src/jarvis/cluster/aws.py`.
   - Rejection of AWS access keys (`AKIA...`, `ASIA...`) and private keys.
   - Bounded TTL and auto-refresh verification.
   - Cross-tenant rejection.
   - Target-aware idempotency and approval resume target locking.
2. **Mock EKS Flow:** End-to-end integration test verifying `ClusterResolver` → `EKSClusterProvider` → `AwsCredentialProvider` → `ClusterConnection` → `health_check` without AWS network access.
3. **Optional Real AWS Integration:** Gated by `RUN_AWS_INTEGRATION=1`. Skipped by default.
