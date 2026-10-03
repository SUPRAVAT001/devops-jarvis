# DevOps Jarvis — M3 Phase 2B-3: Azure AKS Provider & Managed Identity Foundation

## 1. Executive Summary

Milestone 3 Phase 2B-3 introduces first-class provider connectivity for **Azure Kubernetes Service (AKS)** and establishes the **Azure Managed Identity / Short-Lived Token Foundation**.

With this milestone, DevOps Jarvis completes the 3-major-cloud series alongside local development:
- **Minikube**: Local development and staging (Phase 2A)
- **AWS EKS**: AWS IAM Roles for Service Accounts (IRSA) & short-lived STS tokens (Phase 2B-1)
- **Google GKE**: Workload Identity Federation & bounded OAuth2 access tokens (Phase 2B-2)
- **Azure AKS**: Azure Managed Identity & Entra ID short-lived access tokens (Phase 2B-3)

### Core Architectural Invariant
All core control plane components remain strictly provider-neutral:
- `ExecutionController`
- `OrchestrationService`
- `RiskEngine`
- `PolicyEngine`
- `RecoveryEvaluator`
- `Planner`
- `RemediationBridge`
- `ClusterResolver`

**AST verification confirms ZERO provider-specific branches (`azure-aks`, `aks`, `gcp-gke`, `gke`, `aws-eks`, `eks`) exist in any of these components.** All cloud-specific logic is encapsulated behind the `ClusterProvider` and `CredentialProvider` protocols.

---

## 2. Target Architecture

```
ExecutionController
        ↓
Authorized Cluster (provider = azure-aks)
        ↓
ClusterProviderRegistry
        ↓
AKSClusterProvider
        ↓
CredentialProviderRegistry
        ↓
AzureManagedIdentityCredentialProvider
        ↓
Short-Lived Azure Access Token (AzureShortLivedCredential)
        ↓
Typed Kubernetes ApiClient (client.ApiClient)
        ↓
KubernetesExecutor
```

No subprocesses, no shell commands, no `az` CLI, and no `kubectl` invocations are permitted.

---

## 3. Capabilities Implemented

### 3.1 AKSClusterProvider (`jarvis.cluster.azure`)
- **Canonical Provider**: `azure-aks`
- **Safe Alias**: `aks`
- **Protocol Conformance**: Full implementation of the `ClusterProvider` protocol:
  - `validate_cluster(cluster: Cluster) -> None`
  - `get_connection_metadata(cluster: Cluster) -> dict[str, Any]`
  - `create_connection(cluster: Cluster, ...) -> ClusterConnection`
  - `health_check(cluster: Cluster, ...) -> ClusterHealthCheckResult`
  - `capabilities -> ProviderCapabilities`
  - `close(connection: ClusterConnection) -> None`

### 3.2 AzureManagedIdentityCredentialProvider (`jarvis.cluster.azure`)
- **Supported Schemes**:
  - `azure-managed-identity`: Opaque reference to an Azure Managed Identity or Service Principal identity.
  - `azure-mock`: Deterministic mock credential provider for CI and testing.
- **Opaque Reference Format**: `azure-managed-identity:<identifier>` (e.g. `azure-managed-identity:jarvis-operator`).
- **Validation**:
  - Rejects raw client secrets, passwords, private keys (`-----BEGIN ...`), access tokens (JWTs, Bearer), refresh tokens, certificates (`.pfx`, `.crt`, `.key`), and service principal JSON.
  - Rejects filesystem traversal paths (`..`, `/etc/...`).
  - Enforces character whitelist for identifiers.

### 3.3 AzureShortLivedCredential
- **In-Memory Secret**: Access tokens are held strictly in memory.
- **Bounded Lifetime**: Default TTL of 3600 seconds (1 hour).
- **Proactive Auto-Refresh**: Tokens are automatically refreshed when within the expiration buffer window.
- **Token Masking**: `__repr__` and `__str__` mask token material completely.
- **Safe Serialization**: `to_safe_dict()` strips the secret token, exposing only `expires_at`, `subscription_id`, `resource_group`, `client_id`, and `is_expired`.
- **Zero Leakage**: Tokens are never stored in PostgreSQL, audit logs, API responses, or frontend payloads.

### 3.4 Cluster Identity & Region / Subscription / Resource Group Verification
- **Authorized Azure Regions**: Validates against a canonical list of 30 Azure regions (e.g. `centralindia`, `westeurope`, `eastus`, `northeurope`).
- **Subscription Authorization**: Validates UUID or alphanumeric subscription ID syntax; ensures endpoint subscription matches cluster metadata.
- **Resource Group Authorization**: Validates resource group name syntax; verifies endpoint resource group matches cluster metadata.
- **Endpoint Verification**:
  - Rejects plain HTTP (`http://`).
  - Rejects arbitrary public IP addresses (e.g. `https://20.198.50.10:443`).
  - Rejects untrusted domains.
  - Accepts standard AKS domains: `https://<cluster>.<region>.azmk8s.io:443`, privatelink `https://<cluster>.privatelink.<region>.azmk8s.io:443`, and canonical internal URI format `aks://subscriptions/<sub-id>/resourceGroups/<rg>/providers/Microsoft.ContainerService/managedClusters/<cluster>`.

### 3.5 Typed Kubernetes Client
- Configures `kubernetes.client.Configuration` using the short-lived bearer token.
- Returns typed `ClusterConnection` with initialized `ApiClient`, `AppsV1Api`, and `CoreV1Api`.
- Does not invoke shell, CLI, or child processes.

### 3.6 Non-Mutating Health Check
- Executes non-mutating `CoreV1Api.get_api_resources()` probe against the cluster API.
- Measures latency in milliseconds.
- Returns structured `ClusterHealthCheckResult` with `ClusterHealthStatus.HEALTHY` or `ClusterHealthStatus.UNHEALTHY`.
- Safely handles API exceptions and timeouts.

### 3.7 Provider Capabilities
Accurately reports supported capabilities for execution gating:
- `supports_deployment = True`
- `supports_rollback = True`
- `supports_scale = True`
- `supports_logs = True`
- `supports_namespace_operations = True`
- `supports_metrics = False` (set to `False` until dedicated metrics pipeline is implemented)

---

## 4. Multi-Cloud Provider Support Matrix

| Provider | Canonical Identifier | Alias | Credential Scheme | Status |
| :--- | :--- | :--- | :--- | :--- |
| **Local Minikube** | `minikube` | `local` | `kubeconfig` | Implemented (Phase 2A) |
| **AWS EKS** | `aws-eks` | `eks` | `aws-irsa`, `aws-iam`, `aws-mock` | Implemented (Phase 2B-1) |
| **Google GKE** | `gcp-gke` | `gke` | `gcp-workload-identity`, `gcp-mock` | Implemented (Phase 2B-2) |
| **Azure AKS** | `azure-aks` | `aks` | `azure-managed-identity`, `azure-mock` | **Implemented (Phase 2B-3)** |
| **AliCloud ACK** | `alicloud` | - | - | Fail-Closed Non-Goal |
| **Oracle OKE** | `oracle-oke` | - | - | Fail-Closed Non-Goal |

---

## 5. Security & Isolation Invariants

1. **Zero Credential Persistence**: Azure access tokens and secrets are never persisted in PostgreSQL or written to disk.
2. **Safe Logging & Telemetry**: Diagnostic and audit records use `to_safe_dict()` to strip sensitive tokens.
3. **Tenant Isolation**: Cluster resolution is strictly scoped by tenant; cross-tenant access fails closed with `PermissionError`.
4. **Target Authorization**: Simulation target equals execution target; approval requests lock the exact cluster, subscription, and resource group identity across approval resumes.
5. **Target-Aware Idempotency**: Idempotency keys incorporate target cluster identity to prevent cross-cluster replay attacks.
6. **Policy Engine Enforcement**: ExecutionController enforces OPA / PolicyEngine prior to establishing any cluster connection.

---

## 6. Verification & Test Coverage

- **Total Test Suite**: 630 passed, 3 skipped (gated live cloud tests), 1 existing deprecation warning.
- **Zero Regressions**: All 585 tests from Phase 2B-2 remain 100% green.
- **AKS Specific Suite (`tests/unit/cluster/test_azure_aks.py`)**: 45 passed, 1 skipped.
- **AST Zero-Branching Audit**: Verified across 8 control plane modules with zero cloud provider conditionals.
- **Live Multi-Cluster & Closed-Loop Tests**: 7 passed on live Minikube and PostgreSQL clusters.
- **Browser Playwright Verification**: Clean execution with 0 console errors and 0 uncaught exceptions.

---

## 7. Out of Scope / Non-Goals
The following cloud provisioning features remain explicitly out of scope:
- Automatic AKS cluster creation or deletion
- Azure subscription or Resource Group provisioning
- Virtual Network (VNet) or Subnet creation
- Terraform / Crossplane infrastructure-as-code automation
- Automatic Azure Managed Identity or RBAC role assignment
- Multi-region automated failover
