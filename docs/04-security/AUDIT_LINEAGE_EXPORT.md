# DevOps Jarvis — Audit Lineage Export Specification

**Document Version**: 1.1.0
**Status**: APPROVED / IMPLEMENTED (M9 Phase 6, Slice C — Optional Ed25519 Digital Signing)
**Classification**: Platform Security & Audit Governance

---

## 1. Overview & Objectives

The Audit Lineage Export capability provides automated, tenant-isolated, deterministic extraction of complete operational audit trails for DevOps Jarvis governed operations.

### Key Capabilities
- **Read-Only Reconstruction**: Traverses authoritative relational tables (tasks, approvals, canary rollouts, stage evaluations, state transitions, idempotency records) without mutating system state.
- **Strict Tenant Isolation**: Enforces mandatory tenant boundaries derived from authenticated JWT tokens. Cross-tenant queries fail closed with `404 Not Found` without disclosing resource presence.
- **Cryptographic Byte Manifest**: Generates an SHA-256 manifest over canonicalized JSON bytes, allowing third-party tools to verify export payload integrity offline.
- **Optional Ed25519 Asymmetric Digital Signatures**: Supports cryptographic non-repudiation and origin authenticity by signing the manifest payload digest with a configured Ed25519 private key.
- **Tamper-Evident Hash Chaining**: Retains internal forward SHA-256 hash chains across chronological operational steps.
- **Honest Evidence Reporting**: Unrecorded lifecycle stages are explicitly reported as `MISSING` or `UNAVAILABLE`; zero evidence is fabricated.

---

## 2. API Contract & Routing

### Endpoint
```http
GET /api/v1/audit/lineage/{entity_type}/{entity_id}/export
```

### Supported Entity Types (Allowlist)
| Entity Type | Aliases | Description |
|:---|:---|:---|
| `task` | `tasks` | Single governed execution task (intent, plan, risk, policy, simulation, approval, execution). |
| `canary` | `canary_rollout`, `canary_rollouts`, `canary-rollout`, `canaries` | Single-cluster progressive canary rollout with stage evaluations and weight shifts. |
| `multi-cluster` | `multi_cluster`, `multi-cluster-plan`, `multi_cluster_plan`, `plans` | Multi-cluster progressive delivery plan coordinating sequential or coordinated fleet rollouts. |

*Any entity type outside this allowlist is rejected with `400 Bad Request`.*

### Identifier Whitelist
- Entity IDs must match `^[a-zA-Z0-9_\-\.]{1,128}$` without directory traversal sequences (`..`).
- Malformed identifiers are rejected with `400 Bad Request`.

### HTTP Status Codes
| Status Code | Reason |
|:---|:---|
| `200 OK` | Lineage successfully reconstructed and packaged with cryptographic manifest. |
| `400 Bad Request` | Unsupported `entity_type` or malformed `entity_id`. |
| `401 Unauthorized` | Missing, expired, or invalid JWT bearer token. |
| `404 Not Found` | Entity not found within authenticated tenant scope (also returned for cross-tenant access). |
| `500 Internal Server Error` | Transient internal error or misconfigured signing key (sanitized error message). |

---

## 3. Export Schema Specification

### Package Structure (`AuditLineageExportPackage`)
```json
{
  "export_schema_version": "1.0.0",
  "exported_at": "2026-10-21T13:18:35.123456+00:00",
  "manifest": {
    "algorithm": "SHA-256",
    "canonicalization": "canonical_json_v1",
    "payload_sha256": "3a7bd39e4a7099...64-char-hex...",
    "signature": "d4e2...128-lowercase-hex-chars...",
    "signature_algorithm": "ed25519",
    "public_key_id": "jarvis-signer-v1",
    "verification_instruction": "Serialize the 'payload' object to UTF-8 bytes using sorted keys and compact separators (',', ':'), then compute sha256(canonical_bytes).hexdigest(). Compare with 'payload_sha256'. If signed, verify Ed25519 signature over ASCII bytes 'jarvis-audit-v1:<payload_sha256>:<public_key_id>' against trusted public key."
  },
  "payload": {
    "export_schema_version": "1.0.0",
    "entity_type": "task",
    "entity_id": "task-example-123",
    "tenant_id": "tenant-corp-prod",
    "lineage_graph": {
      "root_entity_type": "task",
      "root_entity_id": "task-example-123",
      "tenant_id": "tenant-corp-prod",
      "retrieval_status": "complete",
      "steps": [...],
      "recorded_stages": ["intent", "plan", "risk_assessment", "policy_decision", "approval", "actuation"],
      "missing_stages": ["simulation"],
      "related_entities": [...],
      "limitations": [...],
      "integrity": {
        "is_valid": true,
        "algorithm": "SHA-256",
        "chain_length": 6,
        "root_hash": "f2e91a...",
        "verification_message": "Cryptographic hash chain verified across 6 steps.",
        "tamper_detected": false
      },
      "generated_at": null
    }
  },
  "disclaimers": [
    "The SHA-256 export manifest proves integrity only of the exact canonical bytes in 'payload'.",
    "Lineage integrity hash chain proves sequential step integrity within the reconstructed model.",
    "The Ed25519 signature proves authenticity of origin from the private key holder corresponding to public_key_id.",
    "Neither the manifest nor the signature proves underlying relational database immutability prior to export.",
    "Trust in the public key must be established out-of-band by the verifier."
  ]
}
```

*Note: For unsigned packages (when no signing key is configured), `signature`, `signature_algorithm`, and `public_key_id` are `null`.*

---

## 4. Cryptographic Signing & Offline Verification Algorithm

### Canonicalization Rules (`canonical_json_v1`)
1. **UTF-8 Encoding**: Characters encoded as UTF-8 bytes.
2. **Key Ordering**: All JSON dictionary keys sorted lexicographically (`sort_keys=True`).
3. **Compact Separators**: No whitespace surrounding delimiters (`separators=(',', ':')`).
4. **Deterministic Scope**: Manifest covers the exact canonical bytes of `pkg["payload"]`. Volatile export envelope metadata (`exported_at`, `manifest`, `disclaimers`) is outside the hashed payload.
5. **Runtime Timestamp Exclusion**: `lineage_graph.generated_at` is normalized to `null` within `payload` to ensure that repeated exports of unchanged database records yield identical canonical bytes, matching `payload_sha256`, and deterministic signatures.

### Signing Input Specification
The Ed25519 private key signs the exact domain-separated ASCII bytes:
```text
jarvis-audit-v1:<payload_sha256>:<public_key_id>
```
- `payload_sha256`: 64-character lowercase hex string of the canonical payload hash.
- `public_key_id`: Safe identifier string matching `^[a-zA-Z0-9_\-\.]{1,128}$`.
- The signature is output as 128 lowercase hexadecimal characters (64 raw bytes).

### Key Configuration
- **`JARVIS_AUDIT_SIGNING_KEY_PATH`**: Path to a PKCS#8 Ed25519 PEM private key file (`-----BEGIN PRIVATE KEY-----`). Recommended for production to prevent holding private keys in environment tables.
- **`JARVIS_AUDIT_SIGNING_KEY`**: 64-character hex seed or PKCS#8 PEM string.
- **`JARVIS_AUDIT_PUBLIC_KEY_ID`**: Public key identifier (default: `"jarvis-signer-v1"`).
- **Fail-Closed Principle**: If signing configuration is present but unreadable, malformed, or of the wrong key type, export operations fail immediately with `HTTP 500`; the system **never** silently falls back to an unsigned export. Private key material is strictly redacted from all error logs and API responses.

### Verification Status Precedence
Offline verification evaluates the package in the following strict order:
1. Recompute and validate the canonical payload SHA-256 digest. If mismatch: **`CHECKSUM_INVALID`**.
2. If the package is unsigned (`signature` is null): **`CHECKSUM_VALID`**.
3. If signed but no trusted public key was supplied: **`SIGNATURE_NOT_VERIFIED`**.
4. If `signature_algorithm` is unsupported (not `"ed25519"`): **`UNSUPPORTED_ALGORITHM`**.
5. If Ed25519 signature verification fails: **`SIGNATURE_INVALID`**.
6. If checksum and Ed25519 signature verification pass: **`SIGNATURE_VALID`**.

### Offline Verification (Shell / OpenSSL 3.5.5 CLI Example)
```bash
#!/usr/bin/env bash
set -euo pipefail

PACKAGE_FILE="${1:-lineage_export.json}"
PUBLIC_KEY_PEM="${2:-public_key.pem}"

# 1. Verify Canonical Payload SHA-256 Checksum
COMPUTED_HASH=$(jq -S -c '.payload' "$PACKAGE_FILE" | sha256sum | awk '{print $1}')
MANIFEST_HASH=$(jq -r '.manifest.payload_sha256' "$PACKAGE_FILE")

if [ "$COMPUTED_HASH" != "$MANIFEST_HASH" ]; then
    echo "STATUS: CHECKSUM_INVALID (computed: $COMPUTED_HASH, manifest: $MANIFEST_HASH)"
    exit 1
fi

SIGNATURE_HEX=$(jq -r '.manifest.signature // empty' "$PACKAGE_FILE")
SIG_ALG=$(jq -r '.manifest.signature_algorithm // empty' "$PACKAGE_FILE")
KEY_ID=$(jq -r '.manifest.public_key_id // empty' "$PACKAGE_FILE")

# 2. Check if Package is Signed
if [ -z "$SIGNATURE_HEX" ] || [ "$SIGNATURE_HEX" = "null" ]; then
    echo "STATUS: CHECKSUM_VALID (package is unsigned)"
    exit 0
fi

if [ "$SIG_ALG" != "ed25519" ]; then
    echo "STATUS: UNSUPPORTED_ALGORITHM ($SIG_ALG)"
    exit 1
fi

if [ ! -f "$PUBLIC_KEY_PEM" ]; then
    echo "STATUS: SIGNATURE_NOT_VERIFIED (signature present, but public key file '$PUBLIC_KEY_PEM' not found)"
    exit 0
fi

# 3. Construct Signing Input Bytes
TMPDIR=$(mktemp -d)
trap 'rm -rf "$TMPDIR"' EXIT

printf "jarvis-audit-v1:%s:%s" "$MANIFEST_HASH" "$KEY_ID" > "$TMPDIR/input.bin"
printf "%s" "$SIGNATURE_HEX" | xxd -r -p > "$TMPDIR/sig.bin"

# 4. Verify with OpenSSL pkeyutl (Ed25519 requires -rawin)
if openssl pkeyutl -verify -rawin -pubin -inkey "$PUBLIC_KEY_PEM" -in "$TMPDIR/input.bin" -sigfile "$TMPDIR/sig.bin" >/dev/null 2>&1; then
    echo "STATUS: SIGNATURE_VALID (Ed25519 signature successfully verified)"
    exit 0
else
    echo "STATUS: SIGNATURE_INVALID (signature verification failed against supplied public key)"
    exit 2
fi
```

### Offline Verification (Python Example)
```python
from jarvis.audit.lineage import verify_export_package
from jarvis.audit.signing import ExportVerificationStatus

# Load package
with open("lineage_export.json", "r", encoding="utf-8") as f:
    pkg = json.load(f)

# Unsigned verification
status, msg = verify_export_package(pkg)
assert status == ExportVerificationStatus.CHECKSUM_VALID

# Signed verification with trusted public key PEM
with open("trusted_public_key.pem", "rb") as f:
    pub_pem = f.read()

status, msg = verify_export_package(pkg, trusted_public_key=pub_pem)
assert status == ExportVerificationStatus.SIGNATURE_VALID
```

---

## 5. Security Invariants & Governance Distinctions

### What the Ed25519 Signature Proves
- **Authenticity of Origin**: Proves that the exported payload was authorized and exported by the holder of the private key corresponding to `public_key_id`.
- **Non-Repudiation**: Third-party compliance auditors can verify that the manifest was not created or altered by an unauthorized party.
- **Cryptographic Commitment**: Binds the canonical payload hash directly to the signer identity, preventing re-hashing attacks on tampered payloads.

### What the Ed25519 Signature Does NOT Prove (Explicit Boundaries)
- **Not Database Immutability Proof**: Signing proves that the export accurately reflects what DevOps Jarvis queried from PostgreSQL at export time. It does not prove that a database administrator with direct SQL access did not alter raw rows prior to query execution.
- **Not WebPKI or X.509 Certification**: A standalone Ed25519 public key does not provide automated certificate revocation lists (CRL) or CA trust chains. Public key authenticity must be established out-of-band by the verifier.
- **Not Multi-Party Consensus**: Signing is performed by the DevOps Jarvis platform daemon; it does not represent multi-person operator approval ($M$-of-$N$).

### Read-Only Safety Guarantee
- The export endpoint executes read-only SQL queries (`SELECT`).
- Never approves or rejects plans.
- Never acquires or releases execution leases.
- Never mutates canary rollout states or advances stages.
- Never executes Kubernetes or cloud infrastructure mutations.
- `allow_live_canary_actuation = False` remains strictly intact.
