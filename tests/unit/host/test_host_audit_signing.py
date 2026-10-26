"""
Unit tests for Host Audit Lineage Signing and Cryptographic Verification (M10.1D).
"""

from datetime import datetime, timezone
import pytest
from cryptography.hazmat.primitives.asymmetric import ed25519

from jarvis.audit.signing import DEFAULT_PUBLIC_KEY_ID
from jarvis.domain.actions import ActionType, HostServiceAction, ServiceTargetState
from jarvis.domain.auth import AuthenticatedPrincipal
from jarvis.host.audit import (
    HOST_AUDIT_SCHEMA_VERSION,
    HostAuditLineageSigner,
    HostAuditLineageVerifier,
    HostAuditSignatureEnvelope,
    HostAuditVerificationStatus,
    canonicalize_host_audit_payload,
)
from jarvis.host.pre_dispatch import PreDispatchContractRequest


@pytest.fixture
def key_pair() -> tuple[ed25519.Ed25519PrivateKey, ed25519.Ed25519PublicKey]:
    private_key = ed25519.Ed25519PrivateKey.generate()
    public_key = private_key.public_key()
    return private_key, public_key


@pytest.fixture
def valid_audit_payload() -> dict:
    return {
        "schema_version": HOST_AUDIT_SCHEMA_VERSION,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "task_id": "task-audit-100",
        "action_id": "act-audit-100",
        "action_type": "host.service_start",
        "service_name": "nginx",
        "tenant_id": "tenant-corp",
        "principal": {
            "user_id": "user-ops-1",
            "roles": ["operator"],
        },
        "resolved_host": {
            "host_id": "host-srv-100",
            "hostname": "srv-100.corp",
            "environment": "production",
            "provenance": {"source": "cmdb", "confidence": "HIGH"},
            "inventory_version": 1,
        },
        "risk_assessment": {
            "level": "high",
            "requires_approval": True,
            "block": False,
            "rollback_feasible": True,
        },
        "policy_decision": {
            "decision": "require_approval",
            "policy": "high-risk-requires-approval",
        },
        "approval": {
            "approval_id": "appr-100",
            "status": "APPROVED",
            "approver_id": "admin-dana",
        },
        "authorization_decision": {
            "authorized": True,
            "evaluated_checks": {"tenant_isolation": True, "principal_role": True},
        },
        "actuation_gate": {
            "allow_live_host_actuation": False,
            "gate_open": False,
        },
        "pre_dispatch_status": "VERIFIED",
    }


class TestHostAuditSigningAndVerification:
    def test_canonicalization_determinism(self, valid_audit_payload: dict):
        # Two dicts with reversed key order
        payload_a = dict(valid_audit_payload)
        payload_b = dict(reversed(list(valid_audit_payload.items())))

        bytes_a, sha_a = canonicalize_host_audit_payload(payload_a)
        bytes_b, sha_b = canonicalize_host_audit_payload(payload_b)

        assert bytes_a == bytes_b
        assert sha_a == sha_b
        assert len(sha_a) == 64

    def test_signing_and_verification_success(
        self,
        valid_audit_payload: dict,
        key_pair: tuple[ed25519.Ed25519PrivateKey, ed25519.Ed25519PublicKey],
    ):
        private_key, public_key = key_pair

        envelope = HostAuditLineageSigner.sign(
            payload=valid_audit_payload,
            private_key=private_key,
            public_key_id="jarvis-key-01",
        )

        assert envelope.public_key_id == "jarvis-key-01"
        assert envelope.signature_algorithm == "ed25519"
        assert len(envelope.signature) == 128
        assert len(envelope.payload_sha256) == 64

        result = HostAuditLineageVerifier.verify(
            envelope=envelope,
            trusted_public_key=public_key,
            expected_key_id="jarvis-key-01",
        )

        assert result.is_valid is True
        assert result.status == HostAuditVerificationStatus.VALID

    def test_tampered_payload_rejected(
        self,
        valid_audit_payload: dict,
        key_pair: tuple[ed25519.Ed25519PrivateKey, ed25519.Ed25519PublicKey],
    ):
        private_key, public_key = key_pair
        envelope = HostAuditLineageSigner.sign(valid_audit_payload, private_key)

        # Adversary alters tenant_id in payload
        envelope.payload["tenant_id"] = "tenant-attacker"

        result = HostAuditLineageVerifier.verify(envelope, public_key)
        assert result.is_valid is False
        assert result.status == HostAuditVerificationStatus.PAYLOAD_TAMPERED
        assert any("checksum mismatch" in r for r in result.reasons)

    def test_tampered_signature_rejected(
        self,
        valid_audit_payload: dict,
        key_pair: tuple[ed25519.Ed25519PrivateKey, ed25519.Ed25519PublicKey],
    ):
        private_key, public_key = key_pair
        envelope = HostAuditLineageSigner.sign(valid_audit_payload, private_key)

        # Alter one hex character of signature
        corrupted_sig = ("0" if envelope.signature[0] != "0" else "1") + envelope.signature[1:]
        corrupted_envelope = envelope.model_copy(update={"signature": corrupted_sig})

        result = HostAuditLineageVerifier.verify(corrupted_envelope, public_key)
        assert result.is_valid is False
        assert result.status == HostAuditVerificationStatus.SIGNATURE_INVALID

    def test_wrong_public_key_rejected(
        self,
        valid_audit_payload: dict,
        key_pair: tuple[ed25519.Ed25519PrivateKey, ed25519.Ed25519PublicKey],
    ):
        private_key, _ = key_pair
        envelope = HostAuditLineageSigner.sign(valid_audit_payload, private_key)

        unrelated_key = ed25519.Ed25519PrivateKey.generate().public_key()
        result = HostAuditLineageVerifier.verify(envelope, unrelated_key)
        assert result.is_valid is False
        assert result.status == HostAuditVerificationStatus.SIGNATURE_INVALID

    def test_key_id_mismatch_rejected(
        self,
        valid_audit_payload: dict,
        key_pair: tuple[ed25519.Ed25519PrivateKey, ed25519.Ed25519PublicKey],
    ):
        private_key, public_key = key_pair
        envelope = HostAuditLineageSigner.sign(
            valid_audit_payload,
            private_key,
            public_key_id="key-expected-a",
        )

        result = HostAuditLineageVerifier.verify(
            envelope,
            public_key,
            expected_key_id="key-expected-b",
        )
        assert result.is_valid is False
        assert result.status == HostAuditVerificationStatus.KEY_ID_MISMATCH

    def test_unsupported_algorithm_rejected(
        self,
        valid_audit_payload: dict,
        key_pair: tuple[ed25519.Ed25519PrivateKey, ed25519.Ed25519PublicKey],
    ):
        private_key, public_key = key_pair
        envelope = HostAuditLineageSigner.sign(valid_audit_payload, private_key)
        invalid_algo_envelope = envelope.model_copy(update={"signature_algorithm": "rsa-4096"})

        result = HostAuditLineageVerifier.verify(invalid_algo_envelope, public_key)
        assert result.is_valid is False
        assert result.status == HostAuditVerificationStatus.UNSUPPORTED_ALGORITHM

    def test_version_mismatch_rejected(
        self,
        valid_audit_payload: dict,
        key_pair: tuple[ed25519.Ed25519PrivateKey, ed25519.Ed25519PublicKey],
    ):
        private_key, public_key = key_pair
        invalid_version_payload = dict(valid_audit_payload)
        invalid_version_payload["schema_version"] = "jarvis-host-audit-v999"

        with pytest.raises(ValueError, match="Unsupported schema_version"):
            HostAuditLineageSigner.sign(invalid_version_payload, private_key)

    def test_missing_required_fields_rejected(
        self,
        valid_audit_payload: dict,
        key_pair: tuple[ed25519.Ed25519PrivateKey, ed25519.Ed25519PublicKey],
    ):
        private_key, _ = key_pair
        incomplete_payload = dict(valid_audit_payload)
        del incomplete_payload["risk_assessment"]

        with pytest.raises(ValueError, match="missing required fields"):
            HostAuditLineageSigner.sign(incomplete_payload, private_key)

    def test_identity_and_request_binding_verification(
        self,
        valid_audit_payload: dict,
        key_pair: tuple[ed25519.Ed25519PrivateKey, ed25519.Ed25519PublicKey],
    ):
        private_key, public_key = key_pair
        envelope = HostAuditLineageSigner.sign(valid_audit_payload, private_key)

        matching_request = PreDispatchContractRequest(
            task_id="task-audit-100",
            action=HostServiceAction(
                action_id="act-audit-100",
                task_id="task-audit-100",
                idempotency_key="idemp-100",
                action_type=ActionType.HOST_SERVICE_START,
                host_id="host-srv-100",
                service_name="nginx",
                target_state=ServiceTargetState.ACTIVE,
                tenant_id="tenant-corp",
            ),
            principal=AuthenticatedPrincipal(
                user_id="user-ops-1",
                tenant_id="tenant-corp",
            ),
            approval_id="appr-100",
            allow_live_host_actuation=False,
        )

        # 1. Matching binding passes
        res_matching = HostAuditLineageVerifier.verify(
            envelope=envelope,
            trusted_public_key=public_key,
            expected_request=matching_request,
        )
        assert res_matching.is_valid is True
        assert res_matching.status == HostAuditVerificationStatus.VALID

        # 2. Mismatched action_id fails
        mismatched_action_req = matching_request.model_copy(
            update={
                "action": HostServiceAction(
                    action_id="act-audit-DIFFERENT",
                    task_id="task-audit-100",
                    idempotency_key="idemp-100",
                    action_type=ActionType.HOST_SERVICE_START,
                    host_id="host-srv-100",
                    service_name="nginx",
                    target_state=ServiceTargetState.ACTIVE,
                    tenant_id="tenant-corp",
                )
            }
        )
        res_mismatched = HostAuditLineageVerifier.verify(
            envelope=envelope,
            trusted_public_key=public_key,
            expected_request=mismatched_action_req,
        )
        assert res_mismatched.is_valid is False
        assert res_mismatched.status == HostAuditVerificationStatus.IDENTITY_MISMATCH

    def test_no_private_key_disclosure(
        self,
        valid_audit_payload: dict,
        key_pair: tuple[ed25519.Ed25519PrivateKey, ed25519.Ed25519PublicKey],
    ):
        private_key, public_key = key_pair
        envelope = HostAuditLineageSigner.sign(valid_audit_payload, private_key)

        envelope_dump = envelope.model_dump_json()
        assert "private" not in envelope_dump.lower()
        assert "seed" not in envelope_dump.lower()
