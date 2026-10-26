"""
Governed Host Execution Dispatcher for DevOps Jarvis M10.1D.

Binds the PreDispatchValidator to the HostTransportAdapter, ensuring that:
1. No transport operation can ever execute without 100% pre-dispatch governance verification.
2. The default-deny actuation gate (allow_live_host_actuation) is strictly enforced.
3. Successful simulated executions produce cryptographically signed audit records.
"""

from __future__ import annotations

from typing import Any
from uuid import uuid4
from cryptography.hazmat.primitives.asymmetric import ed25519
from pydantic import BaseModel, Field

from jarvis.audit.signing import DEFAULT_PUBLIC_KEY_ID
from jarvis.host.audit import HostAuditLineageSigner, HostAuditSignatureEnvelope
from jarvis.host.pre_dispatch import (
    PreDispatchContractRequest,
    PreDispatchValidator,
    PreDispatchVerificationResult,
)
from jarvis.host.transport import (
    HostTransportAdapter,
    HostTransportRequest,
    HostTransportResult,
    SimulatedHostTransportAdapter,
)


class GovernedHostExecutionResult(BaseModel):
    """Aggregate result of governed pre-dispatch verification, transport execution, and signed lineage."""

    pre_dispatch_result: PreDispatchVerificationResult
    transport_request: HostTransportRequest | None = None
    transport_result: HostTransportResult | None = None
    signed_audit_envelope: HostAuditSignatureEnvelope | None = None
    dispatched: bool = Field(
        default=False,
        description="True if the transport adapter was invoked.",
    )
    error: str | None = Field(
        default=None,
        description="Reason if execution was halted by governance or actuation gate.",
    )


class GovernedHostDispatcher:
    """
    Dispatcher enforcing end-to-end governance before transport invocation.

    Invariants:
    - Never invokes transport if pre-dispatch verification fails.
    - Never invokes live transport if allow_live_host_actuation is False.
    - Permits strictly in-memory simulation only when explicit allow_simulation is granted.
    - Binds transport outcome to audit lineage and signs the final payload.
    """

    def __init__(
        self,
        pre_dispatch_validator: PreDispatchValidator,
        transport_adapter: HostTransportAdapter,
        signing_key: ed25519.Ed25519PrivateKey | None = None,
        public_key_id: str = DEFAULT_PUBLIC_KEY_ID,
    ) -> None:
        self._pre_dispatch_validator = pre_dispatch_validator
        self._transport_adapter = transport_adapter
        self._signing_key = signing_key
        self._public_key_id = public_key_id

    @property
    def public_key(self) -> ed25519.Ed25519PublicKey | None:
        if self._signing_key is not None:
            return self._signing_key.public_key()
        return None

    def dispatch(
        self,
        request: PreDispatchContractRequest,
        allow_simulation: bool | None = None,
    ) -> GovernedHostExecutionResult:
        # 1. Mandatory Pre-Dispatch Governance
        verification = self._pre_dispatch_validator.verify(request)
        if not verification.verified:
            signed_envelope: HostAuditSignatureEnvelope | None = None
            if self._signing_key is not None:
                audit_payload = dict(verification.audit_lineage_payload)
                audit_payload["execution_outcome"] = {
                    "status": "HALTED",
                    "reasons": verification.reasons,
                    "is_simulated": True,
                }
                signed_envelope = HostAuditLineageSigner.sign(
                    payload=audit_payload,
                    private_key=self._signing_key,
                    public_key_id=self._public_key_id,
                )
            return GovernedHostExecutionResult(
                pre_dispatch_result=verification,
                dispatched=False,
                signed_audit_envelope=signed_envelope,
                error="Pre-dispatch governance checks failed. Operation halted.",
            )

        # 2. Actuation Safety Gate (default-deny)
        effective_allow_simulation = (
            allow_simulation
            if allow_simulation is not None
            else getattr(request, "allow_simulation", False)
        )
        is_simulated_adapter = getattr(self._transport_adapter, "is_simulated", False) or isinstance(
            self._transport_adapter, SimulatedHostTransportAdapter
        )

        if not verification.dispatch_permitted:
            if effective_allow_simulation and is_simulated_adapter:
                # Permitted strictly for in-memory simulated transport
                pass
            else:
                signed_envelope = None
                if self._signing_key is not None:
                    audit_payload = dict(verification.audit_lineage_payload)
                    audit_payload["execution_outcome"] = {
                        "status": "PROHIBITED",
                        "reason": "Actuation gate 'allow_live_host_actuation' is False (default-deny).",
                        "is_simulated": True,
                    }
                    signed_envelope = HostAuditLineageSigner.sign(
                        payload=audit_payload,
                        private_key=self._signing_key,
                        public_key_id=self._public_key_id,
                    )
                return GovernedHostExecutionResult(
                    pre_dispatch_result=verification,
                    dispatched=False,
                    signed_audit_envelope=signed_envelope,
                    error="Actuation gate 'allow_live_host_actuation' is False (default-deny). Dispatch prohibited.",
                )

        # 3. Construct Bound Transport Request
        resolved_host = verification.resolved_host
        assert resolved_host is not None

        target_state = getattr(request.action, "target_state", None)
        timeout_seconds = getattr(request.action, "timeout_seconds", 30)

        transport_request = HostTransportRequest(
            request_id=str(uuid4()),
            task_id=request.task_id,
            action_id=request.action.action_id,
            action_type=request.action.action_type,
            tenant_id=request.principal.tenant_id,
            host_id=resolved_host.host_id,
            hostname=resolved_host.hostname,
            service_name=request.action.service_name,
            expected_target_state=target_state,
            timeout_seconds=timeout_seconds,
            provenance={
                "environment": resolved_host.environment,
                "verified_at": verification.audit_lineage_payload.get("timestamp"),
            },
        )

        # 4. Invoke Transport Adapter
        transport_result = self._transport_adapter.execute(transport_request)

        # 5. Enrich and Sign Audit Lineage
        audit_payload = dict(verification.audit_lineage_payload)
        audit_payload["execution_outcome"] = {
            "status": str(transport_result.status),
            "observed_state": str(transport_result.observed_state),
            "state_verified": transport_result.state_verified,
            "exit_code": transport_result.exit_code,
            "duration_ms": transport_result.duration_ms,
            "is_simulated": transport_result.is_simulated,
        }

        signed_envelope: HostAuditSignatureEnvelope | None = None
        if self._signing_key is not None:
            signed_envelope = HostAuditLineageSigner.sign(
                payload=audit_payload,
                private_key=self._signing_key,
                public_key_id=self._public_key_id,
            )

        return GovernedHostExecutionResult(
            pre_dispatch_result=verification,
            transport_request=transport_request,
            transport_result=transport_result,
            signed_audit_envelope=signed_envelope,
            dispatched=True,
        )
