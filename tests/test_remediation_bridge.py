"""
Unit tests for RemediationBridge (M2 Phase 4).

Verifies the deterministic translation boundary:
    RemediationProposal → IntentSchema

Ensures:
- Action allowlist enforcement (restart, rollback, scale, deploy)
- Unsupported actions rejected before planning
- Cross-tenant proposals rejected
- Missing scope rejected
- Prohibited command injection patterns rejected
- RCA confidence never treated as authorization
- Generated IntentSchema is well-formed for the M1 planner
"""

from datetime import datetime, timezone
import pytest

from jarvis.domain.incident import Incident
from jarvis.domain.intent import IntentSchema
from jarvis.domain.observability import EventSeverity
from jarvis.domain.rca import RemediationProposal, RemediationStatus
from jarvis.remediation.bridge import RemediationBridge
from jarvis.remediation.exceptions import (
    RemediationValidationError,
    TenantMismatchError,
    UnsupportedRemediationError,
)


def _make_incident(
    *,
    tenant_id: str = "tenant-alpha",
    incident_id: str = "inc-100",
    service: str = "payment-service",
    environment: str = "staging",
) -> Incident:
    return Incident(
        incident_id=incident_id,
        tenant_id=tenant_id,
        severity=EventSeverity.CRITICAL,
        title="High error rate on payment-service",
        summary="Multiple pod crashes observed in payment-service.",
        started_at=datetime.now(timezone.utc),
        last_observed_at=datetime.now(timezone.utc),
        environment=environment,
        service=service,
        workload=service,
        dedup_key=f"dedup-{incident_id}",
    )


def _make_proposal(
    *,
    incident_id: str = "inc-100",
    tenant_id: str = "tenant-alpha",
    action_type: str = "restart",
    service: str = "payment-service",
    environment: str = "staging",
    description: str = "Restart unhealthy pods to clear deadlock.",
    rationale: str = "Workload pods are memory-exhausted.",
    reversibility: str = "reversible",
    affected_scope: list[str] | None = None,
    proposed_intent: IntentSchema | None = None,
) -> RemediationProposal:
    return RemediationProposal(
        incident_id=incident_id,
        tenant_id=tenant_id,
        hypothesis_id="hypo-1",
        action_type=action_type,
        target_service=service,
        target_environment=environment,
        target_workload=service,
        description=description,
        rationale=rationale,
        reversibility=reversibility,
        affected_scope=[f"deployment/{service}"] if affected_scope is None else affected_scope,
        proposed_intent=proposed_intent,
    )


def test_bridge_translates_restart_to_intent():
    incident = _make_incident()
    proposal = _make_proposal(action_type="restart")

    intent = RemediationBridge.translate(incident, proposal, user_id="operator-1")

    assert intent.action == "deploy"
    assert intent.service == "payment-service"
    assert intent.environment == "staging"
    assert intent.version == "stable"
    assert intent.replicas == 1
    assert intent.tenant_id == "tenant-alpha"
    assert intent.user_id == "operator-1"
    assert intent.request_id.startswith("rem-")


def test_bridge_translates_rollback_to_intent():
    incident = _make_incident()
    proposal = _make_proposal(
        action_type="rollback",
        proposed_intent=IntentSchema(
            request_id="temp",
            tenant_id="tenant-alpha",
            user_id="rca",
            action="deploy",
            service="payment-service",
            environment="staging",
            version="v2.3.9",
        ),
    )

    intent = RemediationBridge.translate(incident, proposal)

    assert intent.action == "deploy"
    assert intent.service == "payment-service"
    assert intent.version == "v2.3.9"
    assert intent.replicas == 1


def test_bridge_translates_scale_to_intent():
    incident = _make_incident()
    proposal = _make_proposal(
        action_type="scale",
        proposed_intent=IntentSchema(
            request_id="temp",
            tenant_id="tenant-alpha",
            user_id="rca",
            action="deploy",
            service="payment-service",
            environment="staging",
            replicas=3,
        ),
    )

    intent = RemediationBridge.translate(incident, proposal)

    assert intent.action == "deploy"
    assert intent.service == "payment-service"
    assert intent.replicas == 3
    assert intent.version == "stable"


def test_bridge_rejects_unsupported_action():
    incident = _make_incident()
    proposal = _make_proposal(action_type="investigate")

    with pytest.raises(UnsupportedRemediationError) as exc_info:
        RemediationBridge.translate(incident, proposal)

    assert "Unsupported remediation action: 'investigate'" in str(exc_info.value)


def test_bridge_rejects_arbitrary_shell_and_kubectl_actions():
    incident = _make_incident()

    for forbidden_action in ["kubectl_delete", "bash_exec", "raw_script", "delete_records"]:
        proposal = _make_proposal(action_type=forbidden_action)
        with pytest.raises(UnsupportedRemediationError):
            RemediationBridge.translate(incident, proposal)


def test_bridge_rejects_cross_tenant_proposal():
    incident = _make_incident(tenant_id="tenant-alpha")
    proposal = _make_proposal(tenant_id="tenant-bravo")

    with pytest.raises(TenantMismatchError) as exc_info:
        RemediationBridge.translate(incident, proposal)

    assert "Cross-tenant remediation rejected" in str(exc_info.value)
    assert "tenant-bravo" in str(exc_info.value)


def test_bridge_rejects_missing_scope():
    incident = _make_incident()

    # Missing target_service
    p1 = _make_proposal(service="")
    with pytest.raises(RemediationValidationError) as exc:
        RemediationBridge.translate(incident, p1)
    assert "target_service" in str(exc.value)

    # Missing affected_scope
    p2 = _make_proposal(affected_scope=[])
    with pytest.raises(RemediationValidationError) as exc:
        RemediationBridge.translate(incident, p2)
    assert "affected_scope" in str(exc.value)


def test_bridge_rejects_command_injection_patterns():
    incident = _make_incident()

    injection_cases = [
        "payment-service; rm -rf /",
        "payment-service && kubectl delete all",
        "payment-service | sudo bash",
        "payment-service `cat /etc/passwd`",
    ]

    for malicious_service in injection_cases:
        proposal = _make_proposal(service=malicious_service)
        with pytest.raises(RemediationValidationError) as exc:
            RemediationBridge.translate(incident, proposal)
        assert "Prohibited pattern detected" in str(exc.value)


def test_rca_confidence_never_sets_authorization():
    """Verify high diagnostic confidence from RCA is never treated as permission."""
    incident = _make_incident(environment="production")
    proposal = _make_proposal(
        action_type="restart",
        environment="production",
    )

    # High confidence in RCA proposal
    intent = RemediationBridge.translate(incident, proposal)

    # Bridge only emits typed IntentSchema; it does not set approval or bypass flags
    assert intent.environment == "production"
    assert not hasattr(intent, "is_authorized")
    assert not hasattr(intent, "skip_approval")
