"""
Unit tests for the AI Root-Cause Analysis (RCA) Engine (M2 Phase 3).
"""

from datetime import datetime, timezone
import pytest

from jarvis.domain.incident import Incident, IncidentEvidence, IncidentStatus
from jarvis.domain.observability import EventSeverity, OperationalEventType
from jarvis.domain.rca import FaultCategory, RootCauseStatus
from jarvis.llm.mock import MockLLMProvider
from jarvis.rca.engine import RCAEngine


def _create_test_incident(
    messages: list[str],
    service: str = "payment-service",
    workload: str = "payment-service",
) -> Incident:
    now = datetime.now(timezone.utc)
    evidence = [
        IncidentEvidence(
            event_id=f"evt-{i}",
            event_type=OperationalEventType.LOG if "log" in msg.lower() else OperationalEventType.ALERT,
            severity=EventSeverity.CRITICAL,
            source="loki",
            timestamp=now,
            message=msg,
            service=service,
            workload=workload,
            role="trigger" if i == 0 else "supporting",
        )
        for i, msg in enumerate(messages)
    ]
    return Incident(
        incident_id="inc-engine-1",
        tenant_id="tenant-alpha",
        status=IncidentStatus.OPEN,
        severity=EventSeverity.CRITICAL,
        title=f"Incident in {service}",
        summary=f"Critical errors reported in {service}",
        started_at=now,
        last_observed_at=now,
        service=service,
        workload=workload,
        namespace="default",
        evidence=evidence,
        dedup_key="dedup-engine-1",
    )


@pytest.mark.anyio
async def test_rca_engine_diagnoses_oom():
    provider = MockLLMProvider()
    engine = RCAEngine(llm_provider=provider)

    incident = _create_test_incident([
        "Container payment-service terminated with exit code 137 (OOMKilled)",
        "kernel: memory cgroup out of memory: Kill process 102",
    ])

    analysis = await engine.analyze(incident=incident, version=1)

    assert analysis.incident_id == incident.incident_id
    assert analysis.tenant_id == incident.tenant_id
    assert analysis.primary_category == FaultCategory.OOM
    assert analysis.confidence >= 0.85
    assert analysis.root_cause_proposal is not None
    assert analysis.root_cause_proposal.selected_hypothesis.category == FaultCategory.OOM

    # Check remediation proposal
    assert analysis.remediation_proposal is not None
    assert analysis.remediation_proposal.action_type == "restart"
    assert analysis.remediation_proposal.requires_human_review is True

    # Check IntentSchema handoff
    intent = analysis.remediation_proposal.proposed_intent
    assert intent is not None
    assert intent.action == "restart"
    assert intent.service == "payment-service"
    assert intent.tenant_id == "tenant-alpha"


@pytest.mark.anyio
async def test_rca_engine_diagnoses_deadlock():
    provider = MockLLMProvider()
    engine = RCAEngine(llm_provider=provider)

    incident = _create_test_incident([
        "ERROR: deadlock detected - Process 14 waits for ShareLock on transaction 821",
        "Detail: deadlock found when trying to get lock in postgres",
    ], service="order-service", workload="order-service")

    analysis = await engine.analyze(incident=incident, version=1)

    assert analysis.primary_category == FaultCategory.DATABASE_DEADLOCK
    assert analysis.confidence >= 0.85
    assert analysis.remediation_proposal is not None
    assert analysis.remediation_proposal.action_type == "investigate"


@pytest.mark.anyio
async def test_rca_engine_diagnoses_configuration_drift():
    provider = MockLLMProvider()
    engine = RCAEngine(llm_provider=provider)

    incident = _create_test_incident([
        "Pod payment-service is in CrashLoopBackOff: ConfigMap payment-config not found",
        "Failed to load environment variables from secret: configuration error",
    ])

    analysis = await engine.analyze(incident=incident, version=1)

    assert analysis.primary_category == FaultCategory.CONFIGURATION_DRIFT
    assert analysis.confidence >= 0.80
    assert analysis.remediation_proposal is not None
    assert analysis.remediation_proposal.action_type == "rollback"
    assert analysis.remediation_proposal.proposed_intent is not None
    assert analysis.remediation_proposal.proposed_intent.action == "rollback"


@pytest.mark.anyio
async def test_rca_engine_diagnoses_network_partition():
    provider = MockLLMProvider()
    engine = RCAEngine(llm_provider=provider)

    incident = _create_test_incident([
        "dial tcp 10.96.0.12:443: connect: connection timed out",
        "upstream connect error: 504 Gateway Timeout connecting to downstream service",
    ], service="api-gateway", workload="api-gateway")

    analysis = await engine.analyze(incident=incident, version=1)

    assert analysis.primary_category == FaultCategory.NETWORK_PARTITION
    assert analysis.confidence >= 0.75


@pytest.mark.anyio
async def test_rca_engine_handles_ambiguous_evidence():
    provider = MockLLMProvider()
    engine = RCAEngine(llm_provider=provider)

    incident = _create_test_incident([
        "ambiguous intermittent latency warning and sporadic disconnect",
    ])

    analysis = await engine.analyze(incident=incident, version=1)

    assert analysis.status == RootCauseStatus.INCONCLUSIVE
    assert len(analysis.hypotheses) >= 2


@pytest.mark.anyio
async def test_rca_engine_fallback_on_llm_error():
    class FailingLLMProvider(MockLLMProvider):
        async def complete(self, prompt, response_model):
            raise RuntimeError("LLM API connection failed")

    engine = RCAEngine(llm_provider=FailingLLMProvider())
    incident = _create_test_incident([
        "Container payment-service terminated with exit code 137 (OOMKilled)",
    ])

    analysis = await engine.analyze(incident=incident, version=1)

    # Fallback to deterministic pattern
    assert analysis.primary_category == FaultCategory.OOM
    assert analysis.root_cause_proposal is not None
    assert "Fallback rule-based diagnosis" in analysis.hypotheses[0].reasoning_summary
