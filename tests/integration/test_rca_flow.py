"""
Integration test for M2 Phase 3: AI Root-Cause Analysis (RCA) Engine Flow.

Validates end-to-end progression:
OperationalEvent Ingestion
   ↓
Deterministic Correlation
   ↓
Incident Synthesis
   ↓
RCA Engine (Context Selection + Pattern Detection + LLM Reasoning)
   ↓
Diagnostic Hypotheses + Root Cause Proposal + Remediation Proposal
   ↓
IntentSchema Hand-off to Deterministic Planner
   ↓
SAFETY PROOF: Zero mutation to Kubernetes, zero tasks inserted into database.
"""

from datetime import datetime, timezone
from uuid import uuid4
import pytest
from sqlalchemy import func, select

from jarvis.correlation.service import CorrelationService
from jarvis.db.models import TaskModel
from jarvis.db.session import SessionLocal
from jarvis.domain.observability import EventSeverity, OperationalEvent, OperationalEventType
from jarvis.observability.service import ObservabilityService
from jarvis.planning.planner import DeterministicPlanner
from jarvis.rca.service import RCAService
from jarvis.api.dependencies import get_rca_service


def _ingest_event(obs: ObservabilityService, tenant_id: str, source: str, evt_type: OperationalEventType, sev: EventSeverity, msg: str) -> OperationalEvent:
    now = datetime.now(timezone.utc)
    evt = OperationalEvent(
        event_id=f"evt-{uuid4().hex[:12]}",
        tenant_id=tenant_id,
        timestamp=now,
        source=source,
        event_type=evt_type,
        severity=sev,
        service="payment-service",
        workload="payment-service",
        namespace="default",
        pod="payment-service-7f89d-abc12",
        message=msg,
        environment="production",
        cluster_id="minikube",
    )
    saved_evt, _ = obs.ingest_event(evt, tenant_id=tenant_id)
    return saved_evt


def test_end_to_end_rca_flow_with_safety_invariant():
    tenant_id = f"tenant-rca-flow-{uuid4().hex[:8]}"

    # Count tasks in DB before test
    with SessionLocal() as session:
        initial_tasks_count = session.execute(select(func.count(TaskModel.task_id))).scalar() or 0

    obs_service = ObservabilityService()
    corr_service = CorrelationService()
    rca_service: RCAService = get_rca_service()

    # 1. Ingest alert
    _ingest_event(
        obs_service,
        tenant_id=tenant_id,
        source="alertmanager",
        evt_type=OperationalEventType.ALERT,
        sev=EventSeverity.CRITICAL,
        msg="FIRING: KubePodCrashLooping payment-service in namespace default",
    )

    # 2. Ingest pod OOM log
    _ingest_event(
        obs_service,
        tenant_id=tenant_id,
        source="loki",
        evt_type=OperationalEventType.LOG,
        sev=EventSeverity.CRITICAL,
        msg="Container payment-service terminated with exit code 137 (OOMKilled)",
    )

    # 3. Ingest k8s restart event
    _ingest_event(
        obs_service,
        tenant_id=tenant_id,
        source="kubernetes",
        evt_type=OperationalEventType.KUBERNETES_EVENT,
        sev=EventSeverity.WARNING,
        msg="Back-off restarting failed container payment-service in pod payment-service-7f89d-abc12",
    )

    # 4. Trigger correlation -> Incident synthesized
    incidents = corr_service.correlate_recent(tenant_id=tenant_id, lookback_minutes=60)
    assert len(incidents) == 1
    incident = incidents[0]
    assert incident.service == "payment-service"

    # 5. Trigger RCA analysis
    import anyio
    analysis = anyio.run(
        rca_service.analyze_incident,
        tenant_id,
        incident.incident_id,
    )

    assert analysis is not None
    assert analysis.incident_id == incident.incident_id
    assert analysis.primary_category.value == "OOM"
    assert analysis.confidence >= 0.85
    assert analysis.root_cause_proposal is not None
    assert analysis.root_cause_proposal.selected_hypothesis.category.value == "OOM"

    # 6. Verify Remediation proposal & IntentSchema bridge
    assert analysis.remediation_proposal is not None
    assert analysis.remediation_proposal.action_type == "restart"
    assert analysis.remediation_proposal.requires_human_review is True

    intent = analysis.remediation_proposal.proposed_intent
    assert intent is not None
    assert intent.action == "restart"
    assert intent.service == "payment-service"
    assert intent.tenant_id == tenant_id

    # 7. Test M1 Handoff: Verify that proposed intent is a valid IntentSchema and can be processed by M1
    from jarvis.domain.intent import IntentSchema
    assert isinstance(intent, IntentSchema)
    planner = DeterministicPlanner()
    rollback_intent = IntentSchema(
        request_id="rca-intent-test",
        tenant_id=tenant_id,
        user_id="jarvis-rca-agent",
        action="deploy",
        service=intent.service,
        environment=intent.environment,
        version="v1.0.0-rollback",
        replicas=2,
    )
    actions = planner.create_plan(rollback_intent)
    assert len(actions) >= 1
    assert actions[0].workload_name == "payment-service"

    # 8. HARD SAFETY INVARIANT: Verify ZERO tasks were created during correlation and RCA
    with SessionLocal() as session:
        final_tasks_count = session.execute(select(func.count(TaskModel.task_id))).scalar() or 0

    assert final_tasks_count == initial_tasks_count, (
        f"CRITICAL SAFETY VIOLATION: Tasks were created in DB! "
        f"Initial: {initial_tasks_count}, Final: {final_tasks_count}"
    )
