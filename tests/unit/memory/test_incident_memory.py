from datetime import datetime, timezone
from uuid import uuid4
import pytest

from jarvis.domain.incident import Incident, IncidentEvidence, IncidentStatus
from jarvis.domain.memory import (
    IncidentEvidenceSnapshot,
    IncidentTimelineEntry,
    IncidentTimelineEventType,
    OperatorFeedback,
    PostIncidentLearningRecord,
    RemediationOutcomeRecord,
    compute_incident_signature,
)
from jarvis.domain.observability import EventSeverity, OperationalEventType
from jarvis.memory.evidence_snapshot import EvidenceSnapshotService
from jarvis.memory.learning import PostIncidentLearningService
from jarvis.memory.outcomes import RemediationOutcomeService
from jarvis.memory.repository import PostgresIncidentMemoryRepository
from jarvis.memory.timeline import IncidentTimelineService, scrub_credentials
from jarvis.rca.context import RCAContext
from jarvis.rca.prompts import build_rca_prompt


@pytest.fixture
def memory_repo():
    return PostgresIncidentMemoryRepository()


@pytest.fixture
def timeline_service(memory_repo):
    return IncidentTimelineService(memory_repo=memory_repo)


@pytest.fixture
def evidence_service(memory_repo):
    return EvidenceSnapshotService(memory_repo=memory_repo)


@pytest.fixture
def outcome_service(memory_repo):
    return RemediationOutcomeService(memory_repo=memory_repo)


@pytest.fixture
def learning_service(memory_repo):
    return PostIncidentLearningService(memory_repo=memory_repo)


def _make_sample_incident(tenant_id: str, incident_id: str | None = None) -> Incident:
    now = datetime.now(timezone.utc)
    return Incident(
        incident_id=incident_id or str(uuid4()),
        tenant_id=tenant_id,
        status=IncidentStatus.INVESTIGATING,
        severity=EventSeverity.CRITICAL,
        title="High error rate in payment-service",
        summary="Payment gateway returning 500s",
        started_at=now,
        last_observed_at=now,
        service="payment-service",
        workload="payment-api",
        environment="production",
        cluster_id="cluster-prod-01",
        namespace="payments",
        affected_resources=["deployment/payment-api"],
        event_ids=["evt-101", "evt-102"],
        evidence=[
            IncidentEvidence(
                event_id="evt-101",
                event_type=OperationalEventType.ALERT,
                severity=EventSeverity.CRITICAL,
                source="prometheus",
                timestamp=now,
                message="PaymentHttp5xxRateExceeded",
                service="payment-service",
                role="trigger",
            ),
            IncidentEvidence(
                event_id="evt-102",
                event_type=OperationalEventType.KUBERNETES_EVENT,
                severity=EventSeverity.ERROR,
                source="kubernetes",
                timestamp=now,
                message="Pod payment-api-abc crashed OOMKilled",
                service="payment-service",
                role="supporting",
            ),
        ],
        relationships=[],
        dedup_key=f"dedup-{uuid4().hex[:8]}",
    )


# ---------------------------------------------------------------------------
# 1. Incident Lifecycle Tests
# ---------------------------------------------------------------------------

def test_incident_lifecycle_extended_statuses():
    """Verify all extended M4 Phase 2 incident statuses are available and valid."""
    statuses = [
        IncidentStatus.OPEN,
        IncidentStatus.INVESTIGATING,
        IncidentStatus.ROOT_CAUSE_IDENTIFIED,
        IncidentStatus.REMEDIATION_PROPOSED,
        IncidentStatus.AWAITING_APPROVAL,
        IncidentStatus.REMEDIATING,
        IncidentStatus.VERIFYING,
        IncidentStatus.OBSERVING_RECOVERY,
        IncidentStatus.RESOLVED,
        IncidentStatus.ESCALATED,
        IncidentStatus.FAILED,
    ]
    for s in statuses:
        assert isinstance(s.value, str)
        assert len(s.value) > 0


# ---------------------------------------------------------------------------
# 2. Timeline Tests & Secret Scrubbing
# ---------------------------------------------------------------------------

def test_timeline_recording_and_ordering(timeline_service):
    from jarvis.correlation.repository import PostgresIncidentRepository
    tenant = f"tenant-{uuid4().hex[:8]}"
    inc = _make_sample_incident(tenant_id=tenant)
    PostgresIncidentRepository().save(inc)
    inc_id = inc.incident_id

    # Record multiple chronological events
    timeline_service.record_event(
        tenant_id=tenant,
        incident_id=inc_id,
        event_type=IncidentTimelineEventType.INCIDENT_CREATED,
        source="correlation_engine",
        payload={"trigger": "PaymentHttp5xxRateExceeded"},
    )
    timeline_service.record_event(
        tenant_id=tenant,
        incident_id=inc_id,
        event_type=IncidentTimelineEventType.RCA_STARTED,
        source="rca_service",
        payload={"model": "gpt-4o"},
    )
    timeline_service.record_event(
        tenant_id=tenant,
        incident_id=inc_id,
        event_type=IncidentTimelineEventType.ROOT_CAUSE_IDENTIFIED,
        source="rca_service",
        payload={"category": "resource_exhaustion"},
    )

    events = timeline_service.get_timeline(tenant_id=tenant, incident_id=inc_id)
    assert len(events) == 3
    assert events[0].event_type == IncidentTimelineEventType.INCIDENT_CREATED
    assert events[1].event_type == IncidentTimelineEventType.RCA_STARTED
    assert events[2].event_type == IncidentTimelineEventType.ROOT_CAUSE_IDENTIFIED


def test_timeline_secret_scrubbing(timeline_service):
    from jarvis.correlation.repository import PostgresIncidentRepository
    tenant = f"tenant-{uuid4().hex[:8]}"
    inc = _make_sample_incident(tenant_id=tenant)
    PostgresIncidentRepository().save(inc)
    inc_id = inc.incident_id

    sensitive_payload = {
        "api_key": "sk-secret-1234567890abcdef",
        "nested": {
            "password": "super-secret-password",
            "token": "bearer eyJhbGciOi...",
            "safe_field": "public_cluster_name",
        },
        "raw_header": "Authorization: Bearer my-top-secret-token",
    }

    timeline_service.record_event(
        tenant_id=tenant,
        incident_id=inc_id,
        event_type=IncidentTimelineEventType.EXECUTION_STARTED,
        source="execution_controller",
        payload=sensitive_payload,
    )

    events = timeline_service.get_timeline(tenant_id=tenant, incident_id=inc_id)
    assert len(events) == 1
    p = events[0].payload
    assert p["api_key"] == "[REDACTED]"
    assert p["nested"]["password"] == "[REDACTED]"
    assert p["nested"]["token"] == "[REDACTED]"
    assert p["nested"]["safe_field"] == "public_cluster_name"
    assert "super-secret-password" not in str(p)


def test_standalone_scrub_credentials():
    data = {
        "db_password": "secret",
        "auth_token": "token123",
        "client_secret": "xyz",
        "safe_int": 42,
        "items": [{"api_key": "key1"}, {"name": "alice"}],
    }
    scrubbed = scrub_credentials(data)
    assert scrubbed["db_password"] == "[REDACTED]"
    assert scrubbed["auth_token"] == "[REDACTED]"
    assert scrubbed["client_secret"] == "[REDACTED]"
    assert scrubbed["safe_int"] == 42
    assert scrubbed["items"][0]["api_key"] == "[REDACTED]"
    assert scrubbed["items"][1]["name"] == "alice"


# ---------------------------------------------------------------------------
# 3. Evidence Snapshot Tests
# ---------------------------------------------------------------------------

def test_evidence_snapshot_creation(evidence_service):
    from jarvis.correlation.repository import PostgresIncidentRepository
    tenant = f"tenant-{uuid4().hex[:8]}"
    inc = _make_sample_incident(tenant_id=tenant)
    PostgresIncidentRepository().save(inc)

    snapshot = evidence_service.capture_snapshot(inc)
    assert snapshot is not None
    assert snapshot.tenant_id == tenant
    assert snapshot.incident_id == inc.incident_id
    assert snapshot.item_count == 2
    assert len(snapshot.fingerprint) == 64  # SHA-256 hex length
    assert len(snapshot.evidence_items) == 2

    # Fetch snapshot back
    retrieved = evidence_service.get_snapshot(tenant_id=tenant, incident_id=inc.incident_id)
    assert retrieved is not None
    assert retrieved.fingerprint == snapshot.fingerprint
    assert retrieved.item_count == 2
    assert retrieved.evidence_items[0].summary != ""


# ---------------------------------------------------------------------------
# 4. Deterministic Incident Signature & Fingerprint Tests
# ---------------------------------------------------------------------------

def test_compute_incident_signature_determinism():
    sig1, _ = compute_incident_signature(
        tenant_id="tenant-alpha",
        environment="production",
        service="checkout",
        workload="checkout-api",
        namespace="commerce",
        fault_category="resource_exhaustion",
        symptoms=["KubePodCrashLooping", "Http5xxSpike"],
    )
    # Identical inputs, different symptom ordering
    sig2, _ = compute_incident_signature(
        tenant_id="tenant-alpha",
        environment="production",
        service="checkout",
        workload="checkout-api",
        namespace="commerce",
        fault_category="resource_exhaustion",
        symptoms=["Http5xxSpike", "KubePodCrashLooping"],
    )
    assert sig1 == sig2
    assert len(sig1) == 64

    # Different workload produces different signature
    sig3, _ = compute_incident_signature(
        tenant_id="tenant-alpha",
        environment="production",
        service="checkout",
        workload="checkout-worker",
        namespace="commerce",
        fault_category="resource_exhaustion",
        symptoms=["Http5xxSpike", "KubePodCrashLooping"],
    )
    assert sig1 != sig3


# ---------------------------------------------------------------------------
# 5. Remediation Outcome Recording Tests
# ---------------------------------------------------------------------------

def test_remediation_outcome_lifecycle(outcome_service):
    from jarvis.correlation.repository import PostgresIncidentRepository
    tenant = f"tenant-{uuid4().hex[:8]}"
    inc = _make_sample_incident(tenant_id=tenant)
    PostgresIncidentRepository().save(inc)
    inc_id = inc.incident_id
    prop_id = f"prop-{uuid4().hex[:8]}"

    # 1. Proposal created
    rec = outcome_service.create_proposal_record(
        tenant_id=tenant,
        incident_id=inc_id,
        proposal_id=prop_id,
        action_type="restart_deployment",
        target_service="payment-service",
        target_workload="payment-api",
        target_environment="production",
        target_namespace="payments",
    )
    assert rec.final_outcome == "PROPOSED"

    # 2. Risk & Policy evaluation
    rec = outcome_service.record_risk_and_policy(
        tenant_id=tenant,
        proposal_id=prop_id,
        risk_level="MEDIUM",
        policy_status="ALLOWED_WITH_APPROVAL",
        requires_approval=True,
    )
    assert rec.risk_level == "MEDIUM"
    assert rec.requires_approval is True

    # 3. Approval granted
    rec = outcome_service.record_approval_decision(
        tenant_id=tenant,
        proposal_id=prop_id,
        approval_status="APPROVED",
    )
    assert rec.approval_status == "APPROVED"

    # 4. Simulation passed
    rec = outcome_service.record_simulation_result(
        tenant_id=tenant,
        proposal_id=prop_id,
        simulation_passed=True,
    )
    assert rec.simulation_passed is True

    # 5. Execution succeeded
    rec = outcome_service.record_execution_result(
        tenant_id=tenant,
        proposal_id=prop_id,
        execution_status="SUCCEEDED",
        task_id="task-123",
    )
    assert rec.final_outcome == "EXECUTED"
    assert rec.task_id == "task-123"

    # 6. Verification healthy
    rec = outcome_service.record_verification_result(
        tenant_id=tenant,
        proposal_id=prop_id,
        verification_status="verified_healthy",
        rollback_occurred=False,
        recovery_duration_seconds=18.5,
    )
    assert rec.final_outcome == "SUCCEEDED"
    assert rec.recovery_duration_seconds == 18.5


# ---------------------------------------------------------------------------
# 6. Post-Incident Learning & Structured Similarity Matching Tests
# ---------------------------------------------------------------------------

def test_learning_record_finalization_and_similarity(learning_service, outcome_service):
    from jarvis.correlation.repository import PostgresIncidentRepository
    tenant = f"tenant-{uuid4().hex[:8]}"
    inc1 = _make_sample_incident(tenant_id=tenant)
    PostgresIncidentRepository().save(inc1)

    # Record outcome for inc1
    outcome_service.create_proposal_record(
        tenant_id=tenant,
        incident_id=inc1.incident_id,
        proposal_id="prop-1",
        action_type="restart_deployment",
        target_service="payment-service",
        target_workload="payment-api",
    )
    outcome_service.record_verification_result(
        tenant_id=tenant,
        proposal_id="prop-1",
        verification_status="healthy",
        recovery_duration_seconds=12.0,
    )

    # Finalize learning record for inc1
    lr1 = learning_service.finalize_incident_learning(
        incident=inc1,
        root_cause_summary="Memory leak in worker pool leading to OOMKilled",
        fault_category="resource_exhaustion",
        lessons_learned=["Tune JVM heap limits to 75% of container RAM"],
        prevention_recommendations=["Add heap usage prometheus alert at 80% threshold"],
        recovery_duration_seconds=12.0,
    )
    assert lr1.incident_id == inc1.incident_id
    assert lr1.is_recurrence is False
    assert lr1.recurrence_count == 0
    assert len(lr1.successful_remediations) == 1
    assert lr1.final_remediation_outcome == "SUCCEEDED"

    # Find similar incidents for a new incoming incident with same service & workload
    matches = learning_service.find_similar_incidents(
        tenant_id=tenant,
        environment="production",
        service="payment-service",
        workload="payment-api",
        fault_category="resource_exhaustion",
        symptoms=["PaymentHttp5xxRateExceeded"],
        current_incident_id="inc-new-2",
    )
    assert len(matches) == 1
    m = matches[0]
    assert m.incident_id == inc1.incident_id
    assert m.similarity_score >= 0.7
    assert len(m.reasons) >= 2
    assert m.successful_action == "restart_deployment"
    assert m.root_cause_summary == "Memory leak in worker pool leading to OOMKilled"

    # Finalize a recurrence incident with same signature
    inc2 = _make_sample_incident(tenant_id=tenant)
    PostgresIncidentRepository().save(inc2)
    lr2 = learning_service.finalize_incident_learning(
        incident=inc2,
        root_cause_summary="Memory leak in worker pool leading to OOMKilled again",
        fault_category="resource_exhaustion",
        lessons_learned=["Recurring OOMKilled bug requires patch release"],
        recovery_duration_seconds=15.0,
    )
    assert lr2.is_recurrence is True
    assert lr2.recurrence_count >= 1


# ---------------------------------------------------------------------------
# 7. Operator Feedback Tests
# ---------------------------------------------------------------------------

def test_operator_feedback_auditable(learning_service):
    from jarvis.correlation.repository import PostgresIncidentRepository
    tenant = f"tenant-{uuid4().hex[:8]}"
    inc = _make_sample_incident(tenant_id=tenant)
    PostgresIncidentRepository().save(inc)

    # First finalize learning record
    learning_service.finalize_incident_learning(
        incident=inc,
        root_cause_summary="Hypothesized network partition",
        fault_category="network",
    )

    # Operator confirms root cause and adds lesson
    fb = learning_service.record_operator_feedback(
        tenant_id=tenant,
        incident_id=inc.incident_id,
        user_id="operator-alice",
        feedback_type="root_cause_confirmed",
        root_cause_accurate=True,
        remediation_effective=True,
        lesson="Ensure CNI MTU matches underlying VPC network MTU",
        comments="Confirmed by inspecting flannel config maps",
    )
    assert fb.feedback_id is not None
    assert fb.tenant_id == tenant
    assert fb.incident_id == inc.incident_id
    assert fb.root_cause_accurate is True
    assert fb.lesson == "Ensure CNI MTU matches underlying VPC network MTU"

    # Verify lesson appended to learning record
    updated_learning = learning_service.get_learning_record(tenant_id=tenant, incident_id=inc.incident_id)
    assert "Ensure CNI MTU matches underlying VPC network MTU" in updated_learning.lessons_learned

    # Verify feedback list
    fb_list = learning_service.list_operator_feedback(tenant_id=tenant, incident_id=inc.incident_id)
    assert len(fb_list) == 1
    assert fb_list[0].user_id == "operator-alice"


# ---------------------------------------------------------------------------
# 8. Historical vs Current Evidence Separation in Prompts
# ---------------------------------------------------------------------------

def test_historical_advisory_partitioning_in_prompts():
    tenant = "tenant-1"
    inc = _make_sample_incident(tenant_id=tenant)

    advisory_dict = {
        "tenant_id": tenant,
        "is_recurrence": True,
        "historical_incident_count": 1,
        "matches": [
            {
                "incident_id": "hist-inc-100",
                "similarity_score": 0.95,
                "reasons": [{"dimension": "workload", "description": "Same workload", "weight": 0.4}],
                "root_cause_summary": "Known deadlock under high concurrency",
                "successful_action": "restart_deployment",
                "outcome": "SUCCEEDED",
            }
        ],
    }

    ctx = RCAContext.from_incident(
        incident=inc,
        historical_advisory=advisory_dict,
    )

    prompt = build_rca_prompt(ctx)

    # Verify clear advisory labeling and boundaries
    assert "<HISTORICAL_ADVISORY_CONTEXT>" in prompt
    assert "</HISTORICAL_ADVISORY_CONTEXT>" in prompt
    assert "ADVISORY ONLY" in prompt
    assert "DO NOT treat historical root causes or remediations as authoritative" in prompt
    assert "hist-inc-100" in prompt
    assert "Known deadlock under high concurrency" in prompt
