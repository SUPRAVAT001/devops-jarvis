"""
Unit tests for deterministic fault pattern detection (M2 Phase 3).
"""

from datetime import datetime, timezone

from jarvis.domain.incident import IncidentEvidence
from jarvis.domain.observability import EventSeverity, OperationalEventType
from jarvis.domain.rca import FaultCategory
from jarvis.rca.patterns import DeterministicPatternDetector


def _make_evidence(message: str, event_id: str = "evt-1") -> IncidentEvidence:
    return IncidentEvidence(
        event_id=event_id,
        event_type=OperationalEventType.LOG,
        severity=EventSeverity.CRITICAL,
        source="loki",
        timestamp=datetime.now(timezone.utc),
        message=message,
        service="payment-service",
        workload="payment-service",
    )


def test_detect_oom_killed():
    detector = DeterministicPatternDetector()
    items = [
        _make_evidence("Container payment-service-xyz terminated with exit code 137 (OOMKilled)", "e1"),
        _make_evidence("kernel: memory cgroup out of memory: Kill process 123", "e2"),
    ]
    signals = detector.detect_all(items)
    assert len(signals) >= 1
    top = signals[0]
    assert top.category == FaultCategory.OOM
    assert top.confidence >= 0.90
    assert "oomkilled" in top.matched_indicators
    assert top.suggested_action == "restart"


def test_detect_database_deadlock():
    detector = DeterministicPatternDetector()
    items = [
        _make_evidence("ERROR: deadlock detected - Process 14 waits for ShareLock on transaction 821", "e1"),
        _make_evidence("Detail: Process 15 waits for ExclusiveLock on tuple; deadlock found when trying to get lock", "e2"),
    ]
    signals = detector.detect_all(items)
    assert len(signals) >= 1
    top = signals[0]
    assert top.category == FaultCategory.DATABASE_DEADLOCK
    assert top.confidence >= 0.85
    assert top.suggested_action == "investigate"


def test_detect_configuration_drift():
    detector = DeterministicPatternDetector()
    items = [
        _make_evidence("Pod payment-service is in CrashLoopBackOff: ConfigMap payment-config not found", "e1"),
    ]
    signals = detector.detect_all(items)
    assert len(signals) >= 1
    top = signals[0]
    assert top.category == FaultCategory.CONFIGURATION_DRIFT
    assert top.confidence >= 0.80
    assert top.suggested_action == "rollback"


def test_detect_network_partition():
    detector = DeterministicPatternDetector()
    items = [
        _make_evidence("dial tcp 10.96.0.12:443: connect: connection timed out", "e1"),
        _make_evidence("upstream connect error or disconnect/reset before headers: 504 Gateway Timeout", "e2"),
    ]
    signals = detector.detect_all(items)
    assert len(signals) >= 1
    top = signals[0]
    assert top.category == FaultCategory.NETWORK_PARTITION
    assert top.confidence >= 0.75
    assert top.suggested_action == "investigate"


def test_detect_disk_pressure():
    detector = DeterministicPatternDetector()
    items = [
        _make_evidence("write /var/log/app.log: no space left on device", "e1"),
    ]
    signals = detector.detect_all(items)
    assert len(signals) >= 1
    top = signals[0]
    assert top.category == FaultCategory.DISK_PRESSURE
    assert top.confidence >= 0.85


def test_detect_application_crash():
    detector = DeterministicPatternDetector()
    items = [
        _make_evidence("panic: runtime error: invalid memory address or nil pointer dereference", "e1"),
    ]
    signals = detector.detect_all(items)
    assert len(signals) >= 1
    top = signals[0]
    assert top.category == FaultCategory.APPLICATION_CRASH
    assert top.confidence >= 0.85


def test_detect_benign_logs_returns_empty():
    detector = DeterministicPatternDetector()
    items = [
        _make_evidence("INFO: Health check OK 200", "e1"),
        _make_evidence("INFO: Processed 150 transactions successfully", "e2"),
    ]
    signals = detector.detect_all(items)
    assert len(signals) == 0
