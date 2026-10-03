"""
Deterministic Fault Pattern Detectors for DevOps Jarvis M2 RCA.

Scans operational telemetry and incident evidence for signature fault patterns
prior to or alongside LLM diagnostic reasoning.

Deterministic signals provide explainable, rule-backed evidence indicators
without executing any infrastructure changes.
"""

from typing import Any
from pydantic import BaseModel, ConfigDict, Field

from jarvis.domain.incident import IncidentEvidence
from jarvis.domain.rca import FaultCategory


class DeterministicSignal(BaseModel):
    """Structured signal emitted when deterministic fault indicators match."""

    model_config = ConfigDict(extra="forbid")

    category: FaultCategory
    confidence: float = Field(..., ge=0.0, le=1.0)
    evidence_event_ids: list[str] = Field(default_factory=list)
    matched_indicators: list[str] = Field(default_factory=list)
    summary: str
    suggested_action: str | None = None


class DeterministicPatternDetector:
    """
    Evaluates evidence against known operational fault signatures:
    - OOM (Out Of Memory, OOMKilled, exit code 137)
    - DATABASE_DEADLOCK (Lock timeouts, serialization failures)
    - CONFIGURATION_DRIFT (Missing configs, invalid settings, CrashLoopBackOff)
    - NETWORK_PARTITION (Timeouts, connection refused, DNS errors)
    - DISK_PRESSURE (No space left on device, DiskPressure)
    - APPLICATION_CRASH (Panics, tracebacks, fatal exceptions)
    """

    # Keyword and regex-like indicators (normalized lowercase)
    OOM_INDICATORS = [
        "oomkilled",
        "out of memory",
        "exit code 137",
        "memory cgroup out of memory",
        "kill process",
        "memory limit exceeded",
        "container killed: oom",
        "evicted due to memorypressure",
    ]

    DEADLOCK_INDICATORS = [
        "deadlock detected",
        "deadlock found when trying to get lock",
        "lock wait timeout exceeded",
        "could not serialize access due to concurrent update",
        "database deadlock",
        "transaction rolled back due to deadlock",
        "pgcode 40p01",  # PostgreSQL deadlock_detected code
    ]

    DRIFT_INDICATORS = [
        "crashloopbackoff",
        "configmap",
        "configmap not found",
        "secret not found",
        "secret",
        "missing required environment variable",
        "configuration error",
        "invalid configuration",
        "schema mismatch",
        "failed to parse config",
        "unknown configuration key",
    ]

    NETWORK_INDICATORS = [
        "connection timed out",
        "i/o timeout",
        "connect: connection refused",
        "no route to host",
        "network unreachable",
        "upstream connect error or disconnect",
        "failed to resolve host",
        "dial tcp: lookup",
        "504 gateway timeout",
        "502 bad gateway",
    ]

    DISK_INDICATORS = [
        "no space left on device",
        "diskpressure",
        "disk full",
        "out of disk space",
        "write error: disk full",
    ]

    CRASH_INDICATORS = [
        "panic: runtime error",
        "fatal error:",
        "sigsegv",
        "segmentation fault",
        "unhandled exception",
        "traceback (most recent call last)",
        "exit code 1",
    ]

    def detect_all(self, evidence_items: list[IncidentEvidence]) -> list[DeterministicSignal]:
        """
        Evaluate all evidence items and return all matching deterministic signals,
        sorted by confidence descending.
        """
        signals: list[DeterministicSignal] = []

        oom_signal = self._detect_oom(evidence_items)
        if oom_signal:
            signals.append(oom_signal)

        deadlock_signal = self._detect_deadlock(evidence_items)
        if deadlock_signal:
            signals.append(deadlock_signal)

        drift_signal = self._detect_drift(evidence_items)
        if drift_signal:
            signals.append(drift_signal)

        network_signal = self._detect_network(evidence_items)
        if network_signal:
            signals.append(network_signal)

        disk_signal = self._detect_disk(evidence_items)
        if disk_signal:
            signals.append(disk_signal)

        crash_signal = self._detect_crash(evidence_items)
        if crash_signal:
            signals.append(crash_signal)

        signals.sort(key=lambda s: s.confidence, reverse=True)
        return signals

    def _matches_any(self, text: str, indicators: list[str]) -> list[str]:
        text_lower = text.lower()
        matched = []
        for ind in indicators:
            if ind in text_lower:
                matched.append(ind)
        return matched

    def _detect_oom(self, items: list[IncidentEvidence]) -> DeterministicSignal | None:
        matched_events: list[str] = []
        matched_indicators: list[str] = []

        for item in items:
            hits = self._matches_any(item.message, self.OOM_INDICATORS)
            if hits:
                matched_events.append(item.event_id)
                matched_indicators.extend(hits)

        if not matched_events:
            return None

        unique_indicators = sorted(set(matched_indicators))
        # High confidence for explicit OOMKilled or exit code 137
        confidence = 0.92 if any(k in unique_indicators for k in ["oomkilled", "exit code 137"]) else 0.82

        return DeterministicSignal(
            category=FaultCategory.OOM,
            confidence=confidence,
            evidence_event_ids=matched_events,
            matched_indicators=unique_indicators,
            summary=f"Detected OOM signature ({', '.join(unique_indicators)}) across {len(matched_events)} event(s).",
            suggested_action="restart",
        )

    def _detect_deadlock(self, items: list[IncidentEvidence]) -> DeterministicSignal | None:
        matched_events: list[str] = []
        matched_indicators: list[str] = []

        for item in items:
            hits = self._matches_any(item.message, self.DEADLOCK_INDICATORS)
            if hits:
                matched_events.append(item.event_id)
                matched_indicators.extend(hits)

        if not matched_events:
            return None

        unique_indicators = sorted(set(matched_indicators))
        confidence = 0.90 if any("deadlock" in k for k in unique_indicators) else 0.80

        return DeterministicSignal(
            category=FaultCategory.DATABASE_DEADLOCK,
            confidence=confidence,
            evidence_event_ids=matched_events,
            matched_indicators=unique_indicators,
            summary=f"Detected database deadlock signature ({', '.join(unique_indicators)}) across {len(matched_events)} event(s).",
            suggested_action="investigate",
        )

    def _detect_drift(self, items: list[IncidentEvidence]) -> DeterministicSignal | None:
        matched_events: list[str] = []
        matched_indicators: list[str] = []

        for item in items:
            hits = self._matches_any(item.message, self.DRIFT_INDICATORS)
            if hits:
                matched_events.append(item.event_id)
                matched_indicators.extend(hits)

        if not matched_events:
            return None

        unique_indicators = sorted(set(matched_indicators))
        confidence = 0.85 if any("config" in k or "secret" in k for k in unique_indicators) else 0.75

        return DeterministicSignal(
            category=FaultCategory.CONFIGURATION_DRIFT,
            confidence=confidence,
            evidence_event_ids=matched_events,
            matched_indicators=unique_indicators,
            summary=f"Detected configuration drift or missing config signature ({', '.join(unique_indicators)}).",
            suggested_action="rollback",
        )

    def _detect_network(self, items: list[IncidentEvidence]) -> DeterministicSignal | None:
        matched_events: list[str] = []
        matched_indicators: list[str] = []

        for item in items:
            hits = self._matches_any(item.message, self.NETWORK_INDICATORS)
            if hits:
                matched_events.append(item.event_id)
                matched_indicators.extend(hits)

        if not matched_events:
            return None

        unique_indicators = sorted(set(matched_indicators))
        confidence = 0.80 if len(matched_events) >= 2 else 0.70

        return DeterministicSignal(
            category=FaultCategory.NETWORK_PARTITION,
            confidence=confidence,
            evidence_event_ids=matched_events,
            matched_indicators=unique_indicators,
            summary=f"Detected network connectivity or timeout failure ({', '.join(unique_indicators)}).",
            suggested_action="investigate",
        )

    def _detect_disk(self, items: list[IncidentEvidence]) -> DeterministicSignal | None:
        matched_events: list[str] = []
        matched_indicators: list[str] = []

        for item in items:
            hits = self._matches_any(item.message, self.DISK_INDICATORS)
            if hits:
                matched_events.append(item.event_id)
                matched_indicators.extend(hits)

        if not matched_events:
            return None

        unique_indicators = sorted(set(matched_indicators))
        confidence = 0.88

        return DeterministicSignal(
            category=FaultCategory.DISK_PRESSURE,
            confidence=confidence,
            evidence_event_ids=matched_events,
            matched_indicators=unique_indicators,
            summary=f"Detected disk pressure / storage exhaustion ({', '.join(unique_indicators)}).",
            suggested_action="investigate",
        )

    def _detect_crash(self, items: list[IncidentEvidence]) -> DeterministicSignal | None:
        matched_events: list[str] = []
        matched_indicators: list[str] = []

        for item in items:
            hits = self._matches_any(item.message, self.CRASH_INDICATORS)
            if hits:
                matched_events.append(item.event_id)
                matched_indicators.extend(hits)

        if not matched_events:
            return None

        unique_indicators = sorted(set(matched_indicators))
        confidence = 0.85

        return DeterministicSignal(
            category=FaultCategory.APPLICATION_CRASH,
            confidence=confidence,
            evidence_event_ids=matched_events,
            matched_indicators=unique_indicators,
            summary=f"Detected unhandled application crash or panic ({', '.join(unique_indicators)}).",
            suggested_action="restart",
        )
