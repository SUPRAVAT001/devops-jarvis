"""
Incident Timeline Service for DevOps Jarvis (M4 Phase 2).

Provides an append-only, structured, tenant-isolated audit timeline of every
critical transition and observation throughout an incident's lifecycle.

SECURITY INVARIANTS:
1. Strict credential & secret scrubbing on all timeline payloads.
2. Timeline is purely observational / audit; it NEVER executes actions.
3. Strict tenant isolation on every read and write.
"""

from __future__ import annotations

from datetime import datetime, timezone
import logging
import re
from typing import Any
from uuid import uuid4

from jarvis.domain.memory import (
    IncidentTimelineEntry,
    IncidentTimelineEventType,
)
from jarvis.memory.repository import PostgresIncidentMemoryRepository

logger = logging.getLogger(__name__)

# Keys that may contain secrets or credentials
SENSITIVE_KEYS = {
    "password",
    "token",
    "access_token",
    "secret",
    "key",
    "api_key",
    "private_key",
    "authorization",
    "credential",
    "credentials",
    "client_secret",
    "jwt",
    "kubeconfig",
}


def scrub_credentials(obj: Any) -> Any:
    """
    Recursively sanitize dictionaries and lists to eliminate credentials,
    JWTs, private keys, and passwords before timeline persistence.
    """
    if isinstance(obj, dict):
        clean = {}
        for k, v in obj.items():
            if str(k).lower() in SENSITIVE_KEYS or any(s in str(k).lower() for s in ("password", "secret", "private_key", "token", "key", "auth", "credential")):
                clean[k] = "[REDACTED]"
            elif isinstance(v, (dict, list)):
                clean[k] = scrub_credentials(v)
            elif isinstance(v, str):
                clean[k] = scrub_credentials(v)
            else:
                clean[k] = v
        return clean
    elif isinstance(obj, list):
        return [scrub_credentials(item) for item in obj]
    elif isinstance(obj, str):
        if obj.startswith("eyJh") or "-----BEGIN" in obj or "Bearer " in obj:
            return "[REDACTED]"
        scrubbed = re.sub(
            r"(?i)\b(password|token|secret|api[_-]?key|auth|credential)\s*([:=])\s*([^\s,;]+)",
            r"\1\2[REDACTED]",
            obj,
        )
        return scrubbed
    return obj


class IncidentTimelineService:
    """
    Orchestrates the structured incident timeline.
    """

    def __init__(
        self,
        repo: PostgresIncidentMemoryRepository | None = None,
        memory_repo: PostgresIncidentMemoryRepository | None = None,
    ) -> None:
        self._repo = repo or memory_repo or PostgresIncidentMemoryRepository()

    def record_event(
        self,
        *,
        tenant_id: str,
        incident_id: str,
        event_type: IncidentTimelineEventType | str,
        source: str = "control_plane",
        payload: dict[str, Any] | None = None,
        correlation_id: str | None = None,
        causation_id: str | None = None,
        task_id: str | None = None,
        proposal_id: str | None = None,
        rca_analysis_id: str | None = None,
        timestamp: datetime | None = None,
    ) -> IncidentTimelineEntry:
        """
        Record a structured timeline event with automatic credential scrubbing.
        """
        if isinstance(event_type, str):
            try:
                et = IncidentTimelineEventType(event_type)
            except ValueError:
                et = IncidentTimelineEventType.STATUS_CHANGED
        else:
            et = event_type

        clean_payload = scrub_credentials(payload or {})

        entry = IncidentTimelineEntry(
            timeline_id=str(uuid4()),
            incident_id=incident_id,
            tenant_id=tenant_id,
            event_type=et,
            source=source,
            timestamp=timestamp or datetime.now(timezone.utc),
            correlation_id=correlation_id,
            causation_id=causation_id,
            task_id=task_id,
            proposal_id=proposal_id,
            rca_analysis_id=rca_analysis_id,
            payload=clean_payload,
            created_at=datetime.now(timezone.utc),
        )

        saved = self._repo.record_timeline_event(entry)
        logger.info(
            "TIMELINE_EVENT: incident=%s tenant=%s type=%s source=%s",
            incident_id, tenant_id, et.value, source,
        )
        return saved

    def get_timeline(
        self,
        *,
        tenant_id: str,
        incident_id: str,
        limit: int = 200,
        ascending: bool = True,
    ) -> list[IncidentTimelineEntry]:
        """Retrieve chronological timeline entries with strict tenant scoping."""
        return self._repo.list_timeline_events(
            tenant_id=tenant_id,
            incident_id=incident_id,
            limit=limit,
            ascending=ascending,
        )


_global_timeline_service: IncidentTimelineService | None = None


def get_timeline_service() -> IncidentTimelineService:
    global _global_timeline_service
    if _global_timeline_service is None:
        _global_timeline_service = IncidentTimelineService()
    return _global_timeline_service
