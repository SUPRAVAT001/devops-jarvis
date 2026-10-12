"""
Incident Evidence Snapshot Service for DevOps Jarvis (M4 Phase 2).

Preserves durable references, normalized summaries, and fingerprints of the evidence
that materially informed an incident's diagnosis without duplicating huge raw telemetry blobs.
"""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import logging
from typing import Any
from uuid import uuid4

from jarvis.domain.incident import Incident, IncidentEvidence
from jarvis.domain.memory import (
    EvidenceSnapshotItem,
    IncidentEvidenceSnapshot,
)
from jarvis.memory.repository import PostgresIncidentMemoryRepository

logger = logging.getLogger(__name__)


def compute_evidence_fingerprint(items: list[EvidenceSnapshotItem]) -> str:
    """Computes a deterministic hash over the sorted evidence items."""
    sorted_sigs = sorted(f"{item.event_id}:{item.event_type}:{item.source}:{item.summary[:64]}" for item in items)
    canonical = "|".join(sorted_sigs)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class EvidenceSnapshotService:
    """
    Manages lightweight, summarized evidence snapshots for incidents.
    """

    def __init__(
        self,
        repo: PostgresIncidentMemoryRepository | None = None,
        memory_repo: PostgresIncidentMemoryRepository | None = None,
    ) -> None:
        self._repo = repo or memory_repo or PostgresIncidentMemoryRepository()

    def create_snapshot_from_incident(self, incident: Incident) -> IncidentEvidenceSnapshot:

        """
        Synthesizes and persists a normalized evidence snapshot from an authoritative Incident domain entity.
        """
        items: list[EvidenceSnapshotItem] = []
        for ev in (incident.evidence or []):
            item_summary = (ev.message or "").strip()
            if len(item_summary) > 250:
                item_summary = item_summary[:247] + "..."

            item_fp = hashlib.sha256(
                f"{ev.event_id}:{ev.source}:{item_summary}".encode("utf-8")
            ).hexdigest()[:16]

            items.append(
                EvidenceSnapshotItem(
                    event_id=ev.event_id,
                    event_type=ev.event_type.value if hasattr(ev.event_type, "value") else str(ev.event_type),
                    source=ev.source,
                    timestamp=ev.timestamp.isoformat(),
                    summary=item_summary,
                    relevance_score=1.0,
                    role=ev.role or "supporting",
                    fingerprint=item_fp,
                )
            )

        fp = compute_evidence_fingerprint(items)

        snapshot = IncidentEvidenceSnapshot(
            snapshot_id=str(uuid4()),
            incident_id=incident.incident_id,
            tenant_id=incident.tenant_id,
            fingerprint=fp,
            item_count=len(items),
            evidence_items=items,
            created_at=datetime.now(timezone.utc),
        )

        saved = self._repo.save_evidence_snapshot(snapshot)
        logger.info(
            "EVIDENCE_SNAPSHOT_CREATED: incident=%s tenant=%s items=%d fp=%s",
            incident.incident_id, incident.tenant_id, len(items), fp,
        )
        return saved

    capture_snapshot = create_snapshot_from_incident

    def get_snapshot(self, *, tenant_id: str, incident_id: str) -> IncidentEvidenceSnapshot | None:
        """Retrieve the persisted evidence snapshot for an incident within tenant scope."""
        return self._repo.get_evidence_snapshot(tenant_id=tenant_id, incident_id=incident_id)


_global_evidence_snapshot_service: EvidenceSnapshotService | None = None


def get_evidence_snapshot_service() -> EvidenceSnapshotService:
    global _global_evidence_snapshot_service
    if _global_evidence_snapshot_service is None:
        _global_evidence_snapshot_service = EvidenceSnapshotService()
    return _global_evidence_snapshot_service
