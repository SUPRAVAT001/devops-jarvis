"""
M4 Phase 1 — Control-Loop Worker Health & Stuck Work Detection.

Provides safe, credential-free health reporting for all active workers
and detects stalled or stuck operations in the durable pipeline.

Security Invariants:
- Never exposes credentials, tokens, or kubeconfig data
- Never exposes sensitive payloads
- Scoped to safe operational metadata
"""

from __future__ import annotations

import logging
import threading
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any

logger = logging.getLogger("jarvis.control_loop.health")


class WorkerState(StrEnum):
    """Lifecycle state of an individual worker."""

    STARTING = "STARTING"
    IDLE = "IDLE"
    PROCESSING = "PROCESSING"
    STOPPING = "STOPPING"
    STOPPED = "STOPPED"


class WorkItemStatus(StrEnum):
    """Diagnostic status for work items in stuck work detection (Capability 13)."""

    PROCESSING = "PROCESSING"
    STALLED = "STALLED"
    RETRYING = "RETRYING"
    DEAD_LETTERED = "DEAD_LETTERED"
    COMPLETED = "COMPLETED"


@dataclass
class WorkerHealthInfo:
    """Safe snapshot of a single worker's operational state (Capability 14)."""

    worker_id: str
    tenant_id: str | None
    started_at: datetime
    last_heartbeat: datetime | None = None
    current_state: WorkerState = WorkerState.STARTING
    events_processed: int = 0
    events_failed: int = 0
    current_event_id: str | None = None
    current_event_type: str | None = None
    current_event_started_at: datetime | None = None
    lease_expires_at: datetime | None = None

    @property
    def current_event_age_seconds(self) -> float | None:
        if self.current_event_started_at is None:
            return None
        now = datetime.now(timezone.utc)
        return round((now - self.current_event_started_at).total_seconds(), 2)

    @property
    def lease_state(self) -> str:
        if self.current_event_id is None:
            return "IDLE"
        if self.lease_expires_at is None:
            return "NO_LEASE"
        now = datetime.now(timezone.utc)
        return "ACTIVE" if self.lease_expires_at > now else "EXPIRED"

    def to_dict(self) -> dict[str, Any]:
        return {
            "worker_id": self.worker_id,
            "tenant_id": self.tenant_id or "ALL",
            "started_at": self.started_at.isoformat(),
            "last_heartbeat": self.last_heartbeat.isoformat() if self.last_heartbeat else None,
            "current_state": self.current_state.value,
            "events_processed": self.events_processed,
            "events_failed": self.events_failed,
            "current_event_id": self.current_event_id,
            "current_event_type": self.current_event_type,
            "current_event_age_seconds": self.current_event_age_seconds,
            "lease_state": self.lease_state,
            "uptime_seconds": int(
                (datetime.now(timezone.utc) - self.started_at).total_seconds()
            ),
        }


class WorkerHealthRegistry:
    """Singleton registry tracking in-process worker health across threads."""

    _instance: "WorkerHealthRegistry | None" = None
    _init_lock = threading.Lock()

    def __new__(cls) -> "WorkerHealthRegistry":
        if cls._instance is None:
            with cls._init_lock:
                if cls._instance is None:
                    inst = super().__new__(cls)
                    inst._init()
                    cls._instance = inst
        return cls._instance

    def _init(self) -> None:
        self._workers: dict[str, WorkerHealthInfo] = {}
        self._lock = threading.Lock()

    def register(self, worker_id: str, tenant_id: str | None = None) -> WorkerHealthInfo:
        with self._lock:
            info = WorkerHealthInfo(
                worker_id=worker_id,
                tenant_id=tenant_id,
                started_at=datetime.now(timezone.utc),
                last_heartbeat=datetime.now(timezone.utc),
                current_state=WorkerState.STARTING,
            )
            self._workers[worker_id] = info
            return info

    def update_state(
        self,
        worker_id: str,
        state: WorkerState,
        *,
        current_event_id: str | None = None,
        current_event_type: str | None = None,
        lease_expires_at: datetime | None = None,
    ) -> None:
        with self._lock:
            info = self._workers.get(worker_id)
            if not info:
                return
            info.current_state = state
            info.last_heartbeat = datetime.now(timezone.utc)
            if state == WorkerState.PROCESSING:
                info.current_event_id = current_event_id
                info.current_event_type = current_event_type
                info.current_event_started_at = datetime.now(timezone.utc)
                info.lease_expires_at = lease_expires_at
            elif state in {WorkerState.IDLE, WorkerState.STOPPED}:
                info.current_event_id = None
                info.current_event_type = None
                info.current_event_started_at = None
                info.lease_expires_at = None

    def record_heartbeat(self, worker_id: str, lease_expires_at: datetime | None = None) -> None:
        with self._lock:
            info = self._workers.get(worker_id)
            if info:
                info.last_heartbeat = datetime.now(timezone.utc)
                if lease_expires_at:
                    info.lease_expires_at = lease_expires_at

    def record_event_finished(self, worker_id: str, *, success: bool) -> None:
        with self._lock:
            info = self._workers.get(worker_id)
            if not info:
                return
            if success:
                info.events_processed += 1
            else:
                info.events_failed += 1
            info.current_event_id = None
            info.current_event_type = None
            info.current_event_started_at = None
            info.lease_expires_at = None
            info.current_state = WorkerState.IDLE

    def unregister(self, worker_id: str) -> None:
        with self._lock:
            if worker_id in self._workers:
                self._workers[worker_id].current_state = WorkerState.STOPPED

    def list_health(self) -> list[dict[str, Any]]:
        with self._lock:
            return [info.to_dict() for info in self._workers.values()]

    @classmethod
    def reset_for_testing(cls) -> None:
        with cls._init_lock:
            if cls._instance is not None:
                cls._instance._init()


# Module singleton
worker_registry = WorkerHealthRegistry()
