"""
Structured Observability Event Models for DevOps Jarvis.

Every infrastructure event and task transition produces a typed,
structured record suitable for logging, metrics, traces, and audit.
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4


@dataclass(frozen=True)
class ObservabilityEvent:
    event_id: str = field(default_factory=lambda: str(uuid4()))
    event_type: str = "generic"
    task_id: str = ""
    tenant_id: str = ""
    correlation_id: str = ""
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    payload: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "event_type": self.event_type,
            "task_id": self.task_id,
            "tenant_id": self.tenant_id,
            "correlation_id": self.correlation_id,
            "timestamp": self.timestamp.isoformat(),
            "payload": self.payload,
        }
