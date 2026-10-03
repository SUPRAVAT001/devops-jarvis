"""Observability foundation for DevOps Jarvis."""

from jarvis.domain.observability import EventSeverity, OperationalEvent, OperationalEventType
from jarvis.observability.events import ObservabilityEvent
from jarvis.observability.logger import get_structured_logger
from jarvis.observability.metrics import MetricsCollector, global_metrics
from jarvis.observability.normalizer import EventNormalizer
from jarvis.observability.repository import PostgresOperationalEventRepository
from jarvis.observability.service import ObservabilityService

__all__ = [
    "ObservabilityEvent",
    "OperationalEvent",
    "OperationalEventType",
    "EventSeverity",
    "EventNormalizer",
    "ObservabilityService",
    "PostgresOperationalEventRepository",
    "get_structured_logger",
    "MetricsCollector",
    "global_metrics",
]
