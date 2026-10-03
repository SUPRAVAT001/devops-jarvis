"""
Correlation and Incident Synthesis Package for DevOps Jarvis Milestone 2 (M2).
"""

from jarvis.correlation.engine import CorrelatedEventGroup, CorrelationEngine
from jarvis.correlation.repository import PostgresIncidentRepository
from jarvis.correlation.service import CorrelationService
from jarvis.domain.incident import (
    CorrelationReason,
    EvidenceRelationship,
    Incident,
    IncidentEvidence,
    IncidentStatus,
)

__all__ = [
    "Incident",
    "IncidentStatus",
    "IncidentEvidence",
    "EvidenceRelationship",
    "CorrelationReason",
    "CorrelationEngine",
    "CorrelatedEventGroup",
    "CorrelationService",
    "PostgresIncidentRepository",
]
