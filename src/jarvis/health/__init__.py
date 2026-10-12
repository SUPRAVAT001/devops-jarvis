"""
M4 Phase 3 — Health Intelligence Package.

Provides deterministic health scoring, drift detection, resource pressure
analysis, and capacity headroom metrics for Kubernetes workloads.

Public API:
    HealthIntelligenceService  — main service for running health scans
    HealthIntelligenceRepository — PostgreSQL persistence
    WorkloadHealthScorer — pure deterministic health scoring
    DriftDetector — pure deterministic drift detection
"""

from jarvis.health.service import HealthIntelligenceService, WorkloadSnapshot, NodeSnapshot
from jarvis.health.repository import HealthIntelligenceRepository
from jarvis.health.scorer import WorkloadHealthScorer
from jarvis.health.drift import DriftDetector
from jarvis.health.headroom import classify_headroom
from jarvis.health.trends import TrendDetector, AnomalyDetector
from jarvis.health.prioritizer import HealthFindingPrioritizer
from jarvis.health.memory_advisory import HistoricalMemoryAdvisoryService

__all__ = [
    "HealthIntelligenceService",
    "HealthIntelligenceRepository",
    "WorkloadHealthScorer",
    "DriftDetector",
    "WorkloadSnapshot",
    "NodeSnapshot",
    "classify_headroom",
    "TrendDetector",
    "AnomalyDetector",
    "HealthFindingPrioritizer",
    "HistoricalMemoryAdvisoryService",
]
