"""
Root-Cause Analysis (RCA) Engine for DevOps Jarvis Milestone 2 (M2).

Consumes Incident entities, Evidence Graphs, and operational telemetry to produce
explainable, evidence-backed diagnostic hypotheses, root-cause proposals, and
remediation proposals.

BOUNDED AUTONOMY INVARIANT:
RCA IS NOT EXECUTION. RCA NEVER DIRECTLY EXECUTES ACTIONS OR MUTATES CLUSTERS.
"""

from jarvis.domain.rca import (
    DiagnosticHypothesis,
    EvidenceReference,
    FaultCategory,
    RCAAnalysis,
    RemediationProposal,
    RootCauseProposal,
    RootCauseStatus,
)

__all__ = [
    "DiagnosticHypothesis",
    "EvidenceReference",
    "FaultCategory",
    "RCAAnalysis",
    "RemediationProposal",
    "RootCauseProposal",
    "RootCauseStatus",
]
