"""
M4 Phase 3 — Historical Memory Advisory Integration.

Provides strictly advisory historical context for health findings by querying
M4 Phase 2 organizational memory (PostIncidentLearningService / IncidentRepository).

MANDATORY SAFETY BOUNDARIES:
1. Historical memory is strictly ADVISORY.
2. Historical memory CANNOT authorize execution or mutation.
3. Historical memory CANNOT bypass RiskEngine, PolicyEngine, ApprovalEngine, or Simulation.
4. Tenant isolation is strictly enforced.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger("jarvis.health.memory_advisory")


class HistoricalMemoryAdvisoryService:
    """
    Supplies advisory historical pattern context to HealthFindings.

    Queries organizational memory for past incidents involving the same
    workload or similar symptoms.
    """

    def __init__(self, learning_service: Any | None = None) -> None:
        self._learning_service = learning_service

    def _get_learning_service(self):
        if self._learning_service is not None:
            return self._learning_service
        try:
            from jarvis.memory.learning import PostIncidentLearningService
            return PostIncidentLearningService()
        except Exception as e:
            logger.debug("Could not instantiate PostIncidentLearningService: %s", e)
            return None

    def query_advisory_pattern(
        self,
        *,
        tenant_id: str,
        workload_name: str | None = None,
        namespace: str | None = None,
        environment: str = "production",
        symptoms: list[str] | None = None,
        limit: int = 3,
    ) -> dict[str, Any]:
        """
        Search for past incidents with similar workload or symptoms.

        Returns a structured advisory dictionary. If matches are found,
        status is 'POSSIBLE_HISTORICAL_PATTERN'.
        """
        if not workload_name:
            return {
                "status": "NO_HISTORICAL_PATTERN",
                "is_advisory_only": True,
                "matched_incident_count": 0,
                "matched_incidents": [],
                "advisory_disclaimer": (
                    "Historical memory is strictly advisory. It cannot authorize "
                    "or execute mutations, nor bypass safety boundaries."
                ),
            }

        svc = self._get_learning_service()
        if svc is None:
            return {
                "status": "NO_HISTORICAL_PATTERN",
                "is_advisory_only": True,
                "matched_incident_count": 0,
                "matched_incidents": [],
                "advisory_disclaimer": "Historical memory service unavailable (advisory only).",
            }

        try:
            matches = svc.find_similar_incidents(
                tenant_id=tenant_id,
                environment=environment,
                workload=workload_name,
                namespace=namespace,
                symptoms=symptoms or [],
                limit=limit,
            )

            if not matches:
                return {
                    "status": "NO_HISTORICAL_PATTERN",
                    "is_advisory_only": True,
                    "matched_incident_count": 0,
                    "matched_incidents": [],
                    "advisory_disclaimer": (
                        "Historical memory is strictly advisory. It cannot authorize "
                        "or execute mutations, nor bypass safety boundaries."
                    ),
                }

            matched_list = []
            for m in matches:
                matched_list.append(
                    {
                        "incident_id": m.incident_id,
                        "similarity_score": round(m.similarity_score, 4),
                        "root_cause_summary": getattr(m, "root_cause_summary", None) or getattr(getattr(m, "learning_record", None), "root_cause_summary", None),
                        "fault_category": getattr(m, "fault_category", None) or getattr(getattr(m, "learning_record", None), "fault_category", None),
                        "reasons": [r.description for r in m.reasons],
                    }
                )

            logger.info(
                "POSSIBLE_HISTORICAL_PATTERN identified: tenant=%s workload=%s matches=%d",
                tenant_id, workload_name, len(matched_list),
            )

            return {
                "status": "POSSIBLE_HISTORICAL_PATTERN",
                "is_advisory_only": True,
                "matched_incident_count": len(matched_list),
                "matched_incidents": matched_list,
                "advisory_note": (
                    f"Historical memory identified {len(matched_list)} prior incident(s) "
                    f"involving workload '{workload_name}'. Review past resolutions for context."
                ),
                "advisory_disclaimer": (
                    "Historical memory is strictly advisory. It cannot authorize "
                    "or execute mutations, nor bypass safety boundaries."
                ),
            }

        except Exception as exc:
            logger.warning("Error querying historical memory advisory: %s", exc)
            return {
                "status": "NO_HISTORICAL_PATTERN",
                "is_advisory_only": True,
                "matched_incident_count": 0,
                "matched_incidents": [],
                "error": str(exc)[:200],
                "advisory_disclaimer": "Historical memory lookup error (advisory only).",
            }
