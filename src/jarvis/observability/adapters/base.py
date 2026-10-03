"""
Base Source Adapter Protocol for Telemetry Ingress.

Translates vendor-specific or raw telemetry formats into normalized OperationalEvent instances.
"""

from abc import ABC, abstractmethod
from typing import Any

from jarvis.domain.observability import OperationalEvent


class BaseSourceAdapter(ABC):
    """Abstract base class for all operational telemetry source adapters."""

    @property
    @abstractmethod
    def source_name(self) -> str:
        """Name of the telemetry source (e.g. 'kubernetes', 'alertmanager', 'loki')."""
        ...

    @abstractmethod
    def normalize(
        self,
        raw_payload: dict[str, Any],
        *,
        tenant_id: str,
        environment: str = "production",
        cluster_id: str = "minikube",
    ) -> OperationalEvent:
        """
        Normalize a raw source-specific telemetry record into a typed OperationalEvent.

        Raises ValueError if required fields are missing or malformed.
        """
        ...
