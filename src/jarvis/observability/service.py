"""
Observability Ingress and Operational Event Management Service.

Centralized coordinator for ingesting, normalizing, deduplicating, and querying
operational events for DevOps Jarvis Milestone 2 (M2).
"""

from datetime import datetime
import logging
from typing import Any

from jarvis.domain.observability import OperationalEvent
from jarvis.observability.adapters.alertmanager import AlertmanagerAdapter
from jarvis.observability.adapters.base import BaseSourceAdapter
from jarvis.observability.adapters.kubernetes import KubernetesEventAdapter
from jarvis.observability.adapters.log import LogEventAdapter
from jarvis.observability.adapters.metric import MetricAnomalyAdapter
from jarvis.observability.normalizer import EventNormalizer
from jarvis.observability.repository import PostgresOperationalEventRepository

logger = logging.getLogger("jarvis.observability.service")


class ObservabilityService:
    """Service boundary for operational event ingress, normalization, and querying."""

    def __init__(
        self,
        repository: PostgresOperationalEventRepository | None = None,
        adapters: dict[str, BaseSourceAdapter] | None = None,
    ) -> None:
        self.repository = repository or PostgresOperationalEventRepository()
        self.adapters: dict[str, BaseSourceAdapter] = adapters or {
            "kubernetes": KubernetesEventAdapter(),
            "alertmanager": AlertmanagerAdapter(),
            "log": LogEventAdapter(),
            "metric": MetricAnomalyAdapter(),
        }

    def register_adapter(self, adapter: BaseSourceAdapter) -> None:
        """Register a new source adapter."""
        self.adapters[adapter.source_name] = adapter

    def ingest_event(
        self,
        event: OperationalEvent,
        *,
        tenant_id: str,
    ) -> tuple[OperationalEvent, bool]:
        """
        Ingest an already-structured OperationalEvent.

        Enforces tenant isolation by overriding with the caller's authenticated tenant_id,
        sanitizes sensitive data, calculates deterministic fingerprint, and persists.
        Returns (event, created).
        """
        normalized = EventNormalizer.normalize_event(
            event,
            authoritative_tenant_id=tenant_id,
        )
        return self.repository.save(normalized)

    def ingest_raw(
        self,
        source: str,
        raw_payload: dict[str, Any],
        *,
        tenant_id: str,
        environment: str = "production",
        cluster_id: str = "minikube",
    ) -> tuple[OperationalEvent, bool]:
        """
        Ingest a raw telemetry payload through a registered source adapter.

        Returns (event, created).
        """
        adapter = self.adapters.get(source.lower())
        if not adapter:
            valid_sources = list(self.adapters.keys())
            raise ValueError(
                f"Unknown telemetry source: '{source}'. Registered sources: {valid_sources}"
            )

        event = adapter.normalize(
            raw_payload,
            tenant_id=tenant_id,
            environment=environment,
            cluster_id=cluster_id,
        )

        return self.ingest_event(event, tenant_id=tenant_id)

    def get_event(self, event_id: str, *, tenant_id: str) -> OperationalEvent | None:
        """Retrieve a single operational event scoped strictly to the tenant."""
        return self.repository.get_by_id(event_id, tenant_id=tenant_id)

    def query_events(
        self,
        tenant_id: str,
        *,
        time_from: datetime | None = None,
        time_to: datetime | None = None,
        event_type: str | None = None,
        severity: str | None = None,
        service: str | None = None,
        workload: str | None = None,
        namespace: str | None = None,
        correlation_id: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[list[OperationalEvent], int]:
        """Query operational events scoped strictly to tenant with filtering and pagination."""
        return self.repository.query(
            tenant_id=tenant_id,
            time_from=time_from,
            time_to=time_to,
            event_type=event_type,
            severity=severity,
            service=service,
            workload=workload,
            namespace=namespace,
            correlation_id=correlation_id,
            limit=limit,
            offset=offset,
        )

    def collect_kubernetes_events(
        self,
        *,
        tenant_id: str,
        namespaces: list[str] | None = None,
        environment: str = "production",
        cluster_id: str = "minikube",
    ) -> list[tuple[OperationalEvent, bool]]:
        """
        Sample live events from Kubernetes / Minikube for allowed tenant namespaces.

        Converts CoreV1Events into normalized OperationalEvents and persists them.
        """
        allowed = ("development", "staging", "jarvis-test", "default")
        target_namespaces = [ns for ns in (namespaces or allowed) if ns in allowed]

        results: list[tuple[OperationalEvent, bool]] = []
        try:
            from kubernetes import client as k8s_client
            api = k8s_client.CoreV1Api()
            adapter = self.adapters.get("kubernetes")
            if not adapter:
                return []

            for ns in target_namespaces:
                try:
                    events_res = api.list_namespaced_event(ns)
                    for k8s_evt in events_res.items:
                        # Extract dictionary representation from kubernetes model
                        raw = {
                            "metadata": {
                                "name": k8s_evt.metadata.name if k8s_evt.metadata else "",
                                "namespace": k8s_evt.metadata.namespace if k8s_evt.metadata else ns,
                                "uid": k8s_evt.metadata.uid if k8s_evt.metadata else "",
                                "creationTimestamp": (
                                    k8s_evt.metadata.creation_timestamp.isoformat()
                                    if k8s_evt.metadata and k8s_evt.metadata.creation_timestamp
                                    else None
                                ),
                            },
                            "reason": k8s_evt.reason,
                            "message": k8s_evt.message,
                            "type": k8s_evt.type,
                            "count": k8s_evt.count,
                            "involvedObject": {
                                "kind": k8s_evt.involved_object.kind if k8s_evt.involved_object else "",
                                "name": k8s_evt.involved_object.name if k8s_evt.involved_object else "",
                                "namespace": k8s_evt.involved_object.namespace if k8s_evt.involved_object else ns,
                            },
                            "source": {
                                "component": k8s_evt.source.component if k8s_evt.source else "k8s",
                            },
                        }
                        evt, created = self.ingest_raw(
                            source="kubernetes",
                            raw_payload=raw,
                            tenant_id=tenant_id,
                            environment=environment,
                            cluster_id=cluster_id,
                        )
                        results.append((evt, created))
                except Exception as ns_err:
                    logger.warning("Failed to collect events in namespace %s: %s", ns, ns_err)
        except Exception as k8s_err:
            logger.warning("Kubernetes event collection unavailable: %s", k8s_err)

        return results
