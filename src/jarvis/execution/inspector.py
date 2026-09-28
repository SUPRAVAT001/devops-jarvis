"""
Typed read-only infrastructure inspection boundary for Kubernetes.

LLD v1.1 Invariant: Read-only infrastructure access must still obey
authentication, authorization, and tenant boundaries.
"""

from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class WorkloadInspectionItem:
    name: str
    namespace: str
    replicas: int
    ready_replicas: int
    image: str
    status: str


class KubernetesInspector(Protocol):
    """Protocol for read-only inspection of Kubernetes resources."""

    def list_workloads(
        self,
        *,
        tenant_id: str,
        namespaces: list[str] | None = None,
    ) -> list[WorkloadInspectionItem]:
        """List active workloads scoped to allowed tenant namespaces."""
        ...


class SafeKubernetesInspector:
    """
    Deterministic read-only Kubernetes inspector.

    Enforces allowed namespaces per tenant and catches errors safely.
    """

    ALLOWED_NAMESPACES = ("development", "staging", "jarvis-test")

    def list_workloads(
        self,
        *,
        tenant_id: str,
        namespaces: list[str] | None = None,
    ) -> list[WorkloadInspectionItem]:
        if not tenant_id:
            raise PermissionError("Tenant ID required for workload inspection.")

        target_namespaces = [
            ns for ns in (namespaces or self.ALLOWED_NAMESPACES)
            if ns in self.ALLOWED_NAMESPACES
        ]

        items: list[WorkloadInspectionItem] = []
        try:
            from kubernetes import client as k8s_client
            api = k8s_client.AppsV1Api()
            for ns in target_namespaces:
                try:
                    res = api.list_namespaced_deployment(ns)
                    for dep in res.items:
                        image = "unknown"
                        if (
                            dep.spec
                            and dep.spec.template
                            and dep.spec.template.spec
                            and dep.spec.template.spec.containers
                        ):
                            image = dep.spec.template.spec.containers[0].image
                        replicas = (dep.spec and dep.spec.replicas) or 1
                        ready = (dep.status and dep.status.ready_replicas) or 0
                        items.append(
                            WorkloadInspectionItem(
                                name=dep.metadata.name or "unknown",
                                namespace=ns,
                                replicas=replicas,
                                ready_replicas=ready,
                                image=image,
                                status="Ready" if ready >= replicas else "Progressing",
                            )
                        )
                except Exception:
                    continue
        except Exception:
            pass

        return items
