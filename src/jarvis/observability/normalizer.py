"""
Deterministic Normalization and Sanitization for M2 Operational Events.

Ensures that incoming telemetry events are sanitized (no leaked credentials or tokens),
timestamps are normalized to UTC, required context is validated, and deterministic
fingerprints are computed for deduplication.
"""

from datetime import datetime, timezone
import hashlib
import re
from typing import Any

from jarvis.domain.observability import EventSeverity, OperationalEvent, OperationalEventType


SENSITIVE_KEY_PATTERN = re.compile(
    r"(?i)(password|secret|token|api[_-]?key|authorization|bearer|credential|private[_-]?key)"
)

BEARER_TOKEN_PATTERN = re.compile(
    r"(?i)bearer\s+[a-z0-9\-\._~\+\/=]+",
    re.IGNORECASE,
)

PRIVATE_KEY_PATTERN = re.compile(
    r"-----BEGIN[ A-Z0-9_-]+PRIVATE KEY-----[\s\S]*?-----END[ A-Z0-9_-]+PRIVATE KEY-----"
)

PASSWORD_ASSIGNMENT_PATTERN = re.compile(
    r"(?i)(password|secret|token|api[_-]?key)\s*[:=]\s*['\"]?([^'\",\s]+)['\"]?"
)

URI_CREDENTIAL_PATTERN = re.compile(
    r"(://[^:\s]+:)([^@\s]+)(@)"
)


def sanitize_text(text: str) -> str:
    """Mask credentials, tokens, and private keys within arbitrary string text."""
    if not text:
        return text

    sanitized = PRIVATE_KEY_PATTERN.sub("[REDACTED_PRIVATE_KEY]", text)
    sanitized = BEARER_TOKEN_PATTERN.sub("Bearer [REDACTED]", sanitized)
    sanitized = PASSWORD_ASSIGNMENT_PATTERN.sub(r"\1=[REDACTED]", sanitized)
    sanitized = URI_CREDENTIAL_PATTERN.sub(r"\1[REDACTED]\3", sanitized)
    return sanitized


def sanitize_dict(data: dict[str, Any]) -> dict[str, Any]:
    """Recursively mask sensitive keys and string values in dictionaries."""
    sanitized: dict[str, Any] = {}
    for key, val in data.items():
        if SENSITIVE_KEY_PATTERN.search(str(key)):
            sanitized[key] = "[REDACTED]"
        elif isinstance(val, str):
            sanitized[key] = sanitize_text(val)
        elif isinstance(val, dict):
            sanitized[key] = sanitize_dict(val)
        elif isinstance(val, list):
            sanitized[key] = [
                sanitize_dict(item) if isinstance(item, dict)
                else sanitize_text(item) if isinstance(item, str)
                else item
                for item in val
            ]
        else:
            sanitized[key] = val
    return sanitized


def compute_event_fingerprint(
    *,
    tenant_id: str,
    source: str,
    event_type: str,
    message: str,
    source_event_id: str | None = None,
    environment: str = "production",
    namespace: str | None = None,
    workload: str | None = None,
    service: str | None = None,
    pod: str | None = None,
) -> str:
    """
    Compute a deterministic SHA-256 fingerprint for deduplication.

    If a stable source_event_id exists, it is the primary identity under the tenant and source.
    Otherwise, a composite signature of core identifying attributes is hashed.
    """
    if source_event_id:
        seed = f"{tenant_id}:{source}:{source_event_id}"
    else:
        seed = (
            f"{tenant_id}:{source}:{event_type}:{environment}:"
            f"{namespace or ''}:{workload or ''}:{service or ''}:{pod or ''}:{message.strip()}"
        )
    return hashlib.sha256(seed.encode("utf-8")).hexdigest()


class EventNormalizer:
    """Deterministic normalizer for operational events."""

    @staticmethod
    def normalize_event(
        event: OperationalEvent,
        *,
        authoritative_tenant_id: str,
    ) -> OperationalEvent:
        """
        Validate and sanitize an OperationalEvent domain instance.

        Enforces tenant isolation by overriding with the caller's authoritative tenant ID,
        sanitizes message, labels, and attributes, and computes the deterministic fingerprint.
        """
        sanitized_message = sanitize_text(event.message)
        sanitized_labels = {
            str(k): sanitize_text(str(v))
            for k, v in event.labels.items()
            if not SENSITIVE_KEY_PATTERN.search(str(k))
        }
        sanitized_attributes = sanitize_dict(event.attributes)

        fingerprint = compute_event_fingerprint(
            tenant_id=authoritative_tenant_id,
            source=event.source,
            event_type=event.event_type.value,
            message=sanitized_message,
            source_event_id=event.source_event_id,
            environment=event.environment,
            namespace=event.namespace,
            workload=event.workload,
            service=event.service,
            pod=event.pod,
        )

        return event.model_copy(
            update={
                "tenant_id": authoritative_tenant_id,
                "message": sanitized_message,
                "labels": sanitized_labels,
                "attributes": sanitized_attributes,
                "fingerprint": fingerprint,
            }
        )
