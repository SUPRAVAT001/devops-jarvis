"""
Credential Boundary and Identity Abstraction for DevOps Jarvis.

Enforces:
1. Credential references are opaque identifiers (e.g. 'kubeconfig:<context>').
2. Raw secret material, private keys, passwords, and bearer tokens are strictly rejected.
3. Arbitrary remote endpoints and local filesystem paths are prohibited.
4. LLM cannot select or construct raw credential payloads.
5. Extensible provider-neutral credential resolution for local and cloud environments.
"""

from dataclasses import dataclass, field
from typing import Any, Protocol
import re

from jarvis.domain.cluster import InvalidClusterConfigurationError


class CredentialError(InvalidClusterConfigurationError):
    """Base error for cluster credential operations."""


class InvalidCredentialReferenceError(CredentialError):
    """Raised when a credential reference contains invalid format, path traversal, or forbidden content."""


class UnsupportedCredentialSchemeError(CredentialError):
    """Raised when an unknown credential scheme is requested."""


class CredentialResolutionError(CredentialError):
    """Raised when a credential provider fails to resolve a valid reference."""


@dataclass(frozen=True)
class CredentialMaterial:
    """
    Opaque, validated credential material resolved from a credential reference.

    Does NOT contain raw private keys or plain passwords.
    """

    scheme: str
    context_name: str | None = None
    endpoint_hint: str | None = None
    metadata: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        # Enforce that no raw secrets leaked into metadata
        for k, v in self.metadata.items():
            lower_v = str(v).lower()
            if any(marker in lower_v for marker in ("-----begin", "bearer ", "token:", "secret_key")):
                raise InvalidCredentialReferenceError(
                    f"Forbidden secret material detected in credential metadata key '{k}'."
                )

    def to_safe_dict(self) -> dict[str, Any]:
        """Return safe audit view."""
        return {
            "scheme": self.scheme,
            "context_name": self.context_name,
            "has_endpoint_hint": bool(self.endpoint_hint),
        }


class CredentialProvider(Protocol):
    """Provider protocol for resolving opaque credential references."""

    @property
    def scheme(self) -> str:
        """The URI scheme handled by this credential provider."""
        ...

    def validate_reference(self, reference: str) -> None:
        """Validate format and ensure no secret leakage or directory traversal."""
        ...

    def resolve(self, reference: str) -> CredentialMaterial:
        """Resolve the reference into verified connection material."""
        ...


class KubeconfigCredentialProvider:
    """
    Credential provider for local and standard kubeconfig contexts.

    Supported schemes: 'kubeconfig', 'local', 'mock', 'test'.
    Reference format: '<scheme>:<context_name>'
    """

    SUPPORTED_SCHEMES = frozenset({"kubeconfig", "local", "mock", "test"})
    FORBIDDEN_MARKERS = (
        "apiVersion:",
        "kind: Config",
        "-----BEGIN",
        "bearer ",
        "token:",
        "client-key-data:",
        "client-certificate-data:",
    )
    CONTEXT_PATTERN = re.compile(r"^[a-zA-Z0-9_.-]{1,128}$")

    def __init__(self, scheme: str = "kubeconfig") -> None:
        if scheme not in self.SUPPORTED_SCHEMES:
            raise UnsupportedCredentialSchemeError(
                f"KubeconfigCredentialProvider does not support scheme '{scheme}'."
            )
        self._scheme = scheme

    @property
    def scheme(self) -> str:
        return self._scheme

    def validate_reference(self, reference: str) -> None:
        ref = reference.strip()
        if not ref:
            raise InvalidCredentialReferenceError("Credential reference cannot be empty.")

        # Reject obvious raw secrets
        for marker in self.FORBIDDEN_MARKERS:
            if marker in ref:
                raise InvalidCredentialReferenceError(
                    f"Raw credentials or certificate material rejected in reference (matched '{marker}')."
                )

        # Reject path traversals and absolute file paths
        if ref.startswith("/") or ref.startswith("\\") or ".." in ref:
            raise InvalidCredentialReferenceError(
                f"Prohibited filesystem path in credential_ref: '{ref}'. "
                "Must be an opaque reference like 'kubeconfig:<context>'."
            )

        if ":" not in ref:
            raise InvalidCredentialReferenceError(
                f"Invalid credential reference format '{ref}'. Expected '<scheme>:<reference>'."
            )

        scheme_part, context_part = ref.split(":", 1)
        if scheme_part not in self.SUPPORTED_SCHEMES:
            raise UnsupportedCredentialSchemeError(
                f"Unsupported credential scheme '{scheme_part}'. Expected one of {sorted(self.SUPPORTED_SCHEMES)}."
            )

        context_name = context_part.strip()
        if not context_name:
            raise InvalidCredentialReferenceError(
                f"Context name cannot be empty in reference '{ref}'."
            )

        if not self.CONTEXT_PATTERN.fullmatch(context_name):
            raise InvalidCredentialReferenceError(
                f"Context name '{context_name}' contains invalid characters."
            )

    def resolve(self, reference: str) -> CredentialMaterial:
        self.validate_reference(reference)
        scheme_part, context_part = reference.strip().split(":", 1)
        context_name = context_part.strip()
        return CredentialMaterial(
            scheme=scheme_part,
            context_name=context_name,
        )


class CredentialProviderRegistry:
    """
    Registry of credential providers organized by scheme.

    Enforces deterministic lookup and fails closed on unknown schemes.
    """

    def __init__(self) -> None:
        self._providers: dict[str, CredentialProvider] = {}
        # Pre-register default kubeconfig and test providers
        kubeconfig_provider = KubeconfigCredentialProvider("kubeconfig")
        self.register("kubeconfig", kubeconfig_provider)
        self.register("local", KubeconfigCredentialProvider("local"))
        self.register("mock", KubeconfigCredentialProvider("mock"))
        self.register("test", KubeconfigCredentialProvider("test"))



    def register(self, scheme: str, provider: CredentialProvider) -> None:
        """Register a credential provider for a scheme."""
        normalized_scheme = scheme.strip().lower()
        self._providers[normalized_scheme] = provider

    def get(self, scheme: str) -> CredentialProvider:
        """Retrieve the provider registered for the given scheme."""
        normalized_scheme = scheme.strip().lower()
        if normalized_scheme not in self._providers:
            raise UnsupportedCredentialSchemeError(
                f"No credential provider registered for scheme '{scheme}'. "
                f"Available schemes: {sorted(self._providers.keys())}."
            )
        return self._providers[normalized_scheme]

    def supports_scheme(self, scheme: str) -> bool:
        """Check if a credential scheme is supported and registered."""
        return scheme.strip().lower() in self._providers

    def resolve(self, credential_ref: str) -> CredentialMaterial:
        """
        Parse and resolve an opaque credential reference.
        Fails closed if reference is malformed or scheme is unregistered.
        """
        ref = credential_ref.strip()
        if ":" not in ref:
            raise InvalidCredentialReferenceError(
                f"Invalid credential reference format '{ref}'. Expected '<scheme>:<reference>'."
            )

        scheme = ref.split(":", 1)[0].strip().lower()
        provider = self.get(scheme)
        provider.validate_reference(ref)
        return provider.resolve(ref)


# Default global instance
_default_credential_registry = CredentialProviderRegistry()


def get_default_credential_registry() -> CredentialProviderRegistry:
    """Return the default credential provider registry."""
    return _default_credential_registry
