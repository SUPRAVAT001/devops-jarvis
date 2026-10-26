"""
DevOps Jarvis — Audit Lineage Cryptographic Signing Module (M9 Phase 6 Slice C).

Implements optional, fail-closed Ed25519 digital signing and offline signature
verification for audit lineage export packages.

Invariants:
1. DETERMINISTIC SIGNING INPUT:
   ASCII bytes of: jarvis-audit-v1:<payload_sha256>:<public_key_id>
2. STRICT ENCODING:
   Signatures are exactly 64 bytes, encoded as 128 lowercase hexadecimal characters.
3. FAIL CLOSED:
   If signing is configured (key path or key variable set) but invalid or unreadable,
   the export fails immediately with a typed exception; it NEVER silently falls
   back to an unsigned package.
4. ZERO PRIVATE KEY DISCLOSURE:
   Private key bytes, seeds, and paths are never formatted in exception messages,
   API responses, logs, or audit records.
5. PURE READ-ONLY / AUDIT BOUNDARY:
   Signing occurs strictly within the audit lineage export boundary; no infrastructure
   actuation or control loop logic is modified.
"""

from __future__ import annotations

from enum import StrEnum
import logging
import os
import re
from typing import Any

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric import ed25519
from cryptography.hazmat.primitives.serialization import (
    load_pem_private_key,
    load_pem_public_key,
)

logger = logging.getLogger("jarvis.audit.signing")

# Safe identifier pattern for public_key_id
_SAFE_KEY_ID_PATTERN = re.compile(r"^[a-zA-Z0-9_\-\.]{1,128}$")

# Hex signature pattern: exactly 128 hex characters (64 bytes)
_HEX_SIGNATURE_PATTERN = re.compile(r"^[0-9a-fA-F]{128}$")

# Default algorithm and key identifier
DEFAULT_SIGNATURE_ALGORITHM: str = "ed25519"
DEFAULT_PUBLIC_KEY_ID: str = "jarvis-signer-v1"

# Environment configuration variable names
ENV_SIGNING_KEY_PATH: str = "JARVIS_AUDIT_SIGNING_KEY_PATH"
ENV_SIGNING_KEY: str = "JARVIS_AUDIT_SIGNING_KEY"
ENV_PUBLIC_KEY_ID: str = "JARVIS_AUDIT_PUBLIC_KEY_ID"


class ExportVerificationStatus(StrEnum):
    """Unambiguous verification status outcomes for audit lineage export packages."""

    CHECKSUM_VALID = "CHECKSUM_VALID"
    CHECKSUM_INVALID = "CHECKSUM_INVALID"
    SIGNATURE_VALID = "SIGNATURE_VALID"
    SIGNATURE_INVALID = "SIGNATURE_INVALID"
    SIGNATURE_NOT_VERIFIED = "SIGNATURE_NOT_VERIFIED"
    UNSUPPORTED_ALGORITHM = "UNSUPPORTED_ALGORITHM"


class AuditSigningError(Exception):
    """Base exception for all audit signing and key management failures."""


class AuditSigningKeyConfigurationError(AuditSigningError):
    """Raised when an audit signing key is configured but cannot be loaded safely."""


def validate_public_key_id(public_key_id: str) -> str:
    """Validate public_key_id against safe identifier whitelist. Rejects path traversal and malformed inputs."""
    if not isinstance(public_key_id, str):
        raise AuditSigningKeyConfigurationError("Public key identifier must be a non-empty string.")
    cleaned = public_key_id.strip()
    if not cleaned or not _SAFE_KEY_ID_PATTERN.match(cleaned) or ".." in cleaned:
        raise AuditSigningKeyConfigurationError(
            f"Malformed or unsafe public key identifier: '{public_key_id}'."
        )
    return cleaned


def compute_signing_input(payload_sha256: str, public_key_id: str) -> bytes:
    """
    Construct exact domain-separated signing input bytes.

    Format: ASCII bytes of jarvis-audit-v1:<payload_sha256>:<public_key_id>
    """
    safe_key_id = validate_public_key_id(public_key_id)
    if not isinstance(payload_sha256, str) or len(payload_sha256) != 64:
        raise ValueError("payload_sha256 must be a 64-character hexadecimal SHA-256 digest string.")
    raw_str = f"jarvis-audit-v1:{payload_sha256.lower()}:{safe_key_id}"
    return raw_str.encode("ascii")


def load_signing_key_from_env() -> tuple[ed25519.Ed25519PrivateKey | None, str | None]:
    """
    Load Ed25519 signing key and public key ID from environment configuration.

    Order of precedence:
    1. JARVIS_AUDIT_SIGNING_KEY_PATH (points to PKCS#8 PEM private key file)
    2. JARVIS_AUDIT_SIGNING_KEY (64-char hex raw seed or PKCS#8 PEM string)

    Returns:
        (Ed25519PrivateKey, public_key_id) if configured.
        (None, None) if neither variable is set (unsigned mode).

    Raises:
        AuditSigningKeyConfigurationError if configured but invalid or unreadable (fail closed).
        Exceptions intentionally NEVER include private key bytes, seeds, or paths.
    """
    key_path = os.getenv(ENV_SIGNING_KEY_PATH)
    raw_key = os.getenv(ENV_SIGNING_KEY)

    # 1. Unsigned mode if no key configuration is provided
    if not key_path and not raw_key:
        return None, None

    # Resolve public key ID
    raw_key_id = os.getenv(ENV_PUBLIC_KEY_ID, DEFAULT_PUBLIC_KEY_ID)
    public_key_id = validate_public_key_id(raw_key_id)

    # 2. Key Path Configuration
    if key_path:
        cleaned_path = key_path.strip()
        if not os.path.exists(cleaned_path):
            logger.error("Audit lineage signing key file does not exist at configured path.")
            raise AuditSigningKeyConfigurationError(
                "Configured audit signing key file does not exist or is unreadable."
            )
        try:
            with open(cleaned_path, "rb") as f:
                key_bytes = f.read()
        except OSError as exc:
            logger.error("Failed to read audit signing key file: %s", type(exc).__name__)
            raise AuditSigningKeyConfigurationError(
                "Configured audit signing key file could not be read."
            ) from None

        try:
            private_key = load_pem_private_key(key_bytes, password=None)
        except Exception as exc:
            logger.error("Failed to parse PEM private key from file: %s", type(exc).__name__)
            raise AuditSigningKeyConfigurationError(
                "Configured audit signing key file does not contain a valid PEM private key."
            ) from None

        if not isinstance(private_key, ed25519.Ed25519PrivateKey):
            logger.error("Configured signing key is not an Ed25519 private key.")
            raise AuditSigningKeyConfigurationError(
                "Configured audit signing key is of unsupported key type (Ed25519 required)."
            )

        return private_key, public_key_id

    # 3. Raw Key String Configuration (Hex seed or PEM string)
    assert raw_key is not None
    cleaned_key = raw_key.strip()
    if not cleaned_key:
        raise AuditSigningKeyConfigurationError("Configured audit signing key variable is empty.")

    # 3a. Check for PEM format
    if "BEGIN PRIVATE KEY" in cleaned_key or "BEGIN ED25519 PRIVATE KEY" in cleaned_key:
        try:
            private_key = load_pem_private_key(cleaned_key.encode("utf-8"), password=None)
        except Exception as exc:
            logger.error("Failed to parse PEM private key from environment: %s", type(exc).__name__)
            raise AuditSigningKeyConfigurationError(
                "Configured audit signing key variable contains an invalid PEM private key."
            ) from None

        if not isinstance(private_key, ed25519.Ed25519PrivateKey):
            raise AuditSigningKeyConfigurationError(
                "Configured audit signing key is of unsupported key type (Ed25519 required)."
            )
        return private_key, public_key_id

    # 3b. Check for 64-char Hex seed (32 raw bytes)
    if len(cleaned_key) == 64:
        try:
            seed_bytes = bytes.fromhex(cleaned_key)
        except ValueError:
            raise AuditSigningKeyConfigurationError(
                "Configured audit signing key is not a valid 64-character hexadecimal seed."
            ) from None

        try:
            private_key = ed25519.Ed25519PrivateKey.from_private_bytes(seed_bytes)
            return private_key, public_key_id
        except Exception as exc:
            logger.error("Failed to construct Ed25519 private key from seed: %s", type(exc).__name__)
            raise AuditSigningKeyConfigurationError(
                "Configured audit signing key seed could not be loaded as an Ed25519 private key."
            ) from None

    # Malformed key format
    raise AuditSigningKeyConfigurationError(
        "Configured audit signing key is neither a valid PKCS#8 PEM string nor a 64-character hex seed."
    )


def sign_export_digest(
    payload_sha256: str,
    private_key: ed25519.Ed25519PrivateKey,
    public_key_id: str,
) -> tuple[str, str, str]:
    """
    Sign the canonical payload digest using Ed25519.

    Returns:
        (signature_hex, signature_algorithm, public_key_id)
        Where signature_hex is exactly 128 lowercase hex characters.
    """
    safe_key_id = validate_public_key_id(public_key_id)
    signing_input = compute_signing_input(payload_sha256, safe_key_id)
    try:
        raw_signature = private_key.sign(signing_input)
    except Exception as exc:
        logger.error("Unexpected Ed25519 signing failure: %s", type(exc).__name__)
        raise AuditSigningError("Cryptographic signing operation failed unexpectedly.") from None

    signature_hex = raw_signature.hex().lower()
    return signature_hex, DEFAULT_SIGNATURE_ALGORITHM, safe_key_id


def verify_ed25519_signature(
    payload_sha256: str,
    public_key_id: str,
    signature_hex: str,
    trusted_public_key: bytes | str | ed25519.Ed25519PublicKey,
) -> bool:
    """
    Verify an Ed25519 signature over the canonical payload digest and key identifier.

    Parameters:
        payload_sha256: 64-character hex string of payload SHA-256.
        public_key_id: Key identifier declared in export manifest.
        signature_hex: 128-character hex string of signature.
        trusted_public_key: Trusted public key as PEM bytes, PEM str, 32-byte raw bytes, or Ed25519PublicKey.

    Returns:
        True if signature is valid.
        False if signature is invalid or malformed.
        Never raises unhandled exceptions on invalid signature or key bytes.
    """
    if not isinstance(signature_hex, str) or not _HEX_SIGNATURE_PATTERN.match(signature_hex.strip()):
        return False

    try:
        raw_signature = bytes.fromhex(signature_hex.strip())
        if len(raw_signature) != 64:
            return False
    except ValueError:
        return False

    try:
        signing_input = compute_signing_input(payload_sha256, public_key_id)
    except Exception:
        return False

    # Resolve public key
    try:
        if isinstance(trusted_public_key, ed25519.Ed25519PublicKey):
            pubkey = trusted_public_key
        elif isinstance(trusted_public_key, bytes):
            if b"BEGIN PUBLIC KEY" in trusted_public_key:
                pubkey = load_pem_public_key(trusted_public_key)
            elif len(trusted_public_key) == 32:
                pubkey = ed25519.Ed25519PublicKey.from_public_bytes(trusted_public_key)
            else:
                return False
        elif isinstance(trusted_public_key, str):
            cleaned = trusted_public_key.strip()
            if "BEGIN PUBLIC KEY" in cleaned:
                pubkey = load_pem_public_key(cleaned.encode("utf-8"))
            elif len(cleaned) == 64:
                # 64 hex characters -> 32 raw bytes
                pubkey = ed25519.Ed25519PublicKey.from_public_bytes(bytes.fromhex(cleaned))
            else:
                return False
        else:
            return False

        if not isinstance(pubkey, ed25519.Ed25519PublicKey):
            return False

        pubkey.verify(raw_signature, signing_input)
        return True
    except (InvalidSignature, ValueError, TypeError):
        return False
    except Exception as exc:
        logger.debug("Unexpected error during Ed25519 verification: %s", exc)
        return False
