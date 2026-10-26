"""
Authentication and principal domain models for DevOps Jarvis.

Represents authenticated operational principals across task lifecycle,
policy evaluation, and host operations.
"""

from pydantic import BaseModel, Field


class AuthenticatedPrincipal(BaseModel):
    """
    Authenticated caller/operator identity within a tenant boundary.

    Used by authorization evaluators and pre-dispatch governance.
    """

    user_id: str = Field(..., min_length=1, max_length=128)
    tenant_id: str = Field(..., min_length=1, max_length=64)
    roles: list[str] = Field(default_factory=lambda: ["operator"])

    def has_role(self, role: str) -> bool:
        """Check if principal possesses the specified role or admin privileges."""
        return role in self.roles or "admin" in self.roles
