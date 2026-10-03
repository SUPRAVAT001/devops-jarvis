from pydantic import BaseModel, Field


class IntentSchema(BaseModel):
    """
    Structured representation of a user's DevOps intent.

    This model represents WHAT the user wants.
    It does not represent HOW Jarvis should execute it.
    """

    request_id: str = Field(
        ...,
        description="Unique identifier for the request.",
    )

    tenant_id: str = Field(
        ...,
        description="Tenant that owns the request.",
    )

    user_id: str = Field(
        ...,
        description="Authenticated user who submitted the request.",
    )

    action: str = Field(
        ...,
        description="Requested high-level operation.",
    )

    service: str = Field(
        ...,
        description="Target service or application.",
    )

    environment: str = Field(
        ...,
        description="Target environment such as development, staging, or production.",
    )

    version: str | None = Field(
        default=None,
        description="Requested application version, if applicable.",
    )

    replicas: int | None = Field(
        default=None,
        ge=1,
        description="Requested replica count, if applicable.",
    )

    cluster_name: str | None = Field(
        default=None,
        description="Explicit target cluster name or reference, if specified.",
    )

    cluster_id: str | None = Field(
        default=None,
        description="Explicit target cluster UUID, if specified.",
    )