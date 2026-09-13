from jarvis.domain.actions import DeploymentAction
from jarvis.domain.intent import IntentSchema
from uuid import NAMESPACE_URL, UUID, uuid5

class PlanningError(ValueError):
    """Raised when an intent cannot be converted into a valid action."""

def user_id_to_uuid(user_id: str) -> UUID:
    """Map the M1 string user identity to a deterministic UUID."""
    return uuid5(NAMESPACE_URL, f"jarvis:user:{user_id}")


class DeterministicPlanner:
    """
    Converts validated user intent into explicitly supported actions.

    M1 supports deployment planning only.
    """

    def create_plan(self, intent: IntentSchema) -> list[DeploymentAction]:
        if intent.action != "deploy":
            raise PlanningError(
                f"Unsupported action: {intent.action}"
            )

        if not intent.version:
            raise PlanningError(
                "Deployment requires an application version."
            )

        if intent.environment == "production":
            raise PlanningError(
                "Production deployment planning is not enabled in M1."
            )

        action = DeploymentAction(
        action_id=f"{intent.request_id}-deployment",
        tenant_id=intent.tenant_id,
        task_id=intent.request_id,
        cluster="minikube",
        namespace=intent.environment,
        workload_name=intent.service,
        image_repository=intent.service,
        image_tag=intent.version,
        replicas=intent.replicas or 1,
        schema_version="1.0",
        max_surge=1,
        max_unavailable=0,
        strategy="ROLLING",
        requested_by=user_id_to_uuid(intent.user_id),
        idempotency_key=f"{intent.request_id}:deployment",
    )
        

        return [action]