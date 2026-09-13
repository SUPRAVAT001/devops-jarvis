from jarvis.domain.actions import DeploymentAction
from jarvis.domain.intent import IntentSchema


class PlanningError(ValueError):
    """Raised when an intent cannot be converted into a valid action."""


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
        idempotency_key=f"{intent.request_id}:deployment",
    )

        return [action]