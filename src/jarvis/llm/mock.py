from jarvis.domain.intent import IntentSchema
from jarvis.llm.provider import IntentProvider


class IntentParsingError(ValueError):
    """Raised when a prompt cannot be converted into a valid intent."""


class MockIntentProvider(IntentProvider):
    """
    Deterministic intent provider for local development and CI.

    This implementation intentionally supports only explicit deployment
    requests. It does not create execution actions.
    """

    def parse(
        self,
        *,
        prompt: str,
        request_id: str,
        tenant_id: str,
        user_id: str,
    ) -> IntentSchema:
        normalized = prompt.strip().lower()

        if not normalized:
            raise IntentParsingError("Prompt cannot be empty.")

        if "deploy" not in normalized:
            raise IntentParsingError(
                "Mock provider only supports deployment requests."
            )

        service = self._extract_service(normalized)
        environment = self._extract_environment(normalized)
        version = self._extract_version(normalized)
        replicas = self._extract_replicas(normalized)

        return IntentSchema(
            request_id=request_id,
            tenant_id=tenant_id,
            user_id=user_id,
            action="deploy",
            service=service,
            environment=environment,
            version=version,
            replicas=replicas,
        )

    @staticmethod
    def _extract_service(prompt: str) -> str:
        supported_services = (
            "payment-service",
            "nginx",
            "jarvis-demo",
        )

        for service in supported_services:
            if service in prompt:
                return service

        raise IntentParsingError(
            "Could not identify a supported deployment service."
        )

    @staticmethod
    def _extract_environment(prompt: str) -> str:
        for environment in ("development", "staging", "production"):
            if environment in prompt:
                return environment

        raise IntentParsingError(
            "Could not identify the deployment environment."
        )

    @staticmethod
    def _extract_version(prompt: str) -> str | None:
        marker = "version "
        position = prompt.find(marker)

        if position != -1:
            value = prompt[position + len(marker):].split()[0].strip(",.")
            if value:
                return value

        return None

    @staticmethod
    def _extract_replicas(prompt: str) -> int | None:
        words = prompt.split()

        for index, word in enumerate(words):
            if word in {"replicas", "replica"}:
                if index > 0:
                    try:
                        return int(words[index - 1])
                    except ValueError:
                        pass

                if index + 1 < len(words):
                    try:
                        return int(words[index + 1])
                    except ValueError:
                        pass

                raise IntentParsingError(
                    "Replica count must be an integer."
                )

        return None
