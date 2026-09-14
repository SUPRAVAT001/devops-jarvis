from jarvis.domain.intent import IntentSchema
from jarvis.llm.base import BaseLLMProvider


class IntentParsingError(ValueError):
    """Raised when a prompt cannot be converted into a valid intent."""


class MockLLMProvider(BaseLLMProvider):
    """
    Deterministic LLM substitute for local development and CI.

    The provider only produces validated structured models. It never
    creates execution actions or calls infrastructure.
    """

    async def complete(
        self,
        prompt: str,
        response_model: type[IntentSchema],
    ) -> IntentSchema:
        if response_model is not IntentSchema:
            raise ValueError(
                "MockLLMProvider only supports IntentSchema in M1."
            )

        normalized = prompt.strip().lower()

        if not normalized:
            raise IntentParsingError("Prompt cannot be empty.")

        if "deploy" not in normalized:
            raise IntentParsingError(
                "Mock provider only supports deployment requests."
            )

        intent = IntentSchema(
            request_id="mock-request",
            tenant_id="mock-tenant",
            user_id="mock-user",
            action="deploy",
            service=self._extract_service(normalized),
            environment=self._extract_environment(normalized),
            version=self._extract_version(normalized),
            replicas=self._extract_replicas(normalized),
        )

        return response_model.model_validate(intent)

    @staticmethod
    def _extract_service(prompt: str) -> str:
        for service in (
            "payment-service",
            "nginx",
            "jarvis-demo",
        ):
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