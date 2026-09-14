from abc import ABC, abstractmethod

from jarvis.domain.intent import IntentSchema


class IntentProvider(ABC):
    """
    Converts natural-language DevOps requests into validated IntentSchema.

    Providers may use an LLM or deterministic logic, but they must only
    produce intent. They must not create execution actions or execute tools.
    """

    @abstractmethod
    def parse(
        self,
        *,
        prompt: str,
        request_id: str,
        tenant_id: str,
        user_id: str,
    ) -> IntentSchema:
        """Parse a natural-language request into a validated intent."""
        raise NotImplementedError
