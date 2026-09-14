from abc import ABC, abstractmethod
from typing import TypeVar

T = TypeVar("T")


class BaseLLMProvider(ABC):
    """
    Abstract interface for structured LLM completion.

    LLM output is untrusted and must be validated into the requested
    Pydantic response model before it can enter the deterministic pipeline.
    """

    @abstractmethod
    async def complete(
        self,
        prompt: str,
        response_model: type[T],
    ) -> T:
        """Return a validated response matching response_model."""
        raise NotImplementedError
