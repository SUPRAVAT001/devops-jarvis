import pytest
from pydantic import ValidationError

from jarvis.api.schemas import CreateTaskRequest


def test_create_task_request_accepts_valid_request() -> None:
    request = CreateTaskRequest(
        prompt="Deploy nginx version stable",
        context={
            "namespace": "development",
            "environment": "development",
        },
    )

    assert request.prompt == "Deploy nginx version stable"
    assert request.context.environment == "development"


def test_create_task_request_rejects_empty_prompt() -> None:
    with pytest.raises(ValidationError):
        CreateTaskRequest(
            prompt="",
            context={
                "namespace": "development",
                "environment": "development",
            },
        )


def test_create_task_request_requires_context() -> None:
    with pytest.raises(ValidationError):
        CreateTaskRequest(
            prompt="Deploy nginx version stable",
        )