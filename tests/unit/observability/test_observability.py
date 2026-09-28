import json
import logging
from datetime import datetime, timezone

from jarvis.observability.events import ObservabilityEvent
from jarvis.observability.logger import StructuredJsonFormatter
from jarvis.observability.metrics import MetricsCollector


def test_observability_event_serialization() -> None:
    event = ObservabilityEvent(
        event_type="task.transition",
        task_id="task-123",
        tenant_id="tenant-abc",
        correlation_id="corr-xyz",
        payload={"from_state": "received", "to_state": "planning"},
    )

    data = event.to_dict()
    assert data["event_type"] == "task.transition"
    assert data["task_id"] == "task-123"
    assert data["tenant_id"] == "tenant-abc"
    assert data["payload"]["to_state"] == "planning"


def test_metrics_collector_counters_and_latencies() -> None:
    collector = MetricsCollector()
    collector.increment("tasks.created")
    collector.increment("tasks.created", 2)
    collector.increment("tasks.succeeded")

    assert collector.get_count("tasks.created") == 3
    assert collector.get_count("tasks.succeeded") == 1
    assert collector.get_count("tasks.failed") == 0

    collector.record_latency("execution.duration", 1.25)
    collector.record_latency("execution.duration", 0.75)

    latencies = collector.get_latencies("execution.duration")
    assert latencies == [1.25, 0.75]


def test_structured_json_formatter() -> None:
    formatter = StructuredJsonFormatter()
    record = logging.LogRecord(
        name="jarvis.test",
        level=logging.INFO,
        pathname="test.py",
        lineno=10,
        msg="Task state transition occurred",
        args=(),
        exc_info=None,
    )
    record.task_id = "task-456"
    record.tenant_id = "tenant-xyz"

    formatted = formatter.format(record)
    parsed = json.loads(formatted)

    assert parsed["level"] == "INFO"
    assert parsed["message"] == "Task state transition occurred"
    assert parsed["task_id"] == "task-456"
    assert parsed["tenant_id"] == "tenant-xyz"
