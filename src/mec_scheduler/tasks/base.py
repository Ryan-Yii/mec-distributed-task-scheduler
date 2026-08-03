"""Stable contracts implemented by each explicitly registered task type."""

import json
from typing import Any, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, field_validator

from mec_scheduler.domain.models import TaskRecord


class CancellationSignal(Protocol):
    """Minimal cooperative cancellation surface shared across process boundaries."""

    def is_set(self) -> bool:
        """Return whether cancellation has been requested."""


class HandlerResult(BaseModel):
    """Bounded structured output from a whitelisted task handler."""

    model_config = ConfigDict(extra="forbid")

    output: dict[str, Any]

    @field_validator("output")
    @classmethod
    def output_is_json_serializable(cls, value: dict[str, Any]) -> dict[str, Any]:
        try:
            encoded = json.dumps(value, sort_keys=True, separators=(",", ":"))
        except (TypeError, ValueError) as error:
            raise ValueError("handler output must be JSON serializable") from error
        if len(encoded.encode()) > 64 * 1024:
            raise ValueError("handler output must be at most 65536 JSON bytes")
        return value


@runtime_checkable
class TaskHandler(Protocol):
    """Execute a structured task without owning scheduler state transitions."""

    task_type: str
    payload_model: type[BaseModel]

    def handle(self, task: TaskRecord, cancel_signal: CancellationSignal) -> HandlerResult:
        """Run validated work and return a bounded structured result."""
