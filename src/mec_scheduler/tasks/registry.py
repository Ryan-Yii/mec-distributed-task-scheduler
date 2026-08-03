"""Explicit registry prevents user-selected arbitrary code execution."""

from pydantic import BaseModel

from mec_scheduler.tasks.base import TaskHandler


class TaskRegistry:
    """Look up vetted task handlers and validate their payloads."""

    def __init__(self) -> None:
        self._handlers: dict[str, TaskHandler] = {}

    def register(self, handler: TaskHandler) -> None:
        """Register a unique safe handler."""
        if not handler.task_type or len(handler.task_type) > 64:
            raise ValueError("task handler name must be 1-64 characters")
        if not callable(getattr(handler, "handle", None)) and not callable(
            getattr(handler, "execute", None)
        ):
            raise TypeError("task handler must implement handle or legacy execute")
        if handler.task_type in self._handlers:
            raise ValueError(f"task handler already registered: {handler.task_type}")
        self._handlers[handler.task_type] = handler

    def get(self, task_type: str) -> TaskHandler:
        """Return a handler or signal an unsupported task type."""
        return self._handlers[task_type]

    def validate_payload(self, task_type: str, payload: dict[str, object]) -> BaseModel:
        """Parse payload with the corresponding handler's Pydantic model."""
        return self.get(task_type).payload_model.model_validate(payload)

    @property
    def task_types(self) -> tuple[str, ...]:
        """Return supported handler names in registration order."""
        return tuple(self._handlers)
