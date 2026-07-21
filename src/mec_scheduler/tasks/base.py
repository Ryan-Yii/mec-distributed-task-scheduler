"""Protocol implemented by each explicitly registered task type."""

import multiprocessing
from typing import Any, Protocol

from pydantic import BaseModel


class TaskHandler(Protocol):
    """Typed, safe handler interface ready for future task types."""

    task_type: str
    payload_model: type[BaseModel]

    def execute(self, payload: BaseModel, cancel_event: multiprocessing.Event) -> dict[str, Any]:
        """Run validated work and return only JSON-compatible values."""
