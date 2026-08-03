"""Runnable local-only TaskHandler registration example."""

import multiprocessing

from pydantic import BaseModel, Field

from mec_scheduler.domain.models import TaskRecord
from mec_scheduler.tasks.base import HandlerResult
from mec_scheduler.tasks.registry import TaskRegistry


class ReversePayload(BaseModel):
    text: str = Field(min_length=1, max_length=128)


class ReverseHandler:
    task_type = "example_reverse"
    payload_model = ReversePayload

    def handle(self, task: TaskRecord, cancel_signal) -> HandlerResult:
        if cancel_signal.is_set():
            raise RuntimeError("task cancellation requested")
        payload = self.payload_model.model_validate(task.payload)
        return HandlerResult(output={"text": payload.text[::-1]})


def main() -> None:
    registry = TaskRegistry()
    registry.register(ReverseHandler())
    task = TaskRecord(id="example", task_type="example_reverse", payload={"text": "scheduler"})
    result = registry.get(task.task_type).handle(task, multiprocessing.Event())
    assert result.output == {"text": "reludehcs"}
    print(result.model_dump_json())


if __name__ == "__main__":
    main()
