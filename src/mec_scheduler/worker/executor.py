"""Isolated child-process execution with a real, bounded timeout."""

import multiprocessing
from dataclasses import dataclass
from enum import Enum
from queue import Empty
from typing import Any

from pydantic import BaseModel

from mec_scheduler.tasks.base import TaskHandler


class ExecutionOutcome(str, Enum):
    """The meaningful completion modes of an isolated task process."""

    SUCCESS = "success"
    FAILURE = "failure"
    TIMEOUT = "timeout"


@dataclass(frozen=True)
class ExecutionResult:
    """Serializable result returned from the child process boundary."""

    kind: ExecutionOutcome
    result: dict[str, Any] | None = None
    error: str | None = None


def _execute_child(
    handler: TaskHandler,
    payload_data: dict[str, Any],
    cancel_event: multiprocessing.Event,
    output: multiprocessing.Queue,
) -> None:
    """Execute vetted handler code in a separate, terminable process."""
    try:
        payload: BaseModel = handler.payload_model.model_validate(payload_data)
        result = handler.execute(payload, cancel_event)
        output.put((ExecutionOutcome.SUCCESS.value, result, None))
    except Exception as error:
        output.put((ExecutionOutcome.FAILURE.value, None, str(error)))


def execute_with_timeout(
    handler: TaskHandler, payload: dict[str, Any], timeout_seconds: float
) -> ExecutionResult:
    """Run one handler and terminate its process when the real deadline expires."""
    context = multiprocessing.get_context("spawn")
    cancel_event = context.Event()
    output = context.Queue()
    process = context.Process(target=_execute_child, args=(handler, payload, cancel_event, output))
    process.start()
    process.join(timeout_seconds)
    if process.is_alive():
        process.terminate()
        process.join()
        return ExecutionResult(
            ExecutionOutcome.TIMEOUT, error=f"timed out after {timeout_seconds}s"
        )
    try:
        kind, result, error = output.get(timeout=0.2)
        return ExecutionResult(ExecutionOutcome(kind), result=result, error=error)
    except Empty:
        return ExecutionResult(
            ExecutionOutcome.FAILURE, error="task process exited without a result"
        )
    finally:
        output.close()
