"""Isolated child-process execution with a real, bounded timeout."""

import multiprocessing
import time
from collections.abc import Callable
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
    handler: TaskHandler,
    payload: dict[str, Any],
    timeout_seconds: float,
    cancel_requested: Callable[[], bool] | None = None,
) -> ExecutionResult:
    """Run one handler with a real deadline and cooperative cancellation bridge."""
    context = multiprocessing.get_context("spawn")
    cancel_event = context.Event()
    output = context.Queue()
    process = context.Process(target=_execute_child, args=(handler, payload, cancel_event, output))
    process.start()
    deadline = time.monotonic() + timeout_seconds
    while process.is_alive() and time.monotonic() < deadline:
        if cancel_requested is not None and cancel_requested():
            cancel_event.set()
        process.join(min(0.05, max(0, deadline - time.monotonic())))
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
