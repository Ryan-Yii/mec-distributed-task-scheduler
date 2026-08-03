"""Isolated child-process execution with a real, bounded timeout."""

import logging
import multiprocessing
import time
from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum
from queue import Empty
from typing import Any

from mec_scheduler.core.exceptions import RedisUnavailableError, StaleExecutionError
from mec_scheduler.domain.models import TaskRecord
from mec_scheduler.tasks.base import HandlerResult, TaskHandler


class ExecutionOutcome(str, Enum):
    """The meaningful completion modes of an isolated task process."""

    SUCCESS = "success"
    FAILURE = "failure"
    TIMEOUT = "timeout"
    LEASE_LOST = "lease_lost"


logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ExecutionResult:
    """Serializable result returned from the child process boundary."""

    kind: ExecutionOutcome
    result: dict[str, Any] | None = None
    error: str | None = None


def _execute_child(
    handler: TaskHandler,
    task_data: dict[str, Any],
    cancel_event: multiprocessing.Event,
    output: multiprocessing.Queue,
) -> None:
    """Execute vetted handler code in a separate, terminable process."""
    try:
        task = TaskRecord.model_validate(task_data)
        if callable(getattr(handler, "handle", None)):
            result = handler.handle(task, cancel_event)
        else:
            payload = handler.payload_model.model_validate(task.payload)
            result = HandlerResult(output=handler.execute(payload, cancel_event))  # type: ignore[attr-defined]
        output.put((ExecutionOutcome.SUCCESS.value, result.output, None))
    except Exception as error:
        output.put((ExecutionOutcome.FAILURE.value, None, str(error)))


def execute_with_timeout(
    handler: TaskHandler,
    task: TaskRecord | dict[str, Any],
    timeout_seconds: float,
    cancel_requested: Callable[[], bool] | None = None,
    renew_lease: Callable[[], object] | None = None,
    lease_renew_interval_seconds: float | None = None,
    lease_grace_seconds: float | None = None,
) -> ExecutionResult:
    """Run one handler with a real deadline and cooperative cancellation bridge."""
    if isinstance(task, dict):
        # Compatibility for callers of the original executor helper.
        task = TaskRecord(task_type=handler.task_type, payload=task)
    context = multiprocessing.get_context("spawn")
    cancel_event = context.Event()
    output = context.Queue()
    process = context.Process(
        target=_execute_child,
        args=(handler, task.model_dump(mode="json"), cancel_event, output),
    )
    process.start()
    started = time.monotonic()
    deadline = started + timeout_seconds
    last_renewal = started
    next_renewal = (
        started + lease_renew_interval_seconds
        if renew_lease is not None and lease_renew_interval_seconds is not None
        else None
    )
    while process.is_alive() and time.monotonic() < deadline:
        now = time.monotonic()
        if renew_lease is not None and next_renewal is not None and now >= next_renewal:
            try:
                renew_lease()
                last_renewal = now
            except StaleExecutionError as error:
                process.terminate()
                process.join()
                return ExecutionResult(ExecutionOutcome.LEASE_LOST, error=str(error))
            except RedisUnavailableError:
                logger.exception("task lease renewal failed because Redis is unavailable")
            next_renewal = now + (lease_renew_interval_seconds or 0.1)
            if lease_grace_seconds is not None and now - last_renewal >= lease_grace_seconds:
                process.terminate()
                process.join()
                return ExecutionResult(
                    ExecutionOutcome.LEASE_LOST,
                    error="task lease could not be renewed before the local safety deadline",
                )
        try:
            if cancel_requested is not None and cancel_requested():
                cancel_event.set()
        except RedisUnavailableError:
            logger.exception("unable to poll task cancellation while Redis is unavailable")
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
