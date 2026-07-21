import time

from mec_scheduler.tasks.builtin import SleepPayload, builtin_registry
from mec_scheduler.worker.executor import ExecutionOutcome, execute_with_timeout


def test_executor_returns_handler_result() -> None:
    outcome = execute_with_timeout(
        builtin_registry.get("compute"), {"number_limit": 10}, timeout_seconds=2
    )

    assert outcome.kind is ExecutionOutcome.SUCCESS
    assert outcome.result == {"number_limit": 10, "prime_count": 4}


def test_executor_enforces_actual_subprocess_timeout() -> None:
    started = time.monotonic()
    outcome = execute_with_timeout(
        builtin_registry.get("sleep"), SleepPayload(seconds=1).model_dump(), timeout_seconds=0.1
    )

    assert outcome.kind is ExecutionOutcome.TIMEOUT
    assert time.monotonic() - started < 0.8


def test_executor_bridges_cooperative_cancel_request() -> None:
    outcome = execute_with_timeout(
        builtin_registry.get("sleep"),
        SleepPayload(seconds=1).model_dump(),
        timeout_seconds=2,
        cancel_requested=lambda: True,
    )

    assert outcome.kind is ExecutionOutcome.FAILURE
    assert outcome.error == "task cancellation requested"
