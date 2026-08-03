"""Bounded deterministic tasks used to exercise the scheduler safely."""

import multiprocessing
import random
import time
from typing import Any, Literal

from pydantic import BaseModel, Field, model_validator

from mec_scheduler.domain.models import TaskRecord
from mec_scheduler.tasks.base import CancellationSignal, HandlerResult
from mec_scheduler.tasks.registry import TaskRegistry


class SleepPayload(BaseModel):
    """A deliberately short, bounded wait."""

    seconds: float = Field(ge=0.1, le=30)


class ComputePayload(BaseModel):
    """Bounded prime-count workload."""

    iterations: int | None = Field(default=None, ge=1, le=2_000_000)
    number_limit: int | None = Field(default=None, ge=2, le=100_000)

    @model_validator(mode="after")
    def one_workload_option_is_set(self) -> "ComputePayload":
        """Require exactly one workload shape for predictable compute cost."""
        if (self.iterations is None) == (self.number_limit is None):
            raise ValueError("provide exactly one of iterations or number_limit")
        return self


class DataProcessingPayload(BaseModel):
    """A bounded numeric list or deterministic generated dataset."""

    values: list[float] | None = Field(default=None, min_length=1, max_length=10_000)
    size: int | None = Field(default=None, ge=1, le=10_000)
    seed: int | None = Field(default=None, ge=0, le=1_000_000)

    @model_validator(mode="after")
    def source_is_valid(self) -> "DataProcessingPayload":
        """Accept a list, or require both deterministic generation fields."""
        generated = self.size is not None or self.seed is not None
        if self.values is not None and generated:
            raise ValueError("provide values or size and seed, not both")
        if self.values is None and (self.size is None or self.seed is None):
            raise ValueError("provide values or both size and seed")
        return self


def _raise_if_cancelled(cancel_event: multiprocessing.Event) -> None:
    if cancel_event.is_set():
        raise RuntimeError("task cancellation requested")


class SleepHandler:
    """Sleep in small increments to provide cooperative cancellation points."""

    task_type: Literal["sleep"] = "sleep"
    payload_model = SleepPayload

    def execute(self, payload: SleepPayload, cancel_event: multiprocessing.Event) -> dict[str, Any]:
        start = time.monotonic()
        while (elapsed := time.monotonic() - start) < payload.seconds:
            _raise_if_cancelled(cancel_event)
            time.sleep(min(0.05, payload.seconds - elapsed))
        return {"waited_seconds": round(time.monotonic() - start, 4)}

    def handle(self, task: TaskRecord, cancel_signal: CancellationSignal) -> HandlerResult:
        payload = self.payload_model.model_validate(task.payload)
        return HandlerResult(output=self.execute(payload, cancel_signal))  # type: ignore[arg-type]


class ComputeHandler:
    """Count primes below a bounded limit without executing caller code."""

    task_type: Literal["compute"] = "compute"
    payload_model = ComputePayload

    def execute(
        self, payload: ComputePayload, cancel_event: multiprocessing.Event
    ) -> dict[str, Any]:
        limit = payload.number_limit or min(100_000, (payload.iterations or 1) // 10 + 2)
        prime_count = 0
        for candidate in range(2, limit + 1):
            if candidate % 100 == 0:
                _raise_if_cancelled(cancel_event)
            is_prime = all(candidate % divisor for divisor in range(2, int(candidate**0.5) + 1))
            prime_count += int(is_prime)
        return {"number_limit": limit, "prime_count": prime_count}

    def handle(self, task: TaskRecord, cancel_signal: CancellationSignal) -> HandlerResult:
        payload = self.payload_model.model_validate(task.payload)
        return HandlerResult(output=self.execute(payload, cancel_signal))  # type: ignore[arg-type]


class DataProcessingHandler:
    """Calculate simple descriptive statistics for bounded numeric input."""

    task_type: Literal["data_processing"] = "data_processing"
    payload_model = DataProcessingPayload

    def execute(
        self, payload: DataProcessingPayload, cancel_event: multiprocessing.Event
    ) -> dict[str, Any]:
        _raise_if_cancelled(cancel_event)
        values = payload.values
        if values is None:
            generator = random.Random(payload.seed)
            values = [generator.random() for _ in range(payload.size or 0)]
        _raise_if_cancelled(cancel_event)
        total = sum(values)
        return {
            "count": len(values),
            "sum": total,
            "mean": total / len(values),
            "min": min(values),
            "max": max(values),
        }

    def handle(self, task: TaskRecord, cancel_signal: CancellationSignal) -> HandlerResult:
        payload = self.payload_model.model_validate(task.payload)
        return HandlerResult(output=self.execute(payload, cancel_signal))  # type: ignore[arg-type]


builtin_registry = TaskRegistry()
builtin_registry.register(SleepHandler())
builtin_registry.register(ComputeHandler())
builtin_registry.register(DataProcessingHandler())
