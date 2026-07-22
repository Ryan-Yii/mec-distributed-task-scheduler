"""Deterministic workload and metric helpers for scheduler policy benchmarks."""

from __future__ import annotations

import math
import random
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from mec_scheduler.domain.enums import TaskStatus
from mec_scheduler.domain.models import TaskRecord


@dataclass(frozen=True)
class WorkloadItem:
    """One fixed safe task specification shared by every policy run."""

    id: str
    seconds: float
    priority: int
    estimated_duration_seconds: float


def generate_sleep_workload(
    *,
    task_count: int,
    seed: int,
    min_seconds: float,
    max_seconds: float,
) -> list[WorkloadItem]:
    """Generate a deterministic bounded sleep workload."""
    if task_count < 1:
        raise ValueError("task_count must be at least 1")
    if min_seconds < 0.1 or max_seconds > 30 or min_seconds > max_seconds:
        raise ValueError("durations must satisfy 0.1 <= min_seconds <= max_seconds <= 30")

    generator = random.Random(seed)
    return [
        WorkloadItem(
            id=f"task-{index:04d}",
            seconds=round(generator.uniform(min_seconds, max_seconds), 3),
            priority=generator.randint(0, 10),
            estimated_duration_seconds=round(generator.uniform(min_seconds, max_seconds), 3),
        )
        for index in range(task_count)
    ]


def build_task_records(workload: list[WorkloadItem]) -> list[TaskRecord]:
    """Create reproducible records with stable IDs and tie-breaking timestamps."""
    origin = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return [
        TaskRecord(
            id=item.id,
            task_type="sleep",
            payload={"seconds": item.seconds},
            priority=item.priority,
            estimated_duration_seconds=item.estimated_duration_seconds,
            timeout_seconds=35,
            max_retries=0,
            created_at=origin + timedelta(microseconds=index),
        )
        for index, item in enumerate(workload)
    ]


def percentile(values: list[float], percentage: float) -> float | None:
    """Return a linearly interpolated percentile, or None for no observations."""
    if not 0 <= percentage <= 100:
        raise ValueError("percentage must be between 0 and 100")
    if not values:
        return None

    ordered = sorted(values)
    position = (len(ordered) - 1) * percentage / 100
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    fraction = position - lower
    return ordered[lower] + (ordered[upper] - ordered[lower]) * fraction


def summarize_records(records: list[TaskRecord], elapsed_seconds: float) -> dict[str, Any]:
    """Calculate only metrics directly derivable from persisted lifecycle timestamps."""
    terminal_statuses = {TaskStatus.SUCCESS, TaskStatus.FAILED, TaskStatus.CANCELLED}
    completed = [task for task in records if task.status in terminal_statuses]
    waits = [
        (task.started_at - task.queued_at).total_seconds()
        for task in completed
        if task.started_at is not None and task.queued_at is not None
    ]
    turnarounds = [
        (task.finished_at - task.queued_at).total_seconds()
        for task in completed
        if task.finished_at is not None and task.queued_at is not None
    ]
    worker_counts = Counter(task.worker_id for task in completed if task.worker_id)
    timeout_count = sum(
        any(error.code == "TASK_TIMEOUT" for error in task.errors)
        or (task.error is not None and task.error.code == "TASK_TIMEOUT")
        for task in records
    )

    return {
        "task_count": len(records),
        "completion_count": len(completed),
        "success_count": sum(task.status is TaskStatus.SUCCESS for task in records),
        "failed_count": sum(task.status is TaskStatus.FAILED for task in records),
        "cancelled_count": sum(task.status is TaskStatus.CANCELLED for task in records),
        "retry_count": sum(task.retry_count for task in records),
        "timeout_count": timeout_count,
        "throughput_tasks_per_second": (
            len(completed) / elapsed_seconds if elapsed_seconds > 0 else None
        ),
        "mean_queue_wait_seconds": sum(waits) / len(waits) if waits else None,
        "p50_queue_wait_seconds": percentile(waits, 50),
        "p95_queue_wait_seconds": percentile(waits, 95),
        "mean_turnaround_seconds": sum(turnarounds) / len(turnarounds) if turnarounds else None,
        "p95_turnaround_seconds": percentile(turnarounds, 95),
        "per_worker_task_count": dict(sorted(worker_counts.items())),
    }


def workload_rows(workload: list[WorkloadItem]) -> list[dict[str, Any]]:
    """Serialize workload values without exposing implementation-only details."""
    return [asdict(item) for item in workload]
