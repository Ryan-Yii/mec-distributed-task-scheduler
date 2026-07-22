"""Deterministic workload and metric helpers for scheduler policy benchmarks."""

from __future__ import annotations

import math
import random
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlsplit

from mec_scheduler.domain.enums import SchedulingPolicyName, TaskStatus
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


def sanitized_redis_connection(redis_url: str) -> dict[str, int | str]:
    """Record Redis settings without exporting a host name or credentials."""
    parsed = urlsplit(redis_url)
    return {
        "scheme": parsed.scheme or "redis",
        "port": parsed.port or 6379,
        "database": (parsed.path or "/0").lstrip("/"),
    }


def environment_metadata(run_metadata: dict[str, Any]) -> dict[str, Any]:
    """Export required local facts without a namespace or connection identifier."""
    workload = dict(run_metadata["workload"])
    return {
        "date_utc": str(run_metadata["started_at"]).split("T", maxsplit=1)[0],
        "environment_type": "local isolated Redis benchmark",
        "git_revision": run_metadata["git_revision"],
        "platform": run_metadata["platform"],
        "python": run_metadata["python"],
        "docker_version": run_metadata["docker_version"],
        "redis_version": run_metadata["redis_version"],
        "worker_count": workload["worker_count"],
        "benchmark_seed": workload["seed"],
        "task_count": workload["task_count"],
        "task_type": workload["task_type"],
        "duration_seconds": {
            "minimum": workload["min_seconds"],
            "maximum": workload["max_seconds"],
        },
        "policies": run_metadata["policies"],
        "interpretation": run_metadata["interpretation"],
    }


def benchmark_policy_prefix(namespace: str, policy: SchedulingPolicyName) -> str:
    """Build a namespaced benchmark prefix that cannot overlap normal scheduler keys."""
    if not namespace.startswith("benchmark:"):
        raise ValueError("benchmark namespaces must start with 'benchmark:'")
    return f"{namespace}:{policy.value}"


def delete_benchmark_namespace(client: Any, prefix: str) -> None:
    """Delete only one explicitly namespaced benchmark's keys."""
    if not prefix.startswith("benchmark:"):
        raise ValueError("refusing to delete a non-benchmark Redis namespace")
    keys = list(client.scan_iter(match=f"{prefix}:*"))
    if keys:
        client.delete(*keys)


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def _assert_finite(value: Any, label: str) -> None:
    if isinstance(value, float):
        _require(math.isfinite(value), f"{label} must be finite")
    elif isinstance(value, dict):
        for key, item in value.items():
            _assert_finite(item, f"{label}.{key}")
    elif isinstance(value, list):
        for index, item in enumerate(value):
            _assert_finite(item, f"{label}[{index}]")


def _same_value(actual: Any, expected: Any) -> bool:
    if actual is None or expected is None:
        return actual is expected
    if isinstance(actual, (int, float)) and isinstance(expected, (int, float)):
        return math.isclose(float(actual), float(expected), rel_tol=1e-9, abs_tol=1e-9)
    return actual == expected


def validate_benchmark_export(
    *,
    workload_payload: list[dict[str, Any]],
    summary_payload: dict[str, Any],
    task_records_payload: dict[str, list[dict[str, Any]]],
) -> None:
    """Verify that committed benchmark outputs are complete and reproducible from raw records."""
    workload = [WorkloadItem(**item) for item in workload_payload]
    expected_ids = {item.id for item in workload}
    expected_by_id = {item.id: item for item in workload}
    policies = summary_payload.get("policies")
    _require(isinstance(policies, list), "summary must contain a policies list")
    expected_policies = {policy.value for policy in SchedulingPolicyName}
    summaries = {str(item.get("policy")): item for item in policies if isinstance(item, dict)}
    _require(
        set(summaries) == expected_policies,
        "summary policies do not match the benchmark suite",
    )
    _require(
        set(task_records_payload) == expected_policies,
        "raw-record policies do not match the suite",
    )

    metric_fields = (
        "task_count",
        "completion_count",
        "success_count",
        "failed_count",
        "cancelled_count",
        "retry_count",
        "timeout_count",
        "throughput_tasks_per_second",
        "mean_queue_wait_seconds",
        "p50_queue_wait_seconds",
        "p95_queue_wait_seconds",
        "mean_turnaround_seconds",
        "p95_turnaround_seconds",
        "per_worker_task_count",
    )
    for policy in sorted(expected_policies):
        summary = summaries[policy]
        records = [TaskRecord.model_validate(record) for record in task_records_payload[policy]]
        _require(len(records) == len(workload), f"{policy} has an unexpected task count")
        _require(
            {record.id for record in records} == expected_ids,
            f"{policy} task IDs differ from workload",
        )
        for record in records:
            item = expected_by_id[record.id]
            _require(
                record.payload == {"seconds": item.seconds},
                f"{policy} changed {record.id} duration",
            )
            _require(record.priority == item.priority, f"{policy} changed {record.id} priority")
            _require(
                record.estimated_duration_seconds == item.estimated_duration_seconds,
                f"{policy} changed {record.id} estimated duration",
            )
            _require(record.queued_at is not None, f"{policy} has a task without queued_at")
            _require(record.started_at is not None, f"{policy} has a task without started_at")
            _require(record.finished_at is not None, f"{policy} has a task without finished_at")
            _require(
                record.queued_at <= record.started_at <= record.finished_at,
                f"{policy} has invalid timestamps",
            )
            _require(record.status is TaskStatus.SUCCESS, f"{policy} contains a non-success task")

        elapsed = summary.get("elapsed_seconds")
        _require(
            isinstance(elapsed, (int, float)) and elapsed > 0,
            f"{policy} has invalid elapsed time",
        )
        reconstructed = summarize_records(records, float(elapsed))
        _assert_finite(summary, f"summary.{policy}")
        for field in metric_fields:
            _require(field in summary, f"{policy} summary omits {field}")
            _require(
                _same_value(summary[field], reconstructed[field]),
                f"{policy} summary field {field} cannot be reconstructed from raw records",
            )
