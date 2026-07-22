from datetime import datetime, timedelta, timezone

import pytest

from mec_scheduler.benchmarking import (
    build_task_records,
    generate_sleep_workload,
    percentile,
    summarize_records,
)
from mec_scheduler.domain.enums import TaskStatus


def test_sleep_workload_is_deterministic_and_bounded() -> None:
    first = generate_sleep_workload(task_count=4, seed=17, min_seconds=0.1, max_seconds=0.3)
    second = generate_sleep_workload(task_count=4, seed=17, min_seconds=0.1, max_seconds=0.3)

    assert first == second
    assert [item.id for item in first] == ["task-0000", "task-0001", "task-0002", "task-0003"]
    assert all(0.1 <= item.seconds <= 0.3 for item in first)


@pytest.mark.parametrize(
    ("values", "percentage", "expected"),
    [([1.0, 2.0, 3.0, 4.0], 50, 2.5), ([1.0, 2.0, 3.0, 4.0], 95, 3.85)],
)
def test_percentile_uses_documented_linear_interpolation(
    values: list[float], percentage: float, expected: float
) -> None:
    assert percentile(values, percentage) == pytest.approx(expected)


def test_benchmark_summary_uses_persisted_lifecycle_timestamps() -> None:
    records = build_task_records(
        generate_sleep_workload(task_count=2, seed=5, min_seconds=0.1, max_seconds=0.1)
    )
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    first = records[0].model_copy(
        update={
            "status": TaskStatus.SUCCESS,
            "queued_at": base,
            "started_at": base + timedelta(seconds=1),
            "finished_at": base + timedelta(seconds=3),
            "worker_id": "worker-a",
        }
    )
    second = records[1].model_copy(
        update={
            "status": TaskStatus.SUCCESS,
            "queued_at": base,
            "started_at": base + timedelta(seconds=2),
            "finished_at": base + timedelta(seconds=5),
            "worker_id": "worker-b",
        }
    )

    summary = summarize_records([first, second], elapsed_seconds=4)

    assert summary["completion_count"] == 2
    assert summary["mean_queue_wait_seconds"] == pytest.approx(1.5)
    assert summary["p95_queue_wait_seconds"] == pytest.approx(1.95)
    assert summary["mean_turnaround_seconds"] == pytest.approx(4.0)
    assert summary["throughput_tasks_per_second"] == pytest.approx(0.5)
    assert summary["per_worker_task_count"] == {"worker-a": 1, "worker-b": 1}
