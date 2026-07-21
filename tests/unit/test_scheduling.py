from datetime import datetime, timedelta, timezone

import pytest

from mec_scheduler.domain.models import TaskRecord
from mec_scheduler.scheduling.fifo import FifoPolicy
from mec_scheduler.scheduling.priority import PriorityPolicy
from mec_scheduler.scheduling.shortest_job_first import ShortestJobFirstPolicy


def make_task(
    name: str, *, seconds: float = 1.0, priority: int = 0, created_offset: int = 0
) -> TaskRecord:
    return TaskRecord(
        id=name,
        task_type="sleep",
        payload={"seconds": seconds},
        priority=priority,
        estimated_duration_seconds=seconds,
        created_at=datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=created_offset),
    )


@pytest.mark.parametrize(
    ("policy", "expected"),
    [
        (FifoPolicy(), ["early", "late"]),
        (ShortestJobFirstPolicy(), ["short", "long"]),
        (PriorityPolicy(), ["high", "low"]),
    ],
)
def test_policies_sort_expected_primary_key(policy, expected: list[str]) -> None:
    if isinstance(policy, FifoPolicy):
        tasks = [make_task("late", created_offset=2), make_task("early", created_offset=1)]
    elif isinstance(policy, ShortestJobFirstPolicy):
        tasks = [make_task("long", seconds=5), make_task("short", seconds=1)]
    else:
        tasks = [make_task("low", priority=1), make_task("high", priority=10)]

    assert [task.id for task in policy.order(tasks)] == expected


@pytest.mark.parametrize("policy", [FifoPolicy(), ShortestJobFirstPolicy(), PriorityPolicy()])
def test_policy_order_is_stable_for_equal_primary_values(policy) -> None:
    tasks = [make_task("second", created_offset=2), make_task("first", created_offset=1)]
    if isinstance(policy, ShortestJobFirstPolicy):
        tasks = [make_task("second", seconds=1, created_offset=2), make_task("first", seconds=1)]
    if isinstance(policy, PriorityPolicy):
        tasks = [make_task("second", priority=1, created_offset=2), make_task("first", priority=1)]

    assert [task.id for task in policy.order(tasks)] == ["first", "second"]
