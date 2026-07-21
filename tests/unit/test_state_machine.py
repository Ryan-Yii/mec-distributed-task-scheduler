from datetime import datetime, timezone

import pytest

from mec_scheduler.domain.enums import TaskStatus
from mec_scheduler.domain.models import TaskRecord
from mec_scheduler.domain.state_machine import InvalidTaskTransition, transition_task


def make_task(status: TaskStatus = TaskStatus.PENDING) -> TaskRecord:
    now = datetime.now(timezone.utc)
    return TaskRecord(
        task_type="sleep",
        payload={"seconds": 0.1},
        status=status,
        created_at=now,
        queued_at=now if status is TaskStatus.QUEUED else None,
    )


def test_allows_main_lifecycle_transitions() -> None:
    task = make_task()
    task = transition_task(task, TaskStatus.QUEUED)
    task = transition_task(task, TaskStatus.RUNNING, worker_id="worker-a")
    task = transition_task(task, TaskStatus.SUCCESS, result={"waited_seconds": 0.1})

    assert task.status is TaskStatus.SUCCESS
    assert task.worker_id == "worker-a"
    assert task.finished_at is not None


def test_rejects_invalid_transition() -> None:
    with pytest.raises(InvalidTaskTransition):
        transition_task(make_task(), TaskStatus.SUCCESS)


def test_running_task_can_be_requeued_for_retry() -> None:
    running = transition_task(transition_task(make_task(), TaskStatus.QUEUED), TaskStatus.RUNNING)
    retry = transition_task(running, TaskStatus.QUEUED)

    assert retry.status is TaskStatus.QUEUED
    assert retry.queued_at is not None


def test_cancel_request_is_only_immediate_before_running() -> None:
    queued = transition_task(make_task(), TaskStatus.QUEUED)
    assert transition_task(queued, TaskStatus.CANCELLED).status is TaskStatus.CANCELLED
