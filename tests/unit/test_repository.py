from datetime import datetime, timedelta, timezone

import fakeredis

from mec_scheduler.domain.enums import SchedulingPolicyName, TaskStatus, WorkerState
from mec_scheduler.domain.models import TaskRecord, WorkerRecord
from mec_scheduler.queue.repository import TaskRepository


def make_repository() -> TaskRepository:
    return TaskRepository(fakeredis.FakeRedis(decode_responses=True), prefix="test")


def make_task(name: str, *, priority: int = 0, duration: float = 1, offset: int = 0) -> TaskRecord:
    return TaskRecord(
        id=name,
        task_type="sleep",
        payload={"seconds": 0.1},
        priority=priority,
        estimated_duration_seconds=duration,
        created_at=datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=offset),
    )


def test_task_can_be_saved_and_read() -> None:
    repository = make_repository()
    saved = repository.enqueue(make_task("one"), SchedulingPolicyName.FIFO)

    assert repository.get_task("one") == saved
    assert saved.status is TaskStatus.QUEUED
    assert repository.queue_length() == 1


def test_claim_applies_current_policy_instead_of_enqueue_score() -> None:
    repository = make_repository()
    repository.enqueue(make_task("long", duration=10), SchedulingPolicyName.FIFO)
    repository.enqueue(make_task("short", duration=1, offset=1), SchedulingPolicyName.FIFO)

    claimed = repository.claim_next("worker-a", SchedulingPolicyName.SHORTEST_JOB_FIRST)

    assert claimed is not None
    assert claimed.id == "short"
    assert claimed.status is TaskStatus.RUNNING
    assert claimed.worker_id == "worker-a"


def test_two_workers_cannot_claim_the_same_task() -> None:
    repository = make_repository()
    repository.enqueue(make_task("only"), SchedulingPolicyName.FIFO)

    first = repository.claim_next("worker-a", SchedulingPolicyName.FIFO)
    second = repository.claim_next("worker-b", SchedulingPolicyName.FIFO)

    assert first is not None
    assert second is None


def test_worker_heartbeat_and_offline_calculation() -> None:
    repository = make_repository()
    worker = WorkerRecord(worker_id="worker-a", state=WorkerState.IDLE)
    repository.save_worker(worker)

    views = repository.list_workers(offline_after_seconds=5)

    assert views[0].online is True
    stale = worker.model_copy(
        update={"last_heartbeat_at": datetime.now(timezone.utc) - timedelta(seconds=10)}
    )
    repository.save_worker(stale)
    assert repository.list_workers(offline_after_seconds=5)[0].online is False


def test_retry_requeues_with_error_history() -> None:
    repository = make_repository()
    repository.enqueue(make_task("retry"), SchedulingPolicyName.FIFO)
    running = repository.claim_next("worker-a", SchedulingPolicyName.FIFO)
    assert running is not None

    retry = repository.retry_task(running, "EXECUTION_ERROR", "boom")

    assert retry.retry_count == 1
    assert retry.status is TaskStatus.QUEUED
    assert retry.errors[-1].message == "boom"


def test_empty_stats_are_finite() -> None:
    stats = make_repository().stats(offline_after_seconds=5)

    assert stats.total_tasks == 0
    assert stats.success_rate == 0
    assert stats.average_wait_seconds == 0
    assert stats.average_execution_seconds == 0
