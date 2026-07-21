import fakeredis

from mec_scheduler.domain.enums import SchedulingPolicyName, TaskStatus
from mec_scheduler.domain.models import TaskRecord
from mec_scheduler.queue.repository import TaskRepository
from mec_scheduler.tasks.builtin import builtin_registry
from mec_scheduler.worker.runner import WorkerRunner


def test_worker_retries_then_fails_when_attempts_are_exhausted() -> None:
    repository = TaskRepository(fakeredis.FakeRedis(decode_responses=True), prefix="test")
    queued = repository.enqueue(
        TaskRecord(
            id="bad-task",
            task_type="sleep",
            payload={"seconds": 0.1},
            max_retries=1,
            timeout_seconds=1,
        ),
        SchedulingPolicyName.FIFO,
    )
    runner = WorkerRunner("worker-a", repository, builtin_registry, heartbeat_interval_seconds=1)

    runner.run_once(force_failure="forced failure")
    assert repository.get_task(queued.id).status is TaskStatus.QUEUED
    assert repository.get_task(queued.id).retry_count == 1

    runner.run_once(force_failure="forced failure")
    assert repository.get_task(queued.id).status is TaskStatus.FAILED


def test_worker_registers_and_completes_task() -> None:
    repository = TaskRepository(fakeredis.FakeRedis(decode_responses=True), prefix="test")
    queued = repository.enqueue(
        TaskRecord(id="work", task_type="compute", payload={"number_limit": 10}),
        SchedulingPolicyName.FIFO,
    )
    runner = WorkerRunner("worker-a", repository, builtin_registry, heartbeat_interval_seconds=1)

    runner.run_once()

    task = repository.get_task(queued.id)
    assert task.status is TaskStatus.SUCCESS
    assert task.result is not None
    worker = repository.get_worker("worker-a")
    assert worker is not None
    assert worker.completed_tasks == 1
