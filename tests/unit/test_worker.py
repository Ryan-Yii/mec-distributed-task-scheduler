import fakeredis

from mec_scheduler.core.exceptions import RedisUnavailableError
from mec_scheduler.domain.enums import SchedulingPolicyName, TaskStatus
from mec_scheduler.domain.models import TaskRecord
from mec_scheduler.events import EventType, MemoryEventSink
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
    assert repository.get_task(queued.id).attempt == 1

    runner.run_once(force_failure="forced failure")
    assert repository.get_task(queued.id).status is TaskStatus.FAILED
    assert repository.get_task(queued.id).attempt == 2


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


def test_worker_renews_lease_while_handler_runs() -> None:
    sink = MemoryEventSink()
    repository = TaskRepository(
        fakeredis.FakeRedis(decode_responses=True),
        prefix="worker-renewal",
        event_sink=sink,
        task_lease_seconds=0.2,
    )
    queued = repository.enqueue(
        TaskRecord(id="renewed-work", task_type="sleep", payload={"seconds": 0.3}),
        SchedulingPolicyName.FIFO,
    )
    runner = WorkerRunner(
        "worker-a",
        repository,
        builtin_registry,
        heartbeat_interval_seconds=1,
        lease_renew_interval_seconds=0.05,
    )

    runner.run_once()

    assert repository.get_task(queued.id).status is TaskStatus.SUCCESS
    assert EventType.LEASE_RENEWED in [event.event_type for event in sink.list_events()]


def test_worker_does_not_write_terminal_state_after_continuous_renewal_failure() -> None:
    class RenewalFailingRepository(TaskRepository):
        def renew_lease(self, task: TaskRecord) -> TaskRecord:
            raise RedisUnavailableError("injected renewal outage")

    repository = RenewalFailingRepository(
        fakeredis.FakeRedis(decode_responses=True),
        prefix="worker-renewal-failure",
        task_lease_seconds=0.1,
    )
    queued = repository.enqueue(
        TaskRecord(id="lease-lost-work", task_type="sleep", payload={"seconds": 0.5}),
        SchedulingPolicyName.FIFO,
    )
    runner = WorkerRunner(
        "worker-a",
        repository,
        builtin_registry,
        heartbeat_interval_seconds=1,
        lease_renew_interval_seconds=0.02,
    )

    runner.run_once()

    current = repository.get_task(queued.id)
    assert current.status is TaskStatus.RUNNING
    assert current.finished_at is None
