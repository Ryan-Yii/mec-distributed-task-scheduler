import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

import fakeredis
import pytest

from mec_scheduler.core.config import Settings
from mec_scheduler.core.exceptions import RedisUnavailableError, StaleExecutionError
from mec_scheduler.domain.enums import SchedulingPolicyName, TaskStatus
from mec_scheduler.domain.models import TaskRecord, utc_now
from mec_scheduler.events import EventType, MemoryEventSink
from mec_scheduler.queue.repository import TaskRepository
from mec_scheduler.recovery.reaper import TaskLeaseReaper


def make_repository(
    prefix: str = "lease", *, max_retries: int = 1, sink=None
) -> tuple[TaskRepository, TaskRecord]:
    repository = TaskRepository(
        fakeredis.FakeRedis(decode_responses=True),
        prefix=prefix,
        event_sink=sink,
        task_lease_seconds=30,
    )
    task = repository.enqueue(
        TaskRecord(
            id=f"{prefix}-task",
            task_type="sleep",
            payload={"seconds": 0.1},
            max_retries=max_retries,
            run_id="run-lease",
        ),
        SchedulingPolicyName.FIFO,
    )
    return repository, task


def expire(repository: TaskRepository, task: TaskRecord) -> TaskRecord:
    expired_at = utc_now() - timedelta(seconds=1)
    expired = task.model_copy(update={"lease_expires_at": expired_at})
    repository.client.set(repository.keys.task(task.id), expired.model_dump_json())
    repository.client.zadd(repository.keys.leases, {task.id: expired_at.timestamp()})
    return expired


def test_settings_validate_lease_intervals() -> None:
    settings = Settings(task_lease_seconds=10, task_lease_renew_interval_seconds=3)
    assert settings.recovery_scan_interval_seconds > 0
    assert settings.recovery_batch_size > 0

    with pytest.raises(ValueError, match="renew interval"):
        Settings(task_lease_seconds=10, task_lease_renew_interval_seconds=10)
    with pytest.raises(ValueError):
        Settings(recovery_scan_interval_seconds=0)


def test_claim_creates_unique_token_and_one_based_attempt() -> None:
    repository, _ = make_repository()

    first = repository.claim_next("worker-a", SchedulingPolicyName.FIFO)

    assert first is not None
    assert first.attempt == 1
    assert first.execution_token is not None
    assert first.claimed_at is not None
    assert first.last_renewed_at == first.claimed_at
    assert first.lease_expires_at is not None
    assert repository.client.zscore(repository.keys.leases, first.id) is not None

    expire(repository, first)
    assert TaskLeaseReaper(repository, batch_size=10).run_once() == 1
    second = repository.claim_next("worker-b", SchedulingPolicyName.FIFO)
    assert second is not None
    assert second.attempt == 2
    assert second.execution_token != first.execution_token


def test_only_current_worker_and_token_can_renew() -> None:
    repository, _ = make_repository()
    running = repository.claim_next("worker-a", SchedulingPolicyName.FIFO)
    assert running is not None

    renewed = repository.renew_lease(running)
    assert renewed.last_renewed_at >= running.last_renewed_at
    with pytest.raises(StaleExecutionError):
        repository.renew_lease(running.model_copy(update={"execution_token": "stale"}))
    with pytest.raises(StaleExecutionError):
        repository.renew_lease(running.model_copy(update={"worker_id": "worker-b"}))


def test_expired_task_requeues_then_exhausts_without_double_increment() -> None:
    repository, _ = make_repository(max_retries=1)
    first = repository.claim_next("worker-a", SchedulingPolicyName.FIFO)
    assert first is not None
    expire(repository, first)

    reaper = TaskLeaseReaper(repository, batch_size=10)
    assert reaper.run_once() == 1
    assert reaper.run_once() == 0
    queued = repository.get_task(first.id)
    assert queued.status is TaskStatus.QUEUED
    assert queued.attempt == 1
    assert queued.retry_count == 1
    assert queued.error.code == "lease_expired"
    assert repository.queue_length() == 1

    second = repository.claim_next("worker-b", SchedulingPolicyName.FIFO)
    assert second is not None
    expire(repository, second)
    assert reaper.run_once() == 1
    failed = repository.get_task(second.id)
    assert failed.status is TaskStatus.FAILED
    assert failed.attempt == 2
    assert failed.retry_count == 1
    assert failed.execution_token is None
    assert repository.queue_length() == 0
    assert repository.client.zscore(repository.keys.leases, second.id) is None


@pytest.mark.parametrize(
    ("max_retries", "expected_attempts"),
    [(0, [1]), (1, [1, 2]), (2, [1, 2, 3])],
)
def test_recovery_attempt_limit_matches_max_retries(
    max_retries: int, expected_attempts: list[int]
) -> None:
    repository, _ = make_repository(prefix=f"attempt-limit-{max_retries}", max_retries=max_retries)
    reaper = TaskLeaseReaper(repository, batch_size=10)

    observed = []
    for expected_attempt in expected_attempts:
        running = repository.claim_next("worker", SchedulingPolicyName.FIFO)
        assert running is not None
        assert running.attempt == expected_attempt
        observed.append(running.attempt)
        expire(repository, running)
        assert reaper.run_once() == 1

    assert observed == expected_attempts
    assert repository.get_task(running.id).status is TaskStatus.FAILED
    assert repository.queue_length() == 0


@pytest.mark.parametrize("reaper_count", [2, 3])
def test_concurrent_reapers_recover_once(reaper_count: int) -> None:
    repository, _ = make_repository(prefix=f"reapers-{reaper_count}")
    running = repository.claim_next("worker-a", SchedulingPolicyName.FIFO)
    assert running is not None
    expire(repository, running)

    reapers = [TaskLeaseReaper(repository, batch_size=10) for _ in range(reaper_count)]
    with ThreadPoolExecutor(max_workers=reaper_count) as executor:
        results = list(executor.map(lambda reaper: reaper.run_once(), reapers))

    assert sum(results) == 1
    recovered = repository.get_task(running.id)
    assert recovered.status is TaskStatus.QUEUED
    assert recovered.retry_count == 1
    assert repository.queue_length() == 1


@pytest.mark.parametrize("operation", ["success", "failed", "retry", "cancelled", "renew"])
def test_stale_worker_operations_are_fenced_after_recovery(operation: str) -> None:
    repository, _ = make_repository(prefix=f"stale-{operation}", max_retries=2)
    worker_a = repository.claim_next("worker-a", SchedulingPolicyName.FIFO)
    assert worker_a is not None
    expire(repository, worker_a)
    TaskLeaseReaper(repository, batch_size=10).run_once()
    worker_b = repository.claim_next("worker-b", SchedulingPolicyName.FIFO)
    assert worker_b is not None

    with pytest.raises(StaleExecutionError):
        if operation == "success":
            repository.finish_task(worker_a, TaskStatus.SUCCESS, result={"worker": "a"})
        elif operation == "failed":
            repository.finish_task(
                worker_a,
                TaskStatus.FAILED,
                error_code="late",
                error_message="late failure",
            )
        elif operation == "retry":
            repository.retry_task(worker_a, "late", "late retry")
        elif operation == "cancelled":
            repository.finish_task(worker_a, TaskStatus.CANCELLED)
        else:
            repository.renew_lease(worker_a)

    current = repository.get_task(worker_b.id)
    assert current.worker_id == "worker-b"
    assert current.execution_token == worker_b.execution_token
    assert current.status is TaskStatus.RUNNING


def test_worker_b_terminal_state_rejects_late_worker_a_result() -> None:
    repository, _ = make_repository(prefix="fence-terminal", max_retries=2)
    worker_a = repository.claim_next("worker-a", SchedulingPolicyName.FIFO)
    assert worker_a is not None
    expire(repository, worker_a)
    TaskLeaseReaper(repository, batch_size=10).run_once()
    worker_b = repository.claim_next("worker-b", SchedulingPolicyName.FIFO)
    assert worker_b is not None
    completed = repository.finish_task(worker_b, TaskStatus.SUCCESS, result={"worker": "b"})

    with pytest.raises(StaleExecutionError):
        repository.finish_task(worker_a, TaskStatus.SUCCESS, result={"worker": "a"})

    assert repository.get_task(completed.id).result == {"worker": "b"}


def test_cancellation_and_recovery_produce_one_cancelled_terminal() -> None:
    sink = MemoryEventSink()
    repository, _ = make_repository(prefix="cancel-recovery", sink=sink)
    running = repository.claim_next("worker-a", SchedulingPolicyName.FIFO)
    assert running is not None
    repository.request_cancel(running.id)
    expire(repository, repository.get_task(running.id))

    assert TaskLeaseReaper(repository, batch_size=10).run_once() == 1
    cancelled = repository.get_task(running.id)
    assert cancelled.status is TaskStatus.CANCELLED
    assert repository.queue_length() == 0
    terminal = [
        event
        for event in sink.list_events()
        if event.event_type
        in {EventType.TASK_COMPLETED, EventType.TASK_FAILED, EventType.TASK_CANCELLED}
    ]
    assert [event.event_type for event in terminal] == [EventType.TASK_CANCELLED]


def test_cancellation_and_recovery_race_finishes_cancelled_once() -> None:
    sink = MemoryEventSink()
    repository, _ = make_repository(prefix="cancel-recovery-race", sink=sink)
    running = repository.claim_next("worker-a", SchedulingPolicyName.FIFO)
    assert running is not None
    expire(repository, running)

    def cancel() -> None:
        repository.request_cancel(running.id)

    with ThreadPoolExecutor(max_workers=2) as executor:
        cancel_future = executor.submit(cancel)
        recover_future = executor.submit(TaskLeaseReaper(repository, batch_size=10).run_once)
    cancel_future.result()
    recover_future.result()

    current = repository.get_task(running.id)
    assert current.status is TaskStatus.CANCELLED
    assert repository.queue_length() == 0
    terminal = [
        event.event_type
        for event in sink.list_events()
        if event.event_type
        in {EventType.TASK_COMPLETED, EventType.TASK_FAILED, EventType.TASK_CANCELLED}
    ]
    assert terminal == [EventType.TASK_CANCELLED]


@pytest.mark.parametrize("worker_operation", ["completion", "timeout"])
def test_worker_operation_and_expiry_race_has_one_core_winner(worker_operation: str) -> None:
    repository, _ = make_repository(prefix=f"boundary-{worker_operation}", max_retries=1)
    running = repository.claim_next("worker-a", SchedulingPolicyName.FIFO)
    assert running is not None
    expire(repository, running)

    def worker_write() -> str:
        try:
            if worker_operation == "completion":
                repository.finish_task(running, TaskStatus.SUCCESS, result={"ok": True})
            else:
                repository.retry_task(running, "TASK_TIMEOUT", "timed out")
            return "worker"
        except StaleExecutionError:
            return "fenced"

    with ThreadPoolExecutor(max_workers=2) as executor:
        worker_future = executor.submit(worker_write)
        reaper_future = executor.submit(TaskLeaseReaper(repository, batch_size=10).run_once)
    assert worker_future.result() == "fenced"
    assert reaper_future.result() == 1
    assert repository.get_task(running.id).status is TaskStatus.QUEUED
    assert repository.queue_length() == 1


def test_redis_unavailable_renewal_is_explicit() -> None:
    server = fakeredis.FakeServer()
    client = fakeredis.FakeRedis(server=server, decode_responses=True)
    repository = TaskRepository(client, prefix="redis-down", task_lease_seconds=30)
    repository.enqueue(
        TaskRecord(id="redis-down-task", task_type="sleep", payload={"seconds": 0.1}),
        SchedulingPolicyName.FIFO,
    )
    running = repository.claim_next("worker-a", SchedulingPolicyName.FIFO)
    assert running is not None
    server.connected = False

    with pytest.raises(RedisUnavailableError):
        repository.renew_lease(running)


def test_reaper_continues_after_temporary_redis_failure(caplog) -> None:
    class FlakyRepository:
        def __init__(self) -> None:
            self.calls = 0

        def recover_expired_tasks(self, batch_size: int):
            self.calls += 1
            if self.calls == 1:
                raise RedisUnavailableError("temporary outage")
            return []

    repository = FlakyRepository()
    stop = threading.Event()

    def sleeper(_: float) -> None:
        if repository.calls >= 2:
            stop.set()

    reaper = TaskLeaseReaper(
        repository,  # type: ignore[arg-type]
        batch_size=10,
        scan_interval_seconds=0.1,
        sleeper=sleeper,
    )
    reaper.run_forever(stop)

    assert repository.calls == 2
    assert "Redis is unavailable" in caplog.text


def test_legacy_running_json_is_not_automatically_recovered() -> None:
    repository = TaskRepository(
        fakeredis.FakeRedis(decode_responses=True), prefix="legacy", task_lease_seconds=30
    )
    legacy = TaskRecord.model_validate_json(
        '{"id":"legacy-task","task_type":"sleep","payload":{"seconds":0.1},'
        '"status":"RUNNING","worker_id":"legacy-worker"}'
    )
    repository.save_task(legacy)

    assert legacy.attempt == 0
    assert legacy.execution_token is None
    assert legacy.is_legacy_unleased is True
    assert TaskLeaseReaper(repository, batch_size=10).run_once() == 0
    assert repository.get_task(legacy.id).status is TaskStatus.RUNNING


def test_event_failure_does_not_rollback_recovery(caplog) -> None:
    sink = MemoryEventSink(fail_writes=True)
    repository, _ = make_repository(prefix="recovery-event-failure", sink=sink)
    running = repository.claim_next("worker-a", SchedulingPolicyName.FIFO)
    assert running is not None
    expire(repository, running)

    assert TaskLeaseReaper(repository, batch_size=10).run_once() == 1
    assert repository.get_task(running.id).status is TaskStatus.QUEUED
    assert "event delivery failed after core state commit" in caplog.text


def test_corrupt_expired_task_does_not_block_later_recovery(caplog) -> None:
    repository, _ = make_repository(prefix="corrupt-lease")
    first = repository.claim_next("worker-a", SchedulingPolicyName.FIFO)
    assert first is not None
    second_task = repository.enqueue(
        TaskRecord(
            id="corrupt-lease-second",
            task_type="sleep",
            payload={"seconds": 0.1},
            max_retries=1,
            run_id="run-lease",
        ),
        SchedulingPolicyName.FIFO,
    )
    second = repository.claim_next("worker-b", SchedulingPolicyName.FIFO)
    assert second is not None and second.id == second_task.id
    expire(repository, first)
    expire(repository, second)
    repository.client.set(repository.keys.task(first.id), "{not valid json")

    assert TaskLeaseReaper(repository, batch_size=10).run_once() == 1
    assert repository.get_task(second.id).status is TaskStatus.QUEUED
    assert repository.client.zscore(repository.keys.leases, first.id) is None
    assert "invalid lease-indexed task" in caplog.text
