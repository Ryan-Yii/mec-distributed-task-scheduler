"""Real Redis checks; set TEST_REDIS_URL to run them outside compose."""

import os
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from multiprocessing import get_context
from uuid import uuid4

import pytest
from redis import Redis

from mec_scheduler.core.exceptions import StaleExecutionError
from mec_scheduler.domain.enums import SchedulingPolicyName, TaskStatus
from mec_scheduler.domain.models import TaskRecord, utc_now
from mec_scheduler.queue.repository import TaskRepository
from mec_scheduler.recovery.reaper import TaskLeaseReaper


def _claim_in_process(redis_url: str, prefix: str, worker_id: str, output) -> None:
    repository = TaskRepository(Redis.from_url(redis_url, decode_responses=True), prefix=prefix)
    task = repository.claim_next(worker_id, SchedulingPolicyName.FIFO)
    output.put(task.id if task is not None else None)


def _recover_in_process(redis_url: str, prefix: str, output) -> None:
    repository = TaskRepository(Redis.from_url(redis_url, decode_responses=True), prefix=prefix)
    output.put(TaskLeaseReaper(repository, batch_size=10).run_once())


def _idempotent_submit_in_process(redis_url: str, prefix: str, output) -> None:
    repository = TaskRepository(Redis.from_url(redis_url, decode_responses=True), prefix=prefix)
    task = repository.enqueue_idempotent(
        TaskRecord(task_type="sleep", payload={"seconds": 0.1}),
        SchedulingPolicyName.FIFO,
        "process-request",
        retention_seconds=3600,
    )
    output.put(task.id)


@pytest.fixture
def repository() -> TaskRepository:
    url = os.getenv("TEST_REDIS_URL")
    if not url:
        pytest.skip("TEST_REDIS_URL is not configured")
    client = Redis.from_url(url, decode_responses=True)
    try:
        client.ping()
    except Exception as error:
        pytest.skip(f"test Redis unavailable: {error}")
    prefix = f"integration:{uuid4().hex}"
    return TaskRepository(client, prefix=prefix)


def test_real_redis_claim_is_exclusive(repository: TaskRepository) -> None:
    task = TaskRecord(task_type="sleep", payload={"seconds": 0.1})
    repository.enqueue(task, SchedulingPolicyName.FIFO)

    first = repository.claim_next("worker-a", SchedulingPolicyName.FIFO)
    second = repository.claim_next("worker-b", SchedulingPolicyName.FIFO)

    assert first is not None
    assert second is None


def test_real_redis_concurrent_recovery_and_fencing(repository: TaskRepository) -> None:
    repository.enqueue(
        TaskRecord(id="recover", task_type="sleep", payload={"seconds": 0.1}, max_retries=1),
        SchedulingPolicyName.FIFO,
    )
    worker_a = repository.claim_next("worker-a", SchedulingPolicyName.FIFO)
    assert worker_a is not None
    expired_at = utc_now() - timedelta(seconds=1)
    expired = worker_a.model_copy(update={"lease_expires_at": expired_at})
    repository.client.set(repository.keys.task(expired.id), expired.model_dump_json())
    repository.client.zadd(repository.keys.leases, {expired.id: expired_at.timestamp()})

    reapers = [TaskLeaseReaper(repository, batch_size=10) for _ in range(3)]
    with ThreadPoolExecutor(max_workers=3) as executor:
        recovered_counts = list(executor.map(lambda reaper: reaper.run_once(), reapers))

    assert sum(recovered_counts) == 1
    worker_b = repository.claim_next("worker-b", SchedulingPolicyName.FIFO)
    assert worker_b is not None
    completed = repository.finish_task(worker_b, TaskStatus.SUCCESS, result={"worker": "b"})
    with pytest.raises(StaleExecutionError):
        repository.finish_task(worker_a, TaskStatus.SUCCESS, result={"worker": "a"})
    assert repository.get_task(completed.id).result == {"worker": "b"}


def test_real_redis_concurrent_idempotent_submission(repository: TaskRepository) -> None:
    def submit(_: int) -> str:
        return repository.enqueue_idempotent(
            TaskRecord(task_type="sleep", payload={"seconds": 0.1}),
            SchedulingPolicyName.FIFO,
            "integration-request",
            retention_seconds=3600,
        ).id

    with ThreadPoolExecutor(max_workers=8) as executor:
        task_ids = list(executor.map(submit, range(16)))

    assert len(set(task_ids)) == 1


def test_real_redis_process_claim_and_recovery_are_exclusive(repository: TaskRepository) -> None:
    repository.enqueue(
        TaskRecord(id="process-recover", task_type="sleep", payload={"seconds": 0.1}),
        SchedulingPolicyName.FIFO,
    )
    context = get_context("spawn")
    claimed = context.Queue()
    workers = [
        context.Process(
            target=_claim_in_process,
            args=(os.environ["TEST_REDIS_URL"], repository.keys.prefix, f"worker-{index}", claimed),
        )
        for index in range(2)
    ]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(timeout=10)
        assert worker.exitcode == 0
    task_ids = [claimed.get(timeout=2) for _ in workers]
    assert task_ids.count("process-recover") == 1
    assert task_ids.count(None) == 1

    running = repository.get_task("process-recover")
    expired_at = utc_now() - timedelta(seconds=1)
    repository.client.set(
        repository.keys.task(running.id),
        running.model_copy(update={"lease_expires_at": expired_at}).model_dump_json(),
    )
    repository.client.zadd(repository.keys.leases, {running.id: expired_at.timestamp()})
    recovered = context.Queue()
    reapers = [
        context.Process(
            target=_recover_in_process,
            args=(os.environ["TEST_REDIS_URL"], repository.keys.prefix, recovered),
        )
        for _ in range(3)
    ]
    for reaper in reapers:
        reaper.start()
    for reaper in reapers:
        reaper.join(timeout=10)
        assert reaper.exitcode == 0
    assert sum(recovered.get(timeout=2) for _ in reapers) == 1
    assert repository.get_task(running.id).status is TaskStatus.QUEUED


def test_real_redis_process_idempotency_survives_lost_response(repository: TaskRepository) -> None:
    context = get_context("spawn")
    output = context.Queue()
    submitters = [
        context.Process(
            target=_idempotent_submit_in_process,
            args=(os.environ["TEST_REDIS_URL"], repository.keys.prefix, output),
        )
        for _ in range(4)
    ]
    for submitter in submitters:
        submitter.start()
    for submitter in submitters:
        submitter.join(timeout=10)
        assert submitter.exitcode == 0
    task_ids = [output.get(timeout=2) for _ in submitters]

    # Retrying after an unobserved response returns the one already created task.
    retry = repository.enqueue_idempotent(
        TaskRecord(task_type="sleep", payload={"seconds": 0.1}),
        SchedulingPolicyName.FIFO,
        "process-request",
        retention_seconds=3600,
    )
    assert len(set(task_ids)) == 1
    assert retry.id == task_ids[0]
    assert repository.queue_length() == 1
