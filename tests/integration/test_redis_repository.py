"""Real Redis checks; set TEST_REDIS_URL to run them outside compose."""

import os
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from uuid import uuid4

import pytest
from redis import Redis

from mec_scheduler.core.exceptions import StaleExecutionError
from mec_scheduler.domain.enums import SchedulingPolicyName, TaskStatus
from mec_scheduler.domain.models import TaskRecord, utc_now
from mec_scheduler.queue.repository import TaskRepository
from mec_scheduler.recovery.reaper import TaskLeaseReaper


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
