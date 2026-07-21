"""Real Redis checks; set TEST_REDIS_URL to run them outside compose."""

import os
from uuid import uuid4

import pytest
from redis import Redis

from mec_scheduler.domain.enums import SchedulingPolicyName
from mec_scheduler.domain.models import TaskRecord
from mec_scheduler.queue.repository import TaskRepository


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
