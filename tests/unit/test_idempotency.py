from concurrent.futures import ThreadPoolExecutor

import fakeredis
import pytest

from mec_scheduler.core.exceptions import IdempotencyConflictError, RedisUnavailableError
from mec_scheduler.domain.enums import SchedulingPolicyName, TaskStatus
from mec_scheduler.domain.models import TaskRecord
from mec_scheduler.queue.repository import TaskRepository, submission_fingerprint


def make_task(*, seconds: float = 0.1) -> TaskRecord:
    return TaskRecord(
        task_type="sleep",
        payload={"seconds": seconds},
        priority=2,
        estimated_duration_seconds=seconds,
        timeout_seconds=10,
        max_retries=1,
    )


def test_fingerprint_is_canonical_and_excludes_generated_fields() -> None:
    first = make_task()
    second = make_task().model_copy(update={"payload": {"seconds": 0.1}})

    assert first.id != second.id
    assert submission_fingerprint(first) == submission_fingerprint(second)


def test_serial_idempotent_submission_returns_same_task() -> None:
    repository = TaskRepository(fakeredis.FakeRedis(decode_responses=True), prefix="idempotent")

    first = repository.enqueue_idempotent(
        make_task(), SchedulingPolicyName.FIFO, "request-1", retention_seconds=3600
    )
    second = repository.enqueue_idempotent(
        make_task(), SchedulingPolicyName.FIFO, "request-1", retention_seconds=3600
    )

    assert first.id == second.id
    assert repository.queue_length() == 1
    assert (
        sum(event.event_type.value == "task_submitted" for event in repository.list_events()) == 1
    )
    keys = repository.client.keys(f"{repository.keys.prefix}:idempotency:*")
    assert len(keys) == 1
    assert "request-1" not in keys[0]
    assert repository.client.ttl(keys[0]) == -1


def test_active_idempotency_index_does_not_expire_before_terminal_state() -> None:
    repository = TaskRepository(fakeredis.FakeRedis(decode_responses=True), prefix="active-key")
    first = repository.enqueue_idempotent(
        make_task(), SchedulingPolicyName.FIFO, "active-request", retention_seconds=60
    )
    index_key = repository.keys.idempotency(
        __import__("hashlib").sha256(b"active-request").hexdigest()
    )

    # The active task, not a wall-clock TTL, owns the idempotency reservation.
    assert repository.client.ttl(index_key) == -1
    running = repository.claim_next("worker-a", SchedulingPolicyName.FIFO)
    assert running is not None
    assert (
        repository.enqueue_idempotent(
            make_task(), SchedulingPolicyName.FIFO, "active-request", retention_seconds=60
        ).id
        == first.id
    )

    repository.finish_task(running, TaskStatus.SUCCESS, result={"ok": True})
    assert 0 < repository.client.ttl(index_key) <= 60


def test_missing_task_referenced_by_idempotency_index_is_repaired() -> None:
    repository = TaskRepository(fakeredis.FakeRedis(decode_responses=True), prefix="stale-index")
    first = repository.enqueue_idempotent(
        make_task(), SchedulingPolicyName.FIFO, "stale-request", retention_seconds=60
    )
    repository.client.delete(repository.keys.task(first.id))

    repaired = repository.enqueue_idempotent(
        make_task(), SchedulingPolicyName.FIFO, "stale-request", retention_seconds=60
    )

    assert repaired.id != first.id
    assert repository.get_task(repaired.id).status is TaskStatus.QUEUED
    assert repository.queue_length() == 1


def test_malformed_task_referenced_by_idempotency_index_is_repaired() -> None:
    repository = TaskRepository(fakeredis.FakeRedis(decode_responses=True), prefix="invalid-index")
    first = repository.enqueue_idempotent(
        make_task(), SchedulingPolicyName.FIFO, "invalid-request", retention_seconds=60
    )
    repository.client.set(repository.keys.task(first.id), "{invalid")

    repaired = repository.enqueue_idempotent(
        make_task(), SchedulingPolicyName.FIFO, "invalid-request", retention_seconds=60
    )

    assert repaired.id != first.id
    assert repository.get_task(repaired.id).status is TaskStatus.QUEUED


def test_idempotent_submit_preflights_redis_key_types() -> None:
    repository = TaskRepository(fakeredis.FakeRedis(decode_responses=True), prefix="wrong-type")
    repository.client.set(repository.keys.tasks, "not-a-set")

    with pytest.raises(RedisUnavailableError, match="unexpected Redis key type"):
        repository.enqueue_idempotent(
            make_task(), SchedulingPolicyName.FIFO, "wrong-type-request", retention_seconds=60
        )

    assert repository.client.zcard(repository.keys.queue) == 0
    assert repository.client.keys(f"{repository.keys.prefix}:task:*") == []


def test_same_key_with_different_request_conflicts() -> None:
    repository = TaskRepository(fakeredis.FakeRedis(decode_responses=True), prefix="conflict")
    repository.enqueue_idempotent(
        make_task(seconds=0.1), SchedulingPolicyName.FIFO, "same-key", retention_seconds=3600
    )

    with pytest.raises(IdempotencyConflictError):
        repository.enqueue_idempotent(
            make_task(seconds=0.2), SchedulingPolicyName.FIFO, "same-key", retention_seconds=3600
        )
    assert repository.queue_length() == 1


def test_concurrent_same_key_creates_one_task() -> None:
    repository = TaskRepository(
        fakeredis.FakeRedis(decode_responses=True), prefix="concurrent-idempotent"
    )

    def submit(_: int) -> str:
        return repository.enqueue_idempotent(
            make_task(), SchedulingPolicyName.FIFO, "concurrent-key", retention_seconds=3600
        ).id

    with ThreadPoolExecutor(max_workers=10) as executor:
        task_ids = list(executor.map(submit, range(20)))

    assert len(set(task_ids)) == 1
    assert repository.queue_length() == 1
    tasks, total = repository.list_tasks(limit=100)
    assert total == 1
    assert tasks[0].id == task_ids[0]


def test_concurrent_same_key_different_payload_has_one_winner() -> None:
    repository = TaskRepository(
        fakeredis.FakeRedis(decode_responses=True), prefix="concurrent-conflict"
    )

    def submit(seconds: float) -> str:
        try:
            return repository.enqueue_idempotent(
                make_task(seconds=seconds),
                SchedulingPolicyName.FIFO,
                "shared-key",
                retention_seconds=3600,
            ).id
        except IdempotencyConflictError:
            return "conflict"

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(submit, [0.1, 0.2]))

    assert results.count("conflict") == 1
    assert repository.queue_length() == 1


def test_submission_without_key_keeps_create_new_behavior() -> None:
    repository = TaskRepository(fakeredis.FakeRedis(decode_responses=True), prefix="no-key")

    first = repository.enqueue(make_task(), SchedulingPolicyName.FIFO)
    second = repository.enqueue(make_task(), SchedulingPolicyName.FIFO)

    assert first.id != second.id
    assert repository.queue_length() == 2


@pytest.mark.parametrize("key", ["", "contains spaces", "x" * 129, "非ASCII"])
def test_repository_rejects_nonportable_idempotency_keys(key: str) -> None:
    repository = TaskRepository(fakeredis.FakeRedis(decode_responses=True), prefix="invalid-key")

    with pytest.raises(ValueError, match="portable"):
        repository.enqueue_idempotent(
            make_task(), SchedulingPolicyName.FIFO, key, retention_seconds=3600
        )
