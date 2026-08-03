from pathlib import Path

import fakeredis

from mec_scheduler.domain.enums import SchedulingPolicyName, TaskStatus, WorkerState
from mec_scheduler.domain.models import TaskRecord, WorkerCapability
from mec_scheduler.events import EventRecord, EventType, MemoryEventSink
from mec_scheduler.queue.repository import TaskRepository


def make_task(task_id: str = "task-1") -> TaskRecord:
    return TaskRecord(
        id=task_id,
        task_type="sleep",
        payload={"seconds": 0.1},
        max_retries=1,
        run_id="run-1",
    )


def task_event_types(sink: MemoryEventSink) -> list[EventType]:
    return [event.event_type for event in sink.list_events() if event.task_id]


def test_task_event_order_and_fields() -> None:
    sink = MemoryEventSink()
    repository = TaskRepository(
        fakeredis.FakeRedis(decode_responses=True), prefix="events", event_sink=sink
    )
    queued = repository.enqueue(make_task(), SchedulingPolicyName.FIFO)
    running = repository.claim_next("worker-a", SchedulingPolicyName.FIFO)
    assert running is not None
    repository.record_task_started(running)
    repository.finish_task(running, TaskStatus.SUCCESS, result={"ok": True})

    assert task_event_types(sink) == [
        EventType.TASK_SUBMITTED,
        EventType.TASK_QUEUED,
        EventType.TASK_CLAIMED,
        EventType.TASK_STARTED,
        EventType.TASK_COMPLETED,
    ]
    event = sink.list_events()[2]
    assert event.task_id == queued.id
    assert event.worker_id == "worker-a"
    assert event.attempt == 0
    assert event.policy == "fifo"
    assert event.run_id == "run-1"
    assert queued.payload not in [item.metadata for item in sink.list_events()]


def test_retry_cancel_and_worker_events_are_supported() -> None:
    sink = MemoryEventSink()
    repository = TaskRepository(
        fakeredis.FakeRedis(decode_responses=True), prefix="event-kinds", event_sink=sink
    )
    repository.register_worker("worker-a", WorkerCapability())
    repository.heartbeat("worker-a", WorkerState.IDLE)
    repository.heartbeat("worker-a", WorkerState.STOPPED)
    repository.enqueue(make_task("retry"), SchedulingPolicyName.FIFO)
    running = repository.claim_next("worker-a", SchedulingPolicyName.FIFO)
    assert running is not None
    repository.retry_task(running, "EXECUTION_ERROR", "boom")
    repository.request_cancel("retry")

    event_types = [event.event_type for event in sink.list_events()]
    assert EventType.WORKER_REGISTERED in event_types
    assert EventType.WORKER_HEARTBEAT in event_types
    assert EventType.WORKER_OFFLINE in event_types
    assert EventType.TASK_RETRIED in event_types
    assert event_types[-1] is EventType.TASK_CANCELLED


def test_redis_sink_exports_ordered_jsonl(tmp_path: Path) -> None:
    repository = TaskRepository(fakeredis.FakeRedis(decode_responses=True), prefix="redis-events")
    repository.enqueue(make_task(), SchedulingPolicyName.FIFO)
    destination = tmp_path / "events.jsonl"

    repository.export_events_jsonl(destination)

    records = [
        EventRecord.model_validate_json(line) for line in destination.read_text().splitlines()
    ]
    assert [record.event_type for record in records] == [
        EventType.TASK_SUBMITTED,
        EventType.TASK_QUEUED,
    ]
    assert len({record.event_id for record in records}) == 2


def test_event_failure_keeps_core_state_and_is_logged(caplog) -> None:
    sink = MemoryEventSink(fail_writes=True)
    repository = TaskRepository(
        fakeredis.FakeRedis(decode_responses=True), prefix="event-failure", event_sink=sink
    )

    queued = repository.enqueue(make_task(), SchedulingPolicyName.FIFO)

    assert repository.get_task(queued.id).status is TaskStatus.QUEUED
    assert repository.queue_length() == 1
    assert "event delivery failed after core state commit" in caplog.text


def test_explicit_falsey_event_sink_is_not_replaced() -> None:
    class FalseySink(MemoryEventSink):
        def __bool__(self) -> bool:
            return False

    sink = FalseySink()
    repository = TaskRepository(
        fakeredis.FakeRedis(decode_responses=True), prefix="falsey-sink", event_sink=sink
    )

    repository.enqueue(make_task(), SchedulingPolicyName.FIFO)

    assert repository.event_sink is sink
    assert task_event_types(sink) == [EventType.TASK_SUBMITTED, EventType.TASK_QUEUED]


def test_event_metadata_rejects_secrets_non_json_and_large_values() -> None:
    import pytest
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        EventRecord(event_type=EventType.TASK_QUEUED, metadata={"access_token": "secret"})
    with pytest.raises(ValidationError):
        EventRecord(event_type=EventType.TASK_QUEUED, metadata={"value": object()})
    with pytest.raises(ValidationError):
        EventRecord(event_type=EventType.TASK_QUEUED, metadata={"value": "x" * 5000})
