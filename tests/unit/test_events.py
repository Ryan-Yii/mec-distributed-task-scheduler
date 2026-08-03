from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

import fakeredis
import pytest
from redis.exceptions import RedisError

from mec_scheduler.domain.enums import SchedulingPolicyName, TaskStatus, WorkerState
from mec_scheduler.domain.models import TaskRecord, WorkerCapability
from mec_scheduler.events import EventRecord, EventType, MemoryEventSink, export_events_jsonl
from mec_scheduler.queue.repository import TaskRepository
from mec_scheduler.tasks.builtin import builtin_registry
from mec_scheduler.worker.runner import WorkerRunner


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
    assert event.attempt == 1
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


def test_task_export_omits_private_execution_token(tmp_path: Path) -> None:
    repository = TaskRepository(
        fakeredis.FakeRedis(decode_responses=True), prefix="private-token-export"
    )
    repository.enqueue(make_task(), SchedulingPolicyName.FIFO)
    running = repository.claim_next("worker-a", SchedulingPolicyName.FIFO)
    assert running is not None and running.execution_token is not None
    destination = tmp_path / "tasks.jsonl"

    repository.export_tasks_jsonl(destination)

    assert "execution_token" not in destination.read_text(encoding="utf-8")


def test_task_export_omits_private_idempotency_index_metadata(tmp_path: Path) -> None:
    repository = TaskRepository(
        fakeredis.FakeRedis(decode_responses=True), prefix="private-idempotency-export"
    )
    repository.enqueue_idempotent(
        make_task(), SchedulingPolicyName.FIFO, "export-idempotency", retention_seconds=60
    )
    destination = tmp_path / "tasks.jsonl"

    repository.export_tasks_jsonl(destination)

    exported = destination.read_text(encoding="utf-8")
    assert "idempotency_key_digest" not in exported
    assert "idempotency_retention_seconds" not in exported


def test_event_failure_keeps_core_state_and_is_logged(caplog) -> None:
    sink = MemoryEventSink(fail_writes=True)
    repository = TaskRepository(
        fakeredis.FakeRedis(decode_responses=True), prefix="event-failure", event_sink=sink
    )

    queued = repository.enqueue(make_task(), SchedulingPolicyName.FIFO)

    assert repository.get_task(queued.id).status is TaskStatus.QUEUED
    assert repository.queue_length() == 1
    assert "event delivery failed after core state commit" in caplog.text


def test_unexpected_event_failure_keeps_core_state_and_is_logged(caplog) -> None:
    class BrokenSink(MemoryEventSink):
        def emit(self, event: EventRecord) -> None:
            raise ValueError("unexpected sink bug")

    repository = TaskRepository(
        fakeredis.FakeRedis(decode_responses=True),
        prefix="unexpected-event-failure",
        event_sink=BrokenSink(),
    )

    queued = repository.enqueue(make_task(), SchedulingPolicyName.FIFO)

    assert repository.get_task(queued.id).status is TaskStatus.QUEUED
    assert "unexpected sink bug" in caplog.text


def test_completion_event_failure_does_not_change_success(caplog) -> None:
    class CompletionFailingSink(MemoryEventSink):
        def emit(self, event: EventRecord) -> None:
            if event.event_type is EventType.TASK_COMPLETED:
                raise RuntimeError("completion sink failed")
            super().emit(event)

    sink = CompletionFailingSink()
    repository = TaskRepository(
        fakeredis.FakeRedis(decode_responses=True),
        prefix="completion-event-failure",
        event_sink=sink,
    )
    queued = repository.enqueue(
        TaskRecord(
            id="completion-event-task",
            task_type="compute",
            payload={"number_limit": 10},
            run_id="run-1",
        ),
        SchedulingPolicyName.FIFO,
    )

    WorkerRunner("worker-a", repository, builtin_registry, 1).run_once()

    assert repository.get_task(queued.id).status is TaskStatus.SUCCESS
    assert "completion sink failed" in caplog.text


def test_equal_timestamps_retain_append_order() -> None:
    timestamp = datetime(2026, 1, 1, 8, tzinfo=timezone(timedelta(hours=8)))
    sink = MemoryEventSink()
    sink.emit(
        EventRecord(event_id="first", event_type=EventType.WORKER_REGISTERED, timestamp=timestamp)
    )
    sink.emit(
        EventRecord(event_id="second", event_type=EventType.WORKER_HEARTBEAT, timestamp=timestamp)
    )

    assert [event.event_id for event in sink.list_events()] == ["first", "second"]
    assert sink.list_events()[0].timestamp.utcoffset() == timedelta(0)


def test_failed_redis_state_update_does_not_emit_success_events(monkeypatch) -> None:
    client = fakeredis.FakeRedis(decode_responses=True)
    sink = MemoryEventSink()
    repository = TaskRepository(client, prefix="failed-state", event_sink=sink)
    pipeline = client.pipeline(transaction=True)

    def fail_execute():
        raise RedisError("injected transaction failure")

    monkeypatch.setattr(pipeline, "execute", fail_execute)
    monkeypatch.setattr(client, "pipeline", lambda **kwargs: pipeline)

    with pytest.raises(Exception, match="Unable to queue task"):
        repository.enqueue(make_task(), SchedulingPolicyName.FIFO)
    assert sink.list_events() == []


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
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        EventRecord(event_type=EventType.TASK_QUEUED, metadata={"access_token": "secret"})
    with pytest.raises(ValidationError):
        EventRecord(event_type=EventType.TASK_QUEUED, metadata={"value": object()})
    with pytest.raises(ValidationError):
        EventRecord(event_type=EventType.TASK_QUEUED, metadata={"value": "x" * 5000})


def test_event_metadata_and_memory_sink_are_defensive_copies() -> None:
    metadata = {"nested": {"value": "before"}}
    event = EventRecord(event_type=EventType.TASK_QUEUED, metadata=metadata)
    sink = MemoryEventSink()
    sink.emit(event)

    metadata["nested"]["value"] = "caller-mutated"
    event.metadata["nested"]["value"] = "event-mutated"
    first_read = sink.list_events()
    first_read[0].metadata["nested"]["value"] = "reader-mutated"

    assert sink.list_events()[0].metadata == {"nested": {"value": "before"}}


def test_concurrent_event_export_is_complete_jsonl(tmp_path: Path) -> None:
    sink = MemoryEventSink()
    with ThreadPoolExecutor(max_workers=8) as executor:
        list(
            executor.map(
                sink.emit,
                [EventRecord(event_type=EventType.WORKER_HEARTBEAT) for _ in range(100)],
            )
        )
    destination = tmp_path / "events.jsonl"

    with ThreadPoolExecutor(max_workers=2) as executor:
        list(executor.map(lambda _: export_events_jsonl(sink.list_events(), destination), range(2)))

    records = [
        EventRecord.model_validate_json(line) for line in destination.read_text().splitlines()
    ]
    assert len(records) == 100
    assert len({record.event_id for record in records}) == 100
