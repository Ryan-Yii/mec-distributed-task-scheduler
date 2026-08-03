import multiprocessing
from datetime import datetime, timedelta, timezone

import fakeredis
import pytest
from pydantic import BaseModel, ValidationError

from mec_scheduler.domain.enums import SchedulingPolicyName, TaskStatus, WorkerState
from mec_scheduler.domain.models import TaskRecord, WorkerCapability, WorkerRecord
from mec_scheduler.queue.repository import TaskRepository
from mec_scheduler.scheduling.base import SchedulingPolicy
from mec_scheduler.scheduling.service import (
    SchedulingPolicyRegistry,
    UnknownSchedulingPolicyError,
)
from mec_scheduler.tasks.base import HandlerResult
from mec_scheduler.tasks.registry import TaskRegistry
from mec_scheduler.worker.executor import ExecutionOutcome, execute_with_timeout
from mec_scheduler.worker.runner import WorkerRunner


class EchoPayload(BaseModel):
    value: int


class EchoHandler:
    task_type = "echo"
    payload_model = EchoPayload

    def handle(self, task: TaskRecord, cancel_signal) -> HandlerResult:
        payload = self.payload_model.model_validate(task.payload)
        return HandlerResult(output={"task_id": task.id, "value": payload.value})


class ExplodingHandler(EchoHandler):
    task_type = "exploding"

    def handle(self, task: TaskRecord, cancel_signal) -> HandlerResult:
        raise RuntimeError("expected handler failure")


class CancelAwareHandler(EchoHandler):
    task_type = "cancel-aware"

    def handle(self, task: TaskRecord, cancel_signal) -> HandlerResult:
        if cancel_signal.is_set():
            raise RuntimeError("task cancellation requested")
        return super().handle(task, cancel_signal)


class LegacyEchoHandler:
    task_type = "legacy-echo"
    payload_model = EchoPayload

    def execute(self, payload: EchoPayload, cancel_event) -> dict[str, int]:
        return {"value": payload.value}


def make_task(task_id: str, task_type: str = "echo") -> TaskRecord:
    return TaskRecord(id=task_id, task_type=task_type, payload={"value": 7}, max_retries=0)


def test_handler_registry_is_explicit_and_executes_structured_task() -> None:
    registry = TaskRegistry()
    registry.register(EchoHandler())

    outcome = execute_with_timeout(registry.get("echo"), make_task("echo-1"), 2)

    assert registry.task_types == ("echo",)
    assert outcome.kind is ExecutionOutcome.SUCCESS
    assert outcome.result == {"task_id": "echo-1", "value": 7}
    with pytest.raises(KeyError, match="unknown"):
        registry.get("unknown")


def test_handler_exception_maps_to_existing_failed_state() -> None:
    repository = TaskRepository(fakeredis.FakeRedis(decode_responses=True), prefix="handler")
    registry = TaskRegistry()
    registry.register(ExplodingHandler())
    repository.enqueue(make_task("bad-1", "exploding"), SchedulingPolicyName.FIFO)

    WorkerRunner("worker-a", repository, registry, heartbeat_interval_seconds=1).run_once()

    failed = repository.get_task("bad-1")
    assert failed.status is TaskStatus.FAILED
    assert failed.error is not None
    assert failed.error.code == "EXECUTION_ERROR"
    assert failed.error.message == "expected handler failure"


def test_handler_can_observe_cancellation_signal() -> None:
    outcome = execute_with_timeout(
        CancelAwareHandler(),
        make_task("cancel-1", "cancel-aware"),
        2,
        cancel_requested=lambda: True,
    )

    assert outcome.kind is ExecutionOutcome.FAILURE
    assert outcome.error == "task cancellation requested"


def test_legacy_execute_handler_remains_compatible() -> None:
    registry = TaskRegistry()
    registry.register(LegacyEchoHandler())  # type: ignore[arg-type]
    task = make_task("legacy", "legacy-echo")

    outcome = execute_with_timeout(registry.get("legacy-echo"), task, 2)

    assert outcome.kind is ExecutionOutcome.SUCCESS
    assert outcome.result == {"value": 7}


@pytest.mark.parametrize("name", list(SchedulingPolicyName))
def test_builtin_policies_share_stable_protocol(name: SchedulingPolicyName) -> None:
    policy = SchedulingPolicyRegistry.builtin().get(name)

    assert isinstance(policy, SchedulingPolicy)
    assert policy.name == name.value


def test_policy_registry_fails_explicitly_for_unknown_name() -> None:
    with pytest.raises(UnknownSchedulingPolicyError, match="unknown scheduling policy"):
        SchedulingPolicyRegistry.builtin().get("not-a-policy")


def test_worker_capability_defaults_and_legacy_json_are_compatible() -> None:
    legacy = WorkerRecord.model_validate_json('{"worker_id":"legacy-worker"}')

    assert legacy.worker_type == "general"
    assert legacy.capacity == 1
    assert legacy.active_tasks == 0
    assert legacy.queue_depth == 0
    assert legacy.tags == {}
    assert WorkerRecord.model_validate_json(legacy.model_dump_json()) == legacy


def test_worker_capability_is_bounded_and_heartbeat_preserves_it() -> None:
    capability = WorkerCapability(
        worker_type="edge",
        capacity=4,
        active_tasks=1,
        queue_depth=2,
        tags={"zone": "east", "accelerator_type": "downstream-example"},
    )
    repository = TaskRepository(fakeredis.FakeRedis(decode_responses=True), prefix="capability")
    worker = repository.register_worker("worker-a", capability)
    refreshed = repository.heartbeat("worker-a", WorkerState.BUSY, "task-a")

    assert worker.worker_type == "edge"
    assert refreshed.tags == capability.tags
    assert refreshed.last_heartbeat_at >= worker.last_heartbeat_at
    with pytest.raises(ValidationError):
        WorkerCapability(tags={"x" * 65: "value"})
    with pytest.raises(ValidationError):
        WorkerCapability(tags={"nested": {"unsafe": "value"}})


def test_registration_without_capability_preserves_existing_metadata() -> None:
    repository = TaskRepository(
        fakeredis.FakeRedis(decode_responses=True), prefix="capability-reregister"
    )
    capability = WorkerCapability(
        worker_type="edge", capacity=4, queue_depth=2, tags={"zone": "east"}
    )
    repository.register_worker("worker-a", capability)

    refreshed = repository.register_worker("worker-a")

    assert refreshed.worker_type == "edge"
    assert refreshed.capacity == 4
    assert refreshed.queue_depth == 2
    assert refreshed.tags == {"zone": "east"}


def test_existing_policy_tie_breaks_remain_deterministic() -> None:
    created = datetime(2026, 1, 1, tzinfo=timezone.utc)
    tasks = [
        TaskRecord(
            id=task_id,
            task_type="sleep",
            payload={"seconds": 0.1},
            priority=2,
            estimated_duration_seconds=1,
            created_at=created + timedelta(seconds=offset),
        )
        for task_id, offset in [("b", 0), ("a", 0), ("later", 1)]
    ]
    for name in SchedulingPolicyName:
        ordered = SchedulingPolicyRegistry.builtin().get(name).order(tasks)
        assert [task.id for task in ordered[:2]] == ["a", "b"]


def test_handler_result_rejects_non_json_output() -> None:
    with pytest.raises(ValidationError, match="JSON serializable"):
        HandlerResult(output={"event": multiprocessing.Event()})
