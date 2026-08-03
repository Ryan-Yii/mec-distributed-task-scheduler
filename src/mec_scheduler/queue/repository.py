"""Redis-backed persistence with atomic queued-task claiming."""

import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from redis import Redis
from redis.exceptions import RedisError, WatchError

from mec_scheduler.core.exceptions import NotFoundError, RedisUnavailableError
from mec_scheduler.domain.enums import SchedulingPolicyName, TaskStatus, WorkerState
from mec_scheduler.domain.models import (
    ErrorRecord,
    TaskRecord,
    WorkerCapability,
    WorkerRecord,
    utc_now,
)
from mec_scheduler.domain.schemas import StatsResponse, WorkerView
from mec_scheduler.domain.state_machine import transition_task
from mec_scheduler.events import (
    EventRecord,
    EventSink,
    EventType,
    RedisEventSink,
    export_events_jsonl,
)
from mec_scheduler.queue.task_queue import RedisKeys
from mec_scheduler.scheduling.service import SchedulingPolicyRegistry

logger = logging.getLogger(__name__)


class TaskRepository:
    """Own all persistence for task records, queue membership, and worker liveness."""

    def __init__(
        self,
        client: Redis,
        prefix: str = "mec",
        event_sink: EventSink | None = None,
        policy_registry: SchedulingPolicyRegistry | None = None,
    ) -> None:
        self.client = client
        self.keys = RedisKeys(prefix)
        self.event_sink = (
            event_sink if event_sink is not None else RedisEventSink(client, self.keys)
        )
        self.policy_registry = (
            policy_registry if policy_registry is not None else SchedulingPolicyRegistry.builtin()
        )

    def _emit(
        self,
        event_type: EventType,
        *,
        task: TaskRecord | None = None,
        worker: WorkerRecord | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        """Deliver instrumentation after core state commits, without rolling them back."""
        try:
            self.event_sink.emit(
                EventRecord(
                    event_type=event_type,
                    task_id=task.id if task else None,
                    worker_id=worker.worker_id if worker else (task.worker_id if task else None),
                    attempt=task.retry_count if task else None,
                    policy=(
                        task.scheduling_policy.value
                        if task and task.scheduling_policy is not None
                        else None
                    ),
                    run_id=task.run_id if task else None,
                    metadata=metadata or {},
                )
            )
        except Exception:
            logger.exception(
                "event delivery failed after core state commit "
                "event_type=%s task_id=%s worker_id=%s",
                event_type.value,
                task.id if task else None,
                worker.worker_id if worker else None,
            )

    @staticmethod
    def _serialize(model: TaskRecord | WorkerRecord) -> str:
        return model.model_dump_json()

    @staticmethod
    def _load_task(value: str | None) -> TaskRecord | None:
        return TaskRecord.model_validate_json(value) if value else None

    @staticmethod
    def _load_worker(value: str | None) -> WorkerRecord | None:
        return WorkerRecord.model_validate_json(value) if value else None

    def ping(self) -> bool:
        """Check Redis readiness without leaking Redis-specific route logic."""
        try:
            return bool(self.client.ping())
        except RedisError as error:
            raise RedisUnavailableError("Redis is unavailable") from error

    def get_policy(
        self, default: SchedulingPolicyName = SchedulingPolicyName.FIFO
    ) -> SchedulingPolicyName:
        """Load the persisted policy or initialize its default lazily."""
        try:
            raw = self.client.get(self.keys.policy)
            if raw is None:
                self.client.setnx(self.keys.policy, default.value)
                raw = self.client.get(self.keys.policy) or default.value
            return SchedulingPolicyName(raw)
        except RedisError as error:
            raise RedisUnavailableError("Redis is unavailable") from error

    def set_policy(self, policy: SchedulingPolicyName) -> SchedulingPolicyName:
        """Set a policy; claims recalculate ordering immediately on the next claim."""
        try:
            self.client.set(self.keys.policy, policy.value)
            return policy
        except RedisError as error:
            raise RedisUnavailableError("Redis is unavailable") from error

    def enqueue(self, task: TaskRecord, policy: SchedulingPolicyName) -> TaskRecord:
        """Persist and queue a new task in a single Redis transaction."""
        queued = transition_task(task, TaskStatus.QUEUED).model_copy(
            update={"scheduling_policy": policy}
        )
        try:
            with self.client.pipeline(transaction=True) as pipeline:
                pipeline.set(self.keys.task(queued.id), self._serialize(queued))
                pipeline.sadd(self.keys.tasks, queued.id)
                pipeline.zadd(self.keys.queue, {queued.id: queued.created_at.timestamp()})
                pipeline.execute()
            self._emit(
                EventType.TASK_SUBMITTED, task=queued, metadata={"task_type": queued.task_type}
            )
            self._emit(EventType.TASK_QUEUED, task=queued)
            return queued
        except RedisError as error:
            raise RedisUnavailableError("Unable to queue task in Redis") from error

    def get_task(self, task_id: str) -> TaskRecord:
        """Return one stored task or a uniform not-found error."""
        try:
            task = self._load_task(self.client.get(self.keys.task(task_id)))
        except RedisError as error:
            raise RedisUnavailableError("Redis is unavailable") from error
        if task is None:
            raise NotFoundError(f"Task {task_id} was not found", {"task_id": task_id})
        return task

    def save_task(self, task: TaskRecord) -> TaskRecord:
        """Persist a task that already has a stable identifier."""
        try:
            self.client.set(self.keys.task(task.id), self._serialize(task))
            self.client.sadd(self.keys.tasks, task.id)
            return task
        except RedisError as error:
            raise RedisUnavailableError("Unable to save task in Redis") from error

    def list_tasks(
        self,
        *,
        status: TaskStatus | None = None,
        task_type: str | None = None,
        worker_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[TaskRecord], int]:
        """Filter records in Python after centralized Redis retrieval; sort newest first."""
        try:
            ids = self.client.smembers(self.keys.tasks)
            values = self.client.mget([self.keys.task(task_id) for task_id in ids]) if ids else []
        except RedisError as error:
            raise RedisUnavailableError("Redis is unavailable") from error
        records = [record for value in values if (record := self._load_task(value)) is not None]
        filtered = [
            task
            for task in records
            if (status is None or task.status is status)
            and (task_type is None or task.task_type == task_type)
            and (worker_id is None or task.worker_id == worker_id)
        ]
        ordered = sorted(filtered, key=lambda task: (task.created_at, task.id), reverse=True)
        return ordered[offset : offset + limit], len(ordered)

    def claim_next(self, worker_id: str, policy_name: SchedulingPolicyName) -> TaskRecord | None:
        """Atomically claim one policy-selected queued task for a worker.

        Redis WATCH detects a rival claim or cancellation. The policy sorts records at
        claim time, allowing a policy update to affect all still-queued work safely.
        """
        for _ in range(8):
            pipeline = self.client.pipeline()
            try:
                pipeline.watch(self.keys.queue)
                queued_ids = pipeline.zrange(self.keys.queue, 0, -1)
                if not queued_ids:
                    pipeline.unwatch()
                    return None
                task_keys = [self.keys.task(task_id) for task_id in queued_ids]
                pipeline.watch(*task_keys)
                values = pipeline.mget(task_keys)
                candidates = [
                    task
                    for value in values
                    if (task := self._load_task(value)) is not None
                    and task.status is TaskStatus.QUEUED
                ]
                if not candidates:
                    pipeline.multi()
                    pipeline.zrem(self.keys.queue, *queued_ids)
                    pipeline.execute()
                    continue
                selected = self.policy_registry.order_candidates(policy_name, candidates)[0]
                claimed = transition_task(
                    selected, TaskStatus.RUNNING, worker_id=worker_id
                ).model_copy(update={"scheduling_policy": policy_name})
                pipeline.multi()
                pipeline.zrem(self.keys.queue, selected.id)
                pipeline.set(self.keys.task(selected.id), self._serialize(claimed))
                pipeline.execute()
                self._emit(EventType.TASK_CLAIMED, task=claimed)
                return claimed
            except WatchError:
                continue
            except RedisError as error:
                raise RedisUnavailableError("Unable to atomically claim a task") from error
            finally:
                pipeline.reset()
        return None

    def request_cancel(self, task_id: str) -> TaskRecord:
        """Cancel waiting work now, or persist a cooperative cancellation request."""
        task = self.get_task(task_id)
        if task.status in {TaskStatus.PENDING, TaskStatus.QUEUED}:
            cancelled = transition_task(task, TaskStatus.CANCELLED)
            try:
                with self.client.pipeline(transaction=True) as pipeline:
                    pipeline.zrem(self.keys.queue, task_id)
                    pipeline.set(self.keys.task(task_id), self._serialize(cancelled))
                    pipeline.execute()
                self._emit(EventType.TASK_CANCELLED, task=cancelled)
                return cancelled
            except RedisError as error:
                raise RedisUnavailableError("Unable to cancel task") from error
        if task.status is TaskStatus.RUNNING:
            return self.save_task(task.model_copy(update={"cancel_requested": True}))
        return task

    def retry_task(self, task: TaskRecord, code: str, message: str) -> TaskRecord:
        """Record an error, increment retries, and requeue a failed attempt."""
        error = ErrorRecord(code=code, message=message)
        retry = transition_task(task, TaskStatus.QUEUED).model_copy(
            update={
                "retry_count": task.retry_count + 1,
                "error": error,
                "errors": [*task.errors, error],
                "result": None,
            }
        )
        try:
            with self.client.pipeline(transaction=True) as pipeline:
                pipeline.set(self.keys.task(retry.id), self._serialize(retry))
                pipeline.zadd(self.keys.queue, {retry.id: retry.queued_at.timestamp()})
                pipeline.execute()
            self._emit(
                EventType.TASK_RETRIED,
                task=retry,
                metadata={"error_code": code},
            )
            self._emit(EventType.TASK_QUEUED, task=retry)
            return retry
        except RedisError as redis_error:
            raise RedisUnavailableError("Unable to retry task") from redis_error

    def finish_task(
        self,
        task: TaskRecord,
        status: TaskStatus,
        *,
        result: dict[str, Any] | None = None,
        error_code: str | None = None,
        error_message: str | None = None,
    ) -> TaskRecord:
        """Persist a terminal state and retain structured failures."""
        finished = transition_task(task, status, result=result)
        if error_code and error_message:
            error = ErrorRecord(code=error_code, message=error_message)
            finished = finished.model_copy(update={"error": error, "errors": [*task.errors, error]})
        saved = self.save_task(finished)
        event_type = {
            TaskStatus.SUCCESS: EventType.TASK_COMPLETED,
            TaskStatus.FAILED: EventType.TASK_FAILED,
            TaskStatus.CANCELLED: EventType.TASK_CANCELLED,
        }.get(status)
        if event_type is not None:
            self._emit(event_type, task=saved)
        return saved

    def record_task_started(self, task: TaskRecord) -> None:
        """Record the worker's execution start after the atomic claim event."""
        self._emit(EventType.TASK_STARTED, task=task)

    def save_worker(self, worker: WorkerRecord) -> WorkerRecord:
        """Persist registration or a heartbeat update."""
        try:
            with self.client.pipeline(transaction=True) as pipeline:
                pipeline.set(self.keys.worker(worker.worker_id), self._serialize(worker))
                pipeline.sadd(self.keys.workers, worker.worker_id)
                pipeline.execute()
            return worker
        except RedisError as error:
            raise RedisUnavailableError("Unable to save worker in Redis") from error

    def register_worker(
        self, worker_id: str, capability: WorkerCapability | None = None
    ) -> WorkerRecord:
        """Register a worker with generic bounded capability defaults."""
        current = self.get_worker(worker_id)
        if capability is None:
            capability_updates = WorkerCapability().model_dump() if current is None else {}
        else:
            capability_updates = capability.model_dump()
        updates = capability_updates
        updates.update(state=WorkerState.IDLE, current_task_id=None, last_heartbeat_at=utc_now())
        worker = (
            current.model_copy(update=updates)
            if current is not None
            else WorkerRecord(worker_id=worker_id, **updates)
        )
        saved = self.save_worker(worker)
        self._emit(
            EventType.WORKER_REGISTERED if current is None else EventType.WORKER_HEARTBEAT,
            worker=saved,
        )
        return saved

    def get_worker(self, worker_id: str) -> WorkerRecord | None:
        """Return a worker registration when it exists."""
        try:
            return self._load_worker(self.client.get(self.keys.worker(worker_id)))
        except RedisError as error:
            raise RedisUnavailableError("Redis is unavailable") from error

    def heartbeat(
        self, worker_id: str, state: WorkerState, current_task_id: str | None = None
    ) -> WorkerRecord:
        """Update a worker's liveness and current work descriptor."""
        current = self.get_worker(worker_id)
        if current is None:
            current = self.register_worker(worker_id)
        saved = self.save_worker(
            current.model_copy(
                update={
                    "state": state,
                    "current_task_id": current_task_id,
                    "active_tasks": int(state is WorkerState.BUSY),
                    "last_heartbeat_at": utc_now(),
                }
            )
        )
        self._emit(
            EventType.WORKER_OFFLINE
            if state is WorkerState.STOPPED
            else EventType.WORKER_HEARTBEAT,
            worker=saved,
        )
        return saved

    def record_worker_outcome(self, worker_id: str, succeeded: bool) -> WorkerRecord:
        """Increment durable worker outcome counters after a terminal execution attempt."""
        current = self.get_worker(worker_id) or WorkerRecord(worker_id=worker_id)
        updates = {
            "completed_tasks": current.completed_tasks + int(succeeded),
            "failed_tasks": current.failed_tasks + int(not succeeded),
            "last_heartbeat_at": utc_now(),
        }
        return self.save_worker(current.model_copy(update=updates))

    def list_workers(self, offline_after_seconds: float) -> list[WorkerView]:
        """List all registrations with online state derived from heartbeat freshness."""
        try:
            ids = self.client.smembers(self.keys.workers)
            values = (
                self.client.mget([self.keys.worker(worker_id) for worker_id in ids]) if ids else []
            )
        except RedisError as error:
            raise RedisUnavailableError("Redis is unavailable") from error
        now = datetime.now(timezone.utc)
        records = [worker for value in values if (worker := self._load_worker(value)) is not None]
        return [
            WorkerView(
                **worker.model_dump(),
                online=(now - worker.last_heartbeat_at).total_seconds() <= offline_after_seconds,
            )
            for worker in sorted(records, key=lambda record: record.worker_id)
        ]

    def queue_length(self) -> int:
        """Return the number of currently queued task IDs."""
        try:
            return int(self.client.zcard(self.keys.queue))
        except RedisError as error:
            raise RedisUnavailableError("Redis is unavailable") from error

    def list_events(self) -> list[EventRecord]:
        """Return append-ordered instrumentation records from the configured sink."""
        return self.event_sink.list_events()

    def export_events_jsonl(self, destination: Path) -> None:
        """Export bounded event records in append order."""
        export_events_jsonl(self.list_events(), destination)

    def export_tasks_jsonl(self, destination: Path) -> None:
        """Export task records sorted by ID for stable experiment files."""
        tasks, _ = self.list_tasks(limit=100_000)
        destination.parent.mkdir(parents=True, exist_ok=True)
        with destination.open("w", encoding="utf-8") as output:
            for task in sorted(tasks, key=lambda item: item.id):
                output.write(task.model_dump_json() + "\n")

    def stats(self, offline_after_seconds: float) -> StatsResponse:
        """Calculate finite aggregate metrics from task and worker records."""
        tasks, total = self.list_tasks(limit=100_000)
        counts = {status: sum(task.status is status for task in tasks) for status in TaskStatus}
        completed = counts[TaskStatus.SUCCESS] + counts[TaskStatus.FAILED]
        success_rate = counts[TaskStatus.SUCCESS] / completed if completed else 0.0
        waits = [
            (task.started_at - task.queued_at).total_seconds()
            for task in tasks
            if task.started_at is not None and task.queued_at is not None
        ]
        runtimes = [
            (task.finished_at - task.started_at).total_seconds()
            for task in tasks
            if task.finished_at is not None and task.started_at is not None
        ]
        workers = self.list_workers(offline_after_seconds)
        types: dict[str, int] = {}
        for task in tasks:
            types[task.task_type] = types.get(task.task_type, 0) + 1
        return StatsResponse(
            total_tasks=total,
            task_status_counts=counts,
            success_rate=success_rate,
            average_wait_seconds=sum(waits) / len(waits) if waits else 0.0,
            average_execution_seconds=sum(runtimes) / len(runtimes) if runtimes else 0.0,
            online_workers=sum(worker.online for worker in workers),
            offline_workers=sum(not worker.online for worker in workers),
            scheduling_policy=self.get_policy(),
            queue_length=self.queue_length(),
            task_type_counts=types,
        )
