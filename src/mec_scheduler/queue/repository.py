"""Redis-backed persistence with atomic queued-task claiming."""

import hashlib
import json
import logging
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

from pydantic import ValidationError
from redis import Redis
from redis.exceptions import RedisError, WatchError

from mec_scheduler.core.exceptions import (
    IdempotencyConflictError,
    NotFoundError,
    RedisUnavailableError,
    StaleExecutionError,
)
from mec_scheduler.core.serialization import normalize_json_object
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
IDEMPOTENCY_KEY_PATTERN = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")


def _redis_type_name(value: str | bytes) -> str:
    """Normalize redis-py type replies across decode-response configurations."""
    return value.decode() if isinstance(value, bytes) else value


def submission_fingerprint(task: TaskRecord) -> str:
    """Hash only normalized fields that define one logical submission."""
    logical_request = normalize_json_object(
        {
            "task_type": task.task_type,
            "payload": task.payload,
            "priority": task.priority,
            "estimated_duration_seconds": task.estimated_duration_seconds,
            "timeout_seconds": task.timeout_seconds,
            "max_retries": task.max_retries,
        },
        label="idempotent task request",
        max_bytes=1024 * 1024,
    )
    encoded = json.dumps(
        logical_request, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode()
    return hashlib.sha256(encoded).hexdigest()


class TaskRepository:
    """Own all persistence for task records, queue membership, and worker liveness."""

    def __init__(
        self,
        client: Redis,
        prefix: str = "mec",
        event_sink: EventSink | None = None,
        policy_registry: SchedulingPolicyRegistry | None = None,
        task_lease_seconds: float = 30,
    ) -> None:
        self.client = client
        self.keys = RedisKeys(prefix)
        self.event_sink = (
            event_sink if event_sink is not None else RedisEventSink(client, self.keys)
        )
        self.policy_registry = (
            policy_registry if policy_registry is not None else SchedulingPolicyRegistry.builtin()
        )
        if task_lease_seconds <= 0:
            raise ValueError("task_lease_seconds must be greater than zero")
        self.task_lease_seconds = task_lease_seconds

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
                    attempt=task.attempt if task else None,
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

    @staticmethod
    def _server_now(source: Any) -> datetime:
        seconds, microseconds = source.time()
        return datetime.fromtimestamp(int(seconds) + int(microseconds) / 1_000_000, tz=timezone.utc)

    def _emit_enqueued(self, task: TaskRecord) -> None:
        self._emit(EventType.TASK_SUBMITTED, task=task, metadata={"task_type": task.task_type})
        self._emit(EventType.TASK_QUEUED, task=task)

    @staticmethod
    def _assert_key_types(source: Any, expected: dict[str, set[str]], *, operation: str) -> None:
        """Fail before MULTI when an operational Redis key has an unsafe type.

        Callers watch these keys first, so a concurrent type change invalidates the
        transaction rather than allowing a command-error transaction to partially apply.
        """
        for key, allowed_types in expected.items():
            key_type = _redis_type_name(source.type(key))
            if key_type not in allowed_types:
                raise RedisUnavailableError(
                    "unexpected Redis key type",
                    {
                        "operation": operation,
                        "key": key,
                        "actual_type": key_type,
                        "expected_types": sorted(allowed_types),
                    },
                )

    def _idempotency_index_key(self, task: TaskRecord) -> str | None:
        if task.idempotency_key_digest is None:
            return None
        return self.keys.idempotency(task.idempotency_key_digest)

    def _expire_idempotency_index(self, pipeline: Any, task: TaskRecord) -> None:
        """Start bounded retention only after the associated task is terminal."""
        index_key = self._idempotency_index_key(task)
        if index_key is not None and task.idempotency_retention_seconds is not None:
            pipeline.expire(index_key, task.idempotency_retention_seconds)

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
        for _ in range(8):
            pipeline = self.client.pipeline()
            try:
                pipeline.watch(self.keys.task(queued.id), self.keys.tasks, self.keys.queue)
                self._assert_key_types(
                    pipeline,
                    {
                        self.keys.task(queued.id): {"none", "string"},
                        self.keys.tasks: {"none", "set"},
                        self.keys.queue: {"none", "zset"},
                    },
                    operation="enqueue",
                )
                pipeline.multi()
                pipeline.set(self.keys.task(queued.id), self._serialize(queued))
                pipeline.sadd(self.keys.tasks, queued.id)
                pipeline.zadd(self.keys.queue, {queued.id: queued.created_at.timestamp()})
                pipeline.execute()
                self._emit_enqueued(queued)
                return queued
            except WatchError:
                continue
            except RedisError as error:
                raise RedisUnavailableError("Unable to queue task in Redis") from error
            finally:
                pipeline.reset()
        raise RedisUnavailableError("Task submission could not resolve concurrent updates")

    def enqueue_idempotent(
        self,
        task: TaskRecord,
        policy: SchedulingPolicyName,
        idempotency_key: str,
        *,
        retention_seconds: int,
    ) -> TaskRecord:
        """Atomically bind one normalized submission to a hashed, expiring key."""
        if IDEMPOTENCY_KEY_PATTERN.fullmatch(idempotency_key) is None:
            raise ValueError("idempotency key must use 1-128 portable characters")
        if retention_seconds <= 0:
            raise ValueError("idempotency retention must be greater than zero")
        key_digest = hashlib.sha256(idempotency_key.encode()).hexdigest()
        index_key = self.keys.idempotency(key_digest)
        fingerprint = submission_fingerprint(task)
        queued = transition_task(task, TaskStatus.QUEUED).model_copy(
            update={
                "scheduling_policy": policy,
                "idempotency_key_digest": key_digest,
                "idempotency_retention_seconds": retention_seconds,
            }
        )
        index_value = json.dumps(
            {"fingerprint": fingerprint, "task_id": queued.id},
            sort_keys=True,
            separators=(",", ":"),
        )
        for _ in range(16):
            pipeline = self.client.pipeline()
            try:
                pipeline.watch(
                    index_key, self.keys.task(queued.id), self.keys.tasks, self.keys.queue
                )
                self._assert_key_types(
                    pipeline,
                    {
                        index_key: {"none", "string"},
                        self.keys.task(queued.id): {"none", "string"},
                        self.keys.tasks: {"none", "set"},
                        self.keys.queue: {"none", "zset"},
                    },
                    operation="idempotent submission",
                )
                existing_raw = pipeline.get(index_key)
                if existing_raw is not None:
                    try:
                        existing = json.loads(existing_raw)
                        if not isinstance(existing, dict):
                            raise ValueError("idempotency index must be an object")
                    except (TypeError, ValueError, json.JSONDecodeError):
                        pipeline.multi()
                        pipeline.delete(index_key)
                        pipeline.execute()
                        continue
                    if existing.get("fingerprint") != fingerprint:
                        raise IdempotencyConflictError(
                            "Idempotency key is already bound to a different request",
                            {"idempotency_key_digest": key_digest},
                        )
                    stored_id = str(existing.get("task_id"))
                    stored_key = self.keys.task(stored_id)
                    pipeline.watch(stored_key)
                    self._assert_key_types(
                        pipeline,
                        {stored_key: {"none", "string"}},
                        operation="idempotent submission",
                    )
                    try:
                        stored = self._load_task(pipeline.get(stored_key))
                    except ValidationError:
                        stored = None
                    if stored is None:
                        pipeline.multi()
                        pipeline.delete(index_key)
                        pipeline.srem(self.keys.tasks, stored_id)
                        pipeline.zrem(self.keys.queue, stored_id)
                        pipeline.execute()
                        continue
                    if stored.status in {
                        TaskStatus.SUCCESS,
                        TaskStatus.FAILED,
                        TaskStatus.CANCELLED,
                    }:
                        pipeline.multi()
                        self._expire_idempotency_index(pipeline, stored)
                        pipeline.execute()
                    pipeline.unwatch()
                    return stored
                pipeline.multi()
                pipeline.set(self.keys.task(queued.id), self._serialize(queued))
                pipeline.sadd(self.keys.tasks, queued.id)
                pipeline.zadd(self.keys.queue, {queued.id: queued.created_at.timestamp()})
                # Active tasks retain their index until they become terminal; otherwise a
                # long-running task could be duplicated when a short TTL elapsed.
                pipeline.set(index_key, index_value)
                pipeline.execute()
                self._emit_enqueued(queued)
                return queued
            except WatchError:
                continue
            except RedisError as error:
                raise RedisUnavailableError("Unable to submit idempotent task") from error
            finally:
                pipeline.reset()
        raise RedisUnavailableError("Idempotent submission could not resolve concurrent updates")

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
                self._assert_key_types(
                    pipeline,
                    {self.keys.queue: {"none", "zset"}},
                    operation="claim",
                )
                queued_ids = pipeline.zrange(self.keys.queue, 0, -1)
                if not queued_ids:
                    pipeline.unwatch()
                    return None
                task_keys = [self.keys.task(task_id) for task_id in queued_ids]
                pipeline.watch(*task_keys, self.keys.leases)
                self._assert_key_types(
                    pipeline,
                    {
                        **{task_key: {"none", "string"} for task_key in task_keys},
                        self.keys.leases: {"none", "zset"},
                    },
                    operation="claim",
                )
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
                now = self._server_now(pipeline)
                execution_token = str(uuid4())
                claimed = transition_task(
                    selected, TaskStatus.RUNNING, worker_id=worker_id, at=now
                ).model_copy(
                    update={
                        "scheduling_policy": policy_name,
                        "attempt": selected.attempt + 1,
                        "execution_token": execution_token,
                        "claimed_at": now,
                        "last_renewed_at": now,
                        "lease_expires_at": now + timedelta(seconds=self.task_lease_seconds),
                    }
                )
                pipeline.multi()
                pipeline.zrem(self.keys.queue, selected.id)
                pipeline.set(self.keys.task(selected.id), self._serialize(claimed))
                pipeline.zadd(
                    self.keys.leases,
                    {selected.id: claimed.lease_expires_at.timestamp()},
                )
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

    @staticmethod
    def _assert_execution_owner(
        current: TaskRecord,
        attempted: TaskRecord,
        now: datetime,
        *,
        allow_legacy: bool = False,
    ) -> None:
        if current.status is not TaskStatus.RUNNING:
            raise StaleExecutionError(
                "Task is no longer running",
                {"task_id": current.id, "status": current.status.value},
            )
        if current.execution_token is None:
            if allow_legacy and attempted.execution_token is None:
                if current.worker_id == attempted.worker_id:
                    return
            raise StaleExecutionError(
                "Running task has no renewable execution lease", {"task_id": current.id}
            )
        if (
            attempted.execution_token != current.execution_token
            or attempted.worker_id != current.worker_id
        ):
            raise StaleExecutionError(
                "Execution token or worker ownership is stale", {"task_id": current.id}
            )
        if current.lease_expires_at is None or current.lease_expires_at <= now:
            raise StaleExecutionError("Execution lease has expired", {"task_id": current.id})

    def renew_lease(self, task: TaskRecord) -> TaskRecord:
        """Extend only the current unexpired worker/token lease using Redis server time."""
        task_key = self.keys.task(task.id)
        for _ in range(8):
            pipeline = self.client.pipeline()
            try:
                pipeline.watch(task_key, self.keys.leases)
                self._assert_key_types(
                    pipeline,
                    {task_key: {"none", "string"}, self.keys.leases: {"none", "zset"}},
                    operation="lease renewal",
                )
                current = self._load_task(pipeline.get(task_key))
                if current is None:
                    raise StaleExecutionError("Task no longer exists", {"task_id": task.id})
                now = self._server_now(pipeline)
                self._assert_execution_owner(current, task, now)
                renewed = current.model_copy(
                    update={
                        "last_renewed_at": now,
                        "lease_expires_at": now + timedelta(seconds=self.task_lease_seconds),
                    }
                )
                pipeline.multi()
                pipeline.set(task_key, self._serialize(renewed))
                pipeline.zadd(self.keys.leases, {task.id: renewed.lease_expires_at.timestamp()})
                pipeline.execute()
                self._emit(EventType.LEASE_RENEWED, task=renewed)
                return renewed
            except WatchError:
                continue
            except RedisError as error:
                raise RedisUnavailableError("Unable to renew task lease") from error
            finally:
                pipeline.reset()
        raise RedisUnavailableError("Task lease renewal could not resolve concurrent updates")

    def request_cancel(self, task_id: str) -> TaskRecord:
        """Cancel waiting work now, or persist a cooperative cancellation request."""
        task_key = self.keys.task(task_id)
        for _ in range(8):
            pipeline = self.client.pipeline()
            try:
                pipeline.watch(task_key, self.keys.queue)
                self._assert_key_types(
                    pipeline,
                    {task_key: {"none", "string"}, self.keys.queue: {"none", "zset"}},
                    operation="cancellation",
                )
                task = self._load_task(pipeline.get(task_key))
                if task is None:
                    raise NotFoundError(f"Task {task_id} was not found", {"task_id": task_id})
                if task.status in {TaskStatus.PENDING, TaskStatus.QUEUED}:
                    cancelled = transition_task(
                        task, TaskStatus.CANCELLED, at=self._server_now(pipeline)
                    )
                    index_key = self._idempotency_index_key(cancelled)
                    if index_key is not None:
                        pipeline.watch(index_key)
                        self._assert_key_types(
                            pipeline,
                            {index_key: {"none", "string"}},
                            operation="cancellation",
                        )
                    pipeline.multi()
                    pipeline.zrem(self.keys.queue, task_id)
                    pipeline.set(self.keys.task(task_id), self._serialize(cancelled))
                    self._expire_idempotency_index(pipeline, cancelled)
                    pipeline.execute()
                    self._emit(EventType.TASK_CANCELLED, task=cancelled)
                    return cancelled
                if task.status is TaskStatus.RUNNING:
                    requested = task.model_copy(update={"cancel_requested": True})
                    pipeline.multi()
                    pipeline.set(task_key, self._serialize(requested))
                    pipeline.execute()
                    return requested
                pipeline.unwatch()
                return task
            except WatchError:
                continue
            except RedisError as error:
                raise RedisUnavailableError("Unable to cancel task") from error
            finally:
                pipeline.reset()
        raise RedisUnavailableError("Task cancellation could not resolve concurrent updates")

    def retry_task(self, task: TaskRecord, code: str, message: str) -> TaskRecord:
        """Record an error, increment retries, and requeue a failed attempt."""
        task_key = self.keys.task(task.id)
        for _ in range(8):
            pipeline = self.client.pipeline()
            try:
                pipeline.watch(task_key, self.keys.leases, self.keys.queue)
                self._assert_key_types(
                    pipeline,
                    {
                        task_key: {"none", "string"},
                        self.keys.leases: {"none", "zset"},
                        self.keys.queue: {"none", "zset"},
                    },
                    operation="retry",
                )
                current = self._load_task(pipeline.get(task_key))
                if current is None:
                    raise StaleExecutionError("Task no longer exists", {"task_id": task.id})
                now = self._server_now(pipeline)
                self._assert_execution_owner(current, task, now, allow_legacy=True)
                if current.attempt >= current.max_retries + 1:
                    raise StaleExecutionError(
                        "No retry executions remain",
                        {"task_id": current.id, "reason": "retry_exhausted"},
                    )
                error = ErrorRecord(code=code, message=message, occurred_at=now)
                retry = transition_task(current, TaskStatus.QUEUED, at=now).model_copy(
                    update={
                        "retry_count": current.retry_count + 1,
                        "error": error,
                        "errors": [*current.errors, error],
                        "result": None,
                    }
                )
                pipeline.multi()
                pipeline.set(self.keys.task(retry.id), self._serialize(retry))
                pipeline.zadd(self.keys.queue, {retry.id: retry.queued_at.timestamp()})
                pipeline.zrem(self.keys.leases, retry.id)
                pipeline.execute()
                self._emit(
                    EventType.TASK_RETRIED,
                    task=retry,
                    metadata={"error_code": code},
                )
                self._emit(EventType.TASK_QUEUED, task=retry)
                return retry
            except WatchError:
                continue
            except RedisError as error:
                raise RedisUnavailableError("Unable to retry task") from error
            finally:
                pipeline.reset()
        raise RedisUnavailableError("Task retry could not resolve concurrent updates")

    def finish_task(
        self,
        task: TaskRecord,
        status: TaskStatus,
        *,
        result: dict[str, Any] | None = None,
        error_code: str | None = None,
        error_message: str | None = None,
    ) -> TaskRecord:
        """Atomically persist a fenced terminal state and retain structured failures."""
        task_key = self.keys.task(task.id)
        saved: TaskRecord | None = None
        for _ in range(8):
            pipeline = self.client.pipeline()
            try:
                pipeline.watch(task_key, self.keys.leases)
                self._assert_key_types(
                    pipeline,
                    {task_key: {"none", "string"}, self.keys.leases: {"none", "zset"}},
                    operation="task completion",
                )
                current = self._load_task(pipeline.get(task_key))
                if current is None:
                    raise StaleExecutionError("Task no longer exists", {"task_id": task.id})
                now = self._server_now(pipeline)
                self._assert_execution_owner(current, task, now, allow_legacy=True)
                finished = transition_task(current, status, result=result, at=now)
                if error_code and error_message:
                    error = ErrorRecord(code=error_code, message=error_message, occurred_at=now)
                    finished = finished.model_copy(
                        update={"error": error, "errors": [*current.errors, error]}
                    )
                index_key = self._idempotency_index_key(finished)
                if index_key is not None:
                    pipeline.watch(index_key)
                    self._assert_key_types(
                        pipeline,
                        {index_key: {"none", "string"}},
                        operation="task completion",
                    )
                pipeline.multi()
                pipeline.set(task_key, self._serialize(finished))
                pipeline.zrem(self.keys.leases, task.id)
                self._expire_idempotency_index(pipeline, finished)
                pipeline.execute()
                saved = finished
                break
            except WatchError:
                continue
            except RedisError as error:
                raise RedisUnavailableError("Unable to finish task") from error
            finally:
                pipeline.reset()
        if saved is None:
            raise RedisUnavailableError("Task completion could not resolve concurrent updates")
        event_type = {
            TaskStatus.SUCCESS: EventType.TASK_COMPLETED,
            TaskStatus.FAILED: EventType.TASK_FAILED,
            TaskStatus.CANCELLED: EventType.TASK_CANCELLED,
        }.get(status)
        if event_type is not None:
            self._emit(event_type, task=saved)
        return saved

    def _recover_expired_task(self, task_id: str) -> TaskRecord | None:
        task_key = self.keys.task(task_id)
        for _ in range(8):
            pipeline = self.client.pipeline()
            try:
                pipeline.watch(task_key, self.keys.leases, self.keys.queue)
                self._assert_key_types(
                    pipeline,
                    {
                        task_key: {"none", "string"},
                        self.keys.leases: {"none", "zset"},
                        self.keys.queue: {"none", "zset"},
                    },
                    operation="lease recovery",
                )
                lease_score = pipeline.zscore(self.keys.leases, task_id)
                raw_task = pipeline.get(task_key)
                try:
                    current = self._load_task(raw_task)
                except ValidationError:
                    pipeline.multi()
                    pipeline.zrem(self.keys.leases, task_id)
                    pipeline.execute()
                    logger.error(
                        "removed lease index for invalid lease-indexed task task_id=%s",
                        task_id,
                    )
                    return None
                if lease_score is None:
                    pipeline.unwatch()
                    return None
                if (
                    current is None
                    or current.status is not TaskStatus.RUNNING
                    or current.execution_token is None
                    or current.lease_expires_at is None
                ):
                    pipeline.multi()
                    pipeline.zrem(self.keys.leases, task_id)
                    pipeline.execute()
                    return None
                now = self._server_now(pipeline)
                persisted_score = current.lease_expires_at.timestamp()
                if current.lease_expires_at > now or float(lease_score) > now.timestamp():
                    if float(lease_score) != persisted_score:
                        pipeline.multi()
                        pipeline.zadd(self.keys.leases, {task_id: persisted_score})
                        pipeline.execute()
                    else:
                        pipeline.unwatch()
                    return None
                if float(lease_score) != persisted_score:
                    logger.warning(
                        "repairing mismatched expired lease score task_id=%s",
                        task_id,
                    )

                error = ErrorRecord(
                    code="lease_expired",
                    message="task execution lease expired before a fenced terminal update",
                    occurred_at=now,
                )
                if current.cancel_requested:
                    recovered = transition_task(current, TaskStatus.CANCELLED, at=now).model_copy(
                        update={
                            "error": error,
                            "errors": [*current.errors, error],
                        }
                    )
                    outcome_event = EventType.TASK_CANCELLED
                elif current.attempt < current.max_retries + 1:
                    recovered = transition_task(current, TaskStatus.QUEUED, at=now).model_copy(
                        update={
                            "retry_count": current.retry_count + 1,
                            "error": error,
                            "errors": [*current.errors, error],
                            "result": None,
                        }
                    )
                    outcome_event = EventType.TASK_RETRIED
                else:
                    recovered = transition_task(current, TaskStatus.FAILED, at=now).model_copy(
                        update={
                            "error": error,
                            "errors": [*current.errors, error],
                        }
                    )
                    outcome_event = EventType.TASK_FAILED

                index_key = self._idempotency_index_key(recovered)
                if recovered.status is not TaskStatus.QUEUED and index_key is not None:
                    pipeline.watch(index_key)
                    self._assert_key_types(
                        pipeline,
                        {index_key: {"none", "string"}},
                        operation="lease recovery",
                    )

                pipeline.multi()
                pipeline.set(task_key, self._serialize(recovered))
                pipeline.zrem(self.keys.leases, task_id)
                if recovered.status is TaskStatus.QUEUED:
                    pipeline.zadd(self.keys.queue, {task_id: recovered.queued_at.timestamp()})
                else:
                    pipeline.zrem(self.keys.queue, task_id)
                    self._expire_idempotency_index(pipeline, recovered)
                pipeline.execute()
                self._emit(
                    EventType.LEASE_EXPIRED,
                    task=current,
                    metadata={"error_code": "lease_expired"},
                )
                self._emit(
                    outcome_event,
                    task=recovered,
                    metadata={"error_code": "lease_expired"},
                )
                if recovered.status is TaskStatus.QUEUED:
                    self._emit(EventType.TASK_QUEUED, task=recovered)
                return recovered
            except WatchError:
                continue
            finally:
                pipeline.reset()
        return None

    def recover_expired_tasks(self, batch_size: int = 100) -> list[TaskRecord]:
        """Recover a bounded set of leases selected by Redis server time."""
        if batch_size <= 0:
            raise ValueError("recovery batch size must be greater than zero")
        try:
            now = self._server_now(self.client)
            task_ids = self.client.zrangebyscore(
                self.keys.leases,
                "-inf",
                now.timestamp(),
                start=0,
                num=batch_size,
            )
            recovered = []
            for task_id in task_ids:
                try:
                    if task := self._recover_expired_task(task_id):
                        recovered.append(task)
                except RedisUnavailableError:
                    # One malformed record or locally inconsistent key must not starve later
                    # expired leases in this bounded scan. A Redis-wide outage is retried next pass.
                    logger.exception("unable to recover one expired lease task_id=%s", task_id)
            return recovered
        except RedisError as error:
            raise RedisUnavailableError("Unable to recover expired task leases") from error

    def record_task_started(self, task: TaskRecord) -> None:
        """Record execution start only while the worker/token still owns the lease."""
        task_key = self.keys.task(task.id)
        for _ in range(8):
            pipeline = self.client.pipeline()
            try:
                pipeline.watch(task_key)
                self._assert_key_types(
                    pipeline,
                    {task_key: {"none", "string"}},
                    operation="record task start",
                )
                current = self._load_task(pipeline.get(task_key))
                if current is None:
                    raise StaleExecutionError("Task no longer exists", {"task_id": task.id})
                now = self._server_now(pipeline)
                self._assert_execution_owner(current, task, now, allow_legacy=True)
                started = current.model_copy(update={"started_at": now})
                pipeline.multi()
                pipeline.set(task_key, self._serialize(started))
                pipeline.execute()
                self._emit(EventType.TASK_STARTED, task=started)
                return
            except WatchError:
                continue
            except RedisError as error:
                raise RedisUnavailableError("Unable to record task start") from error
            finally:
                pipeline.reset()
        raise RedisUnavailableError("Task start could not resolve concurrent updates")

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
                output.write(
                    task.model_dump_json(
                        exclude={
                            "execution_token",
                            "idempotency_key_digest",
                            "idempotency_retention_seconds",
                        }
                    )
                    + "\n"
                )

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
