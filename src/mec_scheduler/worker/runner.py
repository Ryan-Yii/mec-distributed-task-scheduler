"""Polling worker that claims, executes, retries, and records one task at a time."""

import logging
import time
from uuid import uuid4

from mec_scheduler.domain.enums import TaskStatus, WorkerState
from mec_scheduler.domain.models import WorkerCapability
from mec_scheduler.queue.repository import TaskRepository
from mec_scheduler.tasks.registry import TaskRegistry
from mec_scheduler.worker.executor import ExecutionOutcome, execute_with_timeout
from mec_scheduler.worker.heartbeat import HeartbeatService

logger = logging.getLogger(__name__)


class WorkerRunner:
    """Run a worker lifecycle against one Redis-backed scheduler."""

    def __init__(
        self,
        worker_id: str | None,
        repository: TaskRepository,
        registry: TaskRegistry,
        heartbeat_interval_seconds: float,
        capability: WorkerCapability | None = None,
    ) -> None:
        self.worker_id = worker_id or f"worker-{uuid4().hex[:8]}"
        self.repository = repository
        self.registry = registry
        self.heartbeat = HeartbeatService(repository, self.worker_id, capability)
        self.heartbeat_interval_seconds = heartbeat_interval_seconds

    def run_once(self, force_failure: str | None = None) -> bool:
        """Claim and process at most one task; return whether work was claimed."""
        self.heartbeat.register()
        task = self.repository.claim_next(self.worker_id, self.repository.get_policy())
        if task is None:
            self.heartbeat.update(WorkerState.IDLE)
            return False
        self.heartbeat.update(WorkerState.BUSY, task.id)
        self.repository.record_task_started(task)
        logger.info("worker_id=%s task_id=%s started", self.worker_id, task.id)
        if force_failure is not None:
            outcome_kind = ExecutionOutcome.FAILURE
            outcome_result = None
            outcome_error = force_failure
        else:
            try:
                handler = self.registry.get(task.task_type)
                outcome = execute_with_timeout(
                    handler,
                    task,
                    task.timeout_seconds,
                    cancel_requested=lambda: self.repository.get_task(task.id).cancel_requested,
                )
                outcome_kind, outcome_result, outcome_error = (
                    outcome.kind,
                    outcome.result,
                    outcome.error,
                )
            except KeyError:
                outcome_kind = ExecutionOutcome.FAILURE
                outcome_result = None
                outcome_error = f"unsupported task type: {task.task_type}"

        # Reload after execution so a concurrent API cancellation request is honored.
        latest_task = self.repository.get_task(task.id)
        if latest_task.cancel_requested:
            self.repository.finish_task(task, TaskStatus.CANCELLED)
        elif outcome_kind is ExecutionOutcome.SUCCESS:
            self.repository.finish_task(task, TaskStatus.SUCCESS, result=outcome_result)
            self.repository.record_worker_outcome(self.worker_id, succeeded=True)
        else:
            code = "TASK_TIMEOUT" if outcome_kind is ExecutionOutcome.TIMEOUT else "EXECUTION_ERROR"
            if task.retry_count < task.max_retries:
                self.repository.retry_task(task, code, outcome_error or "execution failed")
            else:
                self.repository.finish_task(
                    task,
                    TaskStatus.FAILED,
                    error_code=code,
                    error_message=outcome_error or "execution failed",
                )
                self.repository.record_worker_outcome(self.worker_id, succeeded=False)
        self.heartbeat.update(WorkerState.IDLE)
        return True

    def run_forever(self) -> None:
        """Poll forever, allowing compose to provide process restart semantics."""
        self.heartbeat.register()
        try:
            while True:
                self.run_once()
                time.sleep(self.heartbeat_interval_seconds)
        finally:
            self.heartbeat.stop()
