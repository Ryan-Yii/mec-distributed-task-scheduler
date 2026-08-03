"""One authoritative implementation of task lifecycle transitions."""

from dataclasses import dataclass
from datetime import datetime

from mec_scheduler.domain.enums import TaskStatus
from mec_scheduler.domain.models import TaskRecord, utc_now


@dataclass
class InvalidTaskTransition(ValueError):
    """Raised when a lifecycle change contradicts the documented state machine."""

    source: TaskStatus
    target: TaskStatus

    def __str__(self) -> str:
        return f"cannot transition task from {self.source} to {self.target}"


ALLOWED_TRANSITIONS: dict[TaskStatus, set[TaskStatus]] = {
    TaskStatus.PENDING: {TaskStatus.QUEUED, TaskStatus.CANCELLED},
    TaskStatus.QUEUED: {TaskStatus.RUNNING, TaskStatus.CANCELLED},
    TaskStatus.RUNNING: {
        TaskStatus.QUEUED,
        TaskStatus.SUCCESS,
        TaskStatus.FAILED,
        TaskStatus.CANCELLED,
    },
    TaskStatus.SUCCESS: set(),
    TaskStatus.FAILED: set(),
    TaskStatus.CANCELLED: set(),
}


def transition_task(
    task: TaskRecord,
    target: TaskStatus,
    *,
    worker_id: str | None = None,
    result: dict[str, object] | None = None,
    at: datetime | None = None,
) -> TaskRecord:
    """Return a timestamped copy after validating an allowed lifecycle transition."""
    if target not in ALLOWED_TRANSITIONS[task.status]:
        raise InvalidTaskTransition(task.status, target)

    now = at or utc_now()
    changes: dict[str, object] = {"status": target}
    if target is TaskStatus.QUEUED:
        changes.update(
            queued_at=now,
            worker_id=None,
            cancel_requested=False,
            execution_token=None,
            claimed_at=None,
            lease_expires_at=None,
            last_renewed_at=None,
        )
    elif target is TaskStatus.RUNNING:
        changes.update(started_at=now, worker_id=worker_id)
    elif target in {TaskStatus.SUCCESS, TaskStatus.FAILED, TaskStatus.CANCELLED}:
        changes.update(
            finished_at=now,
            execution_token=None,
            lease_expires_at=None,
            last_renewed_at=None,
        )
    if result is not None:
        changes["result"] = result
    return task.model_copy(update=changes)
