"""Persistent models used by Redis repositories and services."""

from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator

from mec_scheduler.domain.enums import SchedulingPolicyName, TaskStatus, WorkerState


def utc_now() -> datetime:
    """Return an aware UTC timestamp."""
    return datetime.now(timezone.utc)


class ErrorRecord(BaseModel):
    """A serializable execution failure retained across retries."""

    model_config = ConfigDict(extra="forbid")

    code: str
    message: str
    occurred_at: datetime = Field(default_factory=utc_now)


class TaskRecord(BaseModel):
    """The complete persisted lifecycle of one safe, registered task."""

    model_config = ConfigDict(extra="forbid")

    id: str = Field(default_factory=lambda: str(uuid4()))
    task_type: str
    payload: dict[str, Any]
    priority: int = Field(default=0, ge=0, le=100)
    estimated_duration_seconds: float = Field(default=1, ge=0.1, le=120)
    timeout_seconds: int = Field(default=60, ge=1, le=120)
    max_retries: int = Field(default=2, ge=0, le=5)
    retry_count: int = Field(default=0, ge=0)
    status: TaskStatus = TaskStatus.PENDING
    created_at: datetime = Field(default_factory=utc_now)
    queued_at: datetime | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    worker_id: str | None = None
    result: dict[str, Any] | None = None
    error: ErrorRecord | None = None
    errors: list[ErrorRecord] = Field(default_factory=list)
    cancel_requested: bool = False
    scheduling_policy: SchedulingPolicyName | None = None

    @field_validator("created_at", "queued_at", "started_at", "finished_at")
    @classmethod
    def timestamps_are_aware(cls, value: datetime | None) -> datetime | None:
        """Reject naive timestamps so JSON records stay consistently UTC-aware."""
        if value is not None and value.tzinfo is None:
            raise ValueError("timestamps must include a timezone")
        return value


class WorkerRecord(BaseModel):
    """Persisted worker registration and liveness data."""

    model_config = ConfigDict(extra="forbid")

    worker_id: str
    state: WorkerState = WorkerState.IDLE
    current_task_id: str | None = None
    registered_at: datetime = Field(default_factory=utc_now)
    last_heartbeat_at: datetime = Field(default_factory=utc_now)
    completed_tasks: int = 0
    failed_tasks: int = 0
