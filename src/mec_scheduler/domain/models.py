"""Persistent models used by Redis repositories and services."""

from datetime import datetime, timezone
from typing import Any, cast
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator

from mec_scheduler.core.serialization import normalize_json_object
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
    run_id: str | None = Field(default=None, min_length=1, max_length=128)
    estimated_size: int | None = Field(default=None, ge=0, le=10_000_000)
    attempt: int = Field(default=0, ge=0)
    execution_token: str | None = Field(default=None, min_length=32, max_length=64)
    claimed_at: datetime | None = None
    lease_expires_at: datetime | None = None
    last_renewed_at: datetime | None = None
    idempotency_key_digest: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    idempotency_retention_seconds: int | None = Field(default=None, ge=1, le=2_592_000)

    @field_validator(
        "created_at",
        "queued_at",
        "started_at",
        "finished_at",
        "claimed_at",
        "lease_expires_at",
        "last_renewed_at",
    )
    @classmethod
    def timestamps_are_aware(cls, value: datetime | None) -> datetime | None:
        """Reject naive timestamps so JSON records stay consistently UTC-aware."""
        if value is not None and value.tzinfo is None:
            raise ValueError("timestamps must include a timezone")
        return value

    @property
    def is_legacy_unleased(self) -> bool:
        """Identify old running records that have no safe automatic expiry evidence."""
        return self.status is TaskStatus.RUNNING and self.execution_token is None


class WorkerCapability(BaseModel):
    """Bounded generic capability metadata shared by registration and heartbeat."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    worker_type: str = Field(default="general", min_length=1, max_length=64)
    capacity: int = Field(default=1, ge=1, le=10_000)
    active_tasks: int = Field(default=0, ge=0, le=10_000)
    queue_depth: int = Field(default=0, ge=0, le=1_000_000)
    tags: dict[str, str | int | float | bool] = Field(default_factory=dict, max_length=32)

    @field_validator("tags")
    @classmethod
    def tags_are_bounded_json_scalars(
        cls, value: dict[str, str | int | float | bool]
    ) -> dict[str, str | int | float | bool]:
        for key, tag_value in value.items():
            if not key or len(key) > 64:
                raise ValueError("worker tag keys must be 1-64 characters")
            if isinstance(tag_value, str) and len(tag_value) > 256:
                raise ValueError("worker string tag values must be at most 256 characters")
        return cast(
            dict[str, str | int | float | bool],
            normalize_json_object(
                value,
                label="worker tags",
                max_bytes=4096,
                reject_sensitive=True,
                reject_credential_urls=True,
            ),
        )


class WorkerRecord(WorkerCapability):
    """Persisted worker registration and liveness data."""

    worker_id: str
    state: WorkerState = WorkerState.IDLE
    current_task_id: str | None = None
    registered_at: datetime = Field(default_factory=utc_now)
    last_heartbeat_at: datetime = Field(default_factory=utc_now)
    completed_tasks: int = 0
    failed_tasks: int = 0
