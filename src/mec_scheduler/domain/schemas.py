"""FastAPI request and response schemas separate from persistent records."""

from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from mec_scheduler.domain.enums import SchedulingPolicyName, TaskStatus
from mec_scheduler.domain.models import ErrorRecord, WorkerRecord


class TaskCreateRequest(BaseModel):
    """Safe task submission parameters before registry payload validation."""

    model_config = ConfigDict(extra="forbid")

    task_type: str = Field(min_length=1, max_length=64)
    payload: dict[str, Any]
    priority: int = Field(default=0, ge=0, le=100)
    estimated_duration_seconds: float = Field(default=1, ge=0.1, le=120)
    timeout_seconds: int | None = Field(default=None, ge=1, le=120)
    max_retries: int | None = Field(default=None, ge=0, le=5)
    idempotency_key: str | None = Field(
        default=None, min_length=1, max_length=128, pattern=r"^[A-Za-z0-9._:-]+$"
    )


class TaskBatchCreateRequest(BaseModel):
    """Bounded task batch to prevent unbounded API requests."""

    model_config = ConfigDict(extra="forbid")

    tasks: list[TaskCreateRequest] = Field(min_length=1, max_length=100)


class TaskView(BaseModel):
    """Public task lifecycle fields; the execution fencing token is intentionally private."""

    model_config = ConfigDict(from_attributes=True)

    id: str
    task_type: str
    payload: dict[str, Any]
    priority: int
    estimated_duration_seconds: float
    timeout_seconds: int
    max_retries: int
    retry_count: int
    status: TaskStatus
    created_at: datetime
    queued_at: datetime | None
    started_at: datetime | None
    finished_at: datetime | None
    worker_id: str | None
    result: dict[str, Any] | None
    error: ErrorRecord | None
    errors: list[ErrorRecord]
    cancel_requested: bool
    scheduling_policy: SchedulingPolicyName | None
    run_id: str | None
    estimated_size: int | None
    attempt: int
    claimed_at: datetime | None
    lease_expires_at: datetime | None
    last_renewed_at: datetime | None


class TaskListResponse(BaseModel):
    """Paginated task listing."""

    tasks: list[TaskView]
    total: int
    limit: int
    offset: int


class WorkerView(WorkerRecord):
    """Worker record enriched with derived online status."""

    online: bool


class PolicyResponse(BaseModel):
    """Current configured policy."""

    policy: SchedulingPolicyName


class PolicyUpdateRequest(BaseModel):
    """Validated policy switch request."""

    policy: SchedulingPolicyName


class StatsResponse(BaseModel):
    """Aggregate values that remain finite for an empty system."""

    total_tasks: int
    task_status_counts: dict[TaskStatus, int]
    success_rate: float
    average_wait_seconds: float
    average_execution_seconds: float
    online_workers: int
    offline_workers: int
    scheduling_policy: SchedulingPolicyName
    queue_length: int
    task_type_counts: dict[str, int]


class ErrorBody(BaseModel):
    """Stable error payload nested by FastAPI exception handlers."""

    code: str
    message: str
    details: dict[str, Any] = Field(default_factory=dict)


class ErrorResponse(BaseModel):
    """Uniform public error response."""

    error: ErrorBody
