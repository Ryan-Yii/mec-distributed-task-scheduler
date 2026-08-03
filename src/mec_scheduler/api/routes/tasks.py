"""Task submission, query, and cooperative cancellation routes."""

from fastapi import APIRouter, HTTPException, Query, status
from pydantic import ValidationError

from mec_scheduler.api.dependencies import RepositoryDependency, SettingsDependency
from mec_scheduler.domain.enums import TaskStatus
from mec_scheduler.domain.models import TaskRecord
from mec_scheduler.domain.schemas import (
    TaskBatchCreateRequest,
    TaskCreateRequest,
    TaskListResponse,
    TaskView,
)
from mec_scheduler.tasks.builtin import builtin_registry

router = APIRouter(prefix="/tasks", tags=["tasks"])
STATUS_FILTER = Query(default=None, alias="status")


def _validated_record(request: TaskCreateRequest, settings: SettingsDependency) -> TaskRecord:
    """Build a record only after task type and typed payload are safe."""
    try:
        payload = builtin_registry.validate_payload(request.task_type, request.payload)
    except KeyError as error:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail={
                "code": "UNKNOWN_TASK_TYPE",
                "message": f"Unsupported task type: {request.task_type}",
                "details": {"task_type": request.task_type},
            },
        ) from error
    except ValidationError as error:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail={
                "code": "INVALID_TASK_PAYLOAD",
                "message": "Task payload is invalid",
                "details": {"validation_errors": error.errors()},
            },
        ) from error
    return TaskRecord(
        task_type=request.task_type,
        payload=payload.model_dump(),
        priority=request.priority,
        estimated_duration_seconds=request.estimated_duration_seconds,
        timeout_seconds=request.timeout_seconds or settings.default_task_timeout_seconds,
        max_retries=request.max_retries
        if request.max_retries is not None
        else settings.default_max_retries,
    )


@router.post("", response_model=TaskView, status_code=status.HTTP_201_CREATED)
def create_task(
    request: TaskCreateRequest, repository: RepositoryDependency, settings: SettingsDependency
) -> TaskRecord:
    """Validate a predefined task and enqueue it under the active policy."""
    task = _validated_record(request, settings)
    policy = repository.get_policy()
    if request.idempotency_key is None:
        return repository.enqueue(task, policy)
    return repository.enqueue_idempotent(
        task,
        policy,
        request.idempotency_key,
        retention_seconds=settings.idempotency_retention_seconds,
    )


@router.post("/batch", response_model=list[TaskView], status_code=status.HTTP_201_CREATED)
def create_task_batch(
    request: TaskBatchCreateRequest, repository: RepositoryDependency, settings: SettingsDependency
) -> list[TaskRecord]:
    """Submit a bounded batch; each item uses the same validation as a single task."""
    policy = repository.get_policy()
    records = []
    for request_task in request.tasks:
        task = _validated_record(request_task, settings)
        if request_task.idempotency_key is None:
            records.append(repository.enqueue(task, policy))
        else:
            records.append(
                repository.enqueue_idempotent(
                    task,
                    policy,
                    request_task.idempotency_key,
                    retention_seconds=settings.idempotency_retention_seconds,
                )
            )
    return records


@router.get("", response_model=TaskListResponse)
def list_tasks(
    repository: RepositoryDependency,
    status_filter: TaskStatus | None = STATUS_FILTER,
    task_type: str | None = None,
    worker_id: str | None = None,
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
) -> TaskListResponse:
    """List newest tasks with optional status, type, and worker filtering."""
    tasks, total = repository.list_tasks(
        status=status_filter,
        task_type=task_type,
        worker_id=worker_id,
        limit=limit,
        offset=offset,
    )
    return TaskListResponse(tasks=tasks, total=total, limit=limit, offset=offset)


@router.get("/{task_id}", response_model=TaskView)
def get_task(task_id: str, repository: RepositoryDependency) -> TaskRecord:
    """Fetch one task lifecycle record."""
    return repository.get_task(task_id)


@router.post("/{task_id}/cancel", response_model=TaskView)
def cancel_task(task_id: str, repository: RepositoryDependency) -> TaskRecord:
    """Cancel queued work immediately or request cooperation from running work."""
    return repository.request_cancel(task_id)
