"""FastAPI dependency constructors; routes never manipulate Redis directly."""

from typing import Annotated

from fastapi import Depends

from mec_scheduler.core.config import Settings, get_settings
from mec_scheduler.queue.redis_client import create_redis_client
from mec_scheduler.queue.repository import TaskRepository


def get_repository(settings: Annotated[Settings, Depends(get_settings)]) -> TaskRepository:
    """Build a repository per dependency scope around the configured Redis URL."""
    return TaskRepository(
        create_redis_client(settings.redis_url),
        task_lease_seconds=settings.task_lease_seconds,
    )


SettingsDependency = Annotated[Settings, Depends(get_settings)]
RepositoryDependency = Annotated[TaskRepository, Depends(get_repository)]
