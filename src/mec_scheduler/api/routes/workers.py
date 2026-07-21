"""Worker liveness read model."""

from fastapi import APIRouter

from mec_scheduler.api.dependencies import RepositoryDependency, SettingsDependency
from mec_scheduler.domain.schemas import WorkerView

router = APIRouter(prefix="/workers", tags=["workers"])


@router.get("", response_model=list[WorkerView])
def list_workers(
    repository: RepositoryDependency, settings: SettingsDependency
) -> list[WorkerView]:
    """List registrations and their derived online/offline status."""
    return repository.list_workers(settings.worker_offline_after_seconds)
