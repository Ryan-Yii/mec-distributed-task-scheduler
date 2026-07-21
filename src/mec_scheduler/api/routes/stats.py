"""Safe aggregate statistics for dashboard and demos."""

from fastapi import APIRouter

from mec_scheduler.api.dependencies import RepositoryDependency, SettingsDependency
from mec_scheduler.domain.schemas import StatsResponse

router = APIRouter(prefix="/stats", tags=["stats"])


@router.get("", response_model=StatsResponse)
def get_stats(repository: RepositoryDependency, settings: SettingsDependency) -> StatsResponse:
    """Return finite scheduler and worker aggregates."""
    return repository.stats(settings.worker_offline_after_seconds)
