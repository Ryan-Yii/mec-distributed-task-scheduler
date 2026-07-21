"""Unauthenticated liveness and Redis readiness endpoints."""

from fastapi import APIRouter

from mec_scheduler.api.dependencies import RepositoryDependency

router = APIRouter(tags=["health"])


@router.get("/health")
def health() -> dict[str, str]:
    """Return process liveness without requiring Redis."""
    return {"status": "ok"}


@router.get("/ready")
def ready(repository: RepositoryDependency) -> dict[str, str]:
    """Return readiness only after the repository can reach Redis."""
    repository.ping()
    return {"status": "ready"}
