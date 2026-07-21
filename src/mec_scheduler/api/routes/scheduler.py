"""Runtime scheduler policy query and update endpoint."""

from fastapi import APIRouter

from mec_scheduler.api.dependencies import RepositoryDependency
from mec_scheduler.domain.schemas import PolicyResponse, PolicyUpdateRequest

router = APIRouter(prefix="/scheduler", tags=["scheduler"])


@router.get("/policy", response_model=PolicyResponse)
def get_policy(repository: RepositoryDependency) -> PolicyResponse:
    """Return the policy used by each future claim."""
    return PolicyResponse(policy=repository.get_policy())


@router.put("/policy", response_model=PolicyResponse)
def update_policy(request: PolicyUpdateRequest, repository: RepositoryDependency) -> PolicyResponse:
    """Change the policy; existing queued records are sorted at their next claim."""
    return PolicyResponse(policy=repository.set_policy(request.policy))
