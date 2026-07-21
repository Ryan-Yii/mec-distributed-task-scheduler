"""Estimated-duration-first scheduling."""

from mec_scheduler.domain.models import TaskRecord
from mec_scheduler.scheduling.base import BaseSchedulingPolicy


class ShortestJobFirstPolicy(BaseSchedulingPolicy):
    """Prefer lower estimated duration, then older creation time."""

    name = "shortest_job_first"

    def key(self, task: TaskRecord) -> tuple[object, ...]:
        return (task.estimated_duration_seconds, task.created_at, task.id)
