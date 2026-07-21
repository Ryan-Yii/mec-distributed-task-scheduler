"""Priority-first scheduling."""

from mec_scheduler.domain.models import TaskRecord
from mec_scheduler.scheduling.base import BaseSchedulingPolicy


class PriorityPolicy(BaseSchedulingPolicy):
    """Prefer greater priority values, then older creation time."""

    name = "priority"

    def key(self, task: TaskRecord) -> tuple[object, ...]:
        return (-task.priority, task.created_at, task.id)
