"""First-in-first-out queue discipline."""

from mec_scheduler.domain.models import TaskRecord
from mec_scheduler.scheduling.base import BaseSchedulingPolicy


class FifoPolicy(BaseSchedulingPolicy):
    """Prefer the earliest created task."""

    name = "fifo"

    def key(self, task: TaskRecord) -> tuple[object, ...]:
        return (task.created_at, task.id)
