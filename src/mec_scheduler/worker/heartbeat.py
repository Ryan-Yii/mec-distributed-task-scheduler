"""Heartbeat helper that exposes worker state from a single call site."""

from mec_scheduler.domain.enums import WorkerState
from mec_scheduler.domain.models import WorkerRecord
from mec_scheduler.queue.repository import TaskRepository


class HeartbeatService:
    """Registers and refreshes worker liveness records."""

    def __init__(self, repository: TaskRepository, worker_id: str) -> None:
        self.repository = repository
        self.worker_id = worker_id

    def register(self) -> WorkerRecord:
        """Create or refresh an idle registration at startup."""
        return self.repository.heartbeat(self.worker_id, WorkerState.IDLE)

    def update(self, state: WorkerState, task_id: str | None = None) -> WorkerRecord:
        """Write state and current task alongside the timestamp."""
        return self.repository.heartbeat(self.worker_id, state, task_id)

    def stop(self) -> WorkerRecord:
        """Best-effort stopped state for normal worker shutdown."""
        return self.update(WorkerState.STOPPED)
