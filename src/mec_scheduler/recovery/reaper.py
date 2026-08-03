"""Independent bounded scanner for expired task leases."""

import logging
import threading
import time
from collections.abc import Callable

from mec_scheduler.core.exceptions import RedisUnavailableError
from mec_scheduler.queue.repository import TaskRepository

logger = logging.getLogger(__name__)


class TaskLeaseReaper:
    """Recover expired leases without allowing every worker to scan task state."""

    def __init__(
        self,
        repository: TaskRepository,
        *,
        batch_size: int,
        scan_interval_seconds: float = 2,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        if batch_size <= 0:
            raise ValueError("recovery batch size must be greater than zero")
        if scan_interval_seconds <= 0:
            raise ValueError("recovery scan interval must be greater than zero")
        self.repository = repository
        self.batch_size = batch_size
        self.scan_interval_seconds = scan_interval_seconds
        self.sleeper = sleeper

    def run_once(self) -> int:
        """Recover one bounded batch and return the number of state changes."""
        return len(self.repository.recover_expired_tasks(self.batch_size))

    def run_forever(self, stop_event: threading.Event | None = None) -> None:
        """Scan until an optional cooperative stop is requested."""
        while stop_event is None or not stop_event.is_set():
            try:
                self.run_once()
            except RedisUnavailableError:
                logger.exception("lease recovery scan failed because Redis is unavailable")
            self.sleeper(self.scan_interval_seconds)
