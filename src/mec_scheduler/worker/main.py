"""CLI entry point used by the worker Docker service."""

import os

from mec_scheduler.core.config import get_settings
from mec_scheduler.core.logging import configure_logging
from mec_scheduler.queue.redis_client import create_redis_client
from mec_scheduler.queue.repository import TaskRepository
from mec_scheduler.tasks.builtin import builtin_registry
from mec_scheduler.worker.runner import WorkerRunner


def main() -> None:
    """Start one uniquely identified worker process."""
    settings = get_settings()
    worker_id = os.getenv("WORKER_ID")
    configure_logging("worker", settings.log_level)
    runner = WorkerRunner(
        worker_id,
        TaskRepository(
            create_redis_client(settings.redis_url),
            task_lease_seconds=settings.task_lease_seconds,
        ),
        builtin_registry,
        settings.worker_heartbeat_interval_seconds,
        lease_renew_interval_seconds=settings.task_lease_renew_interval_seconds,
    )
    runner.run_forever()


if __name__ == "__main__":
    main()
