"""CLI entry point for the single configured recovery scanner."""

from mec_scheduler.core.config import get_settings
from mec_scheduler.core.logging import configure_logging
from mec_scheduler.queue.redis_client import create_redis_client
from mec_scheduler.queue.repository import TaskRepository
from mec_scheduler.recovery.reaper import TaskLeaseReaper


def main() -> None:
    settings = get_settings()
    configure_logging("recovery", settings.log_level)
    repository = TaskRepository(
        create_redis_client(settings.redis_url),
        task_lease_seconds=settings.task_lease_seconds,
    )
    TaskLeaseReaper(
        repository,
        batch_size=settings.recovery_batch_size,
        scan_interval_seconds=settings.recovery_scan_interval_seconds,
    ).run_forever()


if __name__ == "__main__":
    main()
