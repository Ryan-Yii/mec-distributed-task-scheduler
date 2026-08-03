"""Run one worker iteration for process-crash and recovery smoke tests."""

import argparse

from mec_scheduler.queue.redis_client import create_redis_client
from mec_scheduler.queue.repository import TaskRepository
from mec_scheduler.tasks.builtin import builtin_registry
from mec_scheduler.worker.runner import WorkerRunner


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--redis-url", required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--worker-id", required=True)
    parser.add_argument("--lease-seconds", type=float, required=True)
    parser.add_argument("--renew-interval", type=float, required=True)
    arguments = parser.parse_args()
    repository = TaskRepository(
        create_redis_client(arguments.redis_url),
        prefix=arguments.prefix,
        task_lease_seconds=arguments.lease_seconds,
    )
    WorkerRunner(
        arguments.worker_id,
        repository,
        builtin_registry,
        heartbeat_interval_seconds=0.1,
        lease_renew_interval_seconds=arguments.renew_interval,
    ).run_once()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
