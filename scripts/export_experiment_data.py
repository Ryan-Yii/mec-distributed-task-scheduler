"""Export task and structured event records from one Redis namespace."""

import argparse
from pathlib import Path

from mec_scheduler.queue.redis_client import create_redis_client
from mec_scheduler.queue.repository import TaskRepository


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--redis-url", default="redis://localhost:6379/0")
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--tasks", type=Path, required=True)
    parser.add_argument("--events", type=Path, required=True)
    arguments = parser.parse_args(argv)
    repository = TaskRepository(create_redis_client(arguments.redis_url), prefix=arguments.prefix)
    repository.export_tasks_jsonl(arguments.tasks)
    repository.export_events_jsonl(arguments.events)
    print(f"Exported tasks to {arguments.tasks} and events to {arguments.events}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
