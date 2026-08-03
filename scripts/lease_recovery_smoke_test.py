"""Real-Redis crash, recovery, fencing, export, and validation smoke test."""

import argparse
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4

from mec_scheduler.core.exceptions import StaleExecutionError
from mec_scheduler.domain.enums import SchedulingPolicyName, TaskStatus
from mec_scheduler.domain.models import TaskRecord
from mec_scheduler.events import EventType
from mec_scheduler.experiment_validation import validate_experiment_data
from mec_scheduler.queue.redis_client import create_redis_client
from mec_scheduler.queue.repository import TaskRepository
from mec_scheduler.recovery.reaper import TaskLeaseReaper
from mec_scheduler.tasks.builtin import builtin_registry
from mec_scheduler.worker.runner import WorkerRunner

ROOT = Path(__file__).resolve().parents[1]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--redis-url", default="redis://localhost:6379/15")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--prefix", default=f"lease-smoke:{uuid4().hex}")
    arguments = parser.parse_args(argv)

    lease_seconds = 0.5
    repository = TaskRepository(
        create_redis_client(arguments.redis_url),
        prefix=arguments.prefix,
        task_lease_seconds=lease_seconds,
    )
    repository.ping()
    repository.set_policy(SchedulingPolicyName.FIFO)
    task = repository.enqueue(
        TaskRecord(
            id=f"lease-smoke-{uuid4().hex}",
            task_type="sleep",
            payload={"seconds": 2},
            timeout_seconds=5,
            max_retries=1,
            run_id=f"run-{uuid4()}",
        ),
        SchedulingPolicyName.FIFO,
    )

    worker_a = subprocess.Popen(
        [
            sys.executable,
            str(ROOT / "scripts" / "run_one_worker.py"),
            "--redis-url",
            arguments.redis_url,
            "--prefix",
            arguments.prefix,
            "--worker-id",
            "worker-a",
            "--lease-seconds",
            str(lease_seconds),
            "--renew-interval",
            "0.1",
        ],
        cwd=ROOT,
        start_new_session=True,
    )
    claimed = None
    try:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            current = repository.get_task(task.id)
            if current.status is TaskStatus.RUNNING:
                claimed = current
                break
            if worker_a.poll() is not None:
                raise RuntimeError("worker A exited before claiming the task")
            time.sleep(0.02)
        if claimed is None:
            raise RuntimeError("worker A did not claim before the smoke deadline")
        os.killpg(worker_a.pid, signal.SIGKILL)
        worker_a.wait(timeout=5)

        reaper = TaskLeaseReaper(repository, batch_size=10, scan_interval_seconds=0.05)
        recovered = 0
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and recovered == 0:
            recovered = reaper.run_once()
            if recovered == 0:
                time.sleep(0.05)
        if recovered != 1:
            raise RuntimeError("reaper did not recover worker A's expired lease")

        WorkerRunner(
            "worker-b",
            repository,
            builtin_registry,
            heartbeat_interval_seconds=0.1,
            lease_renew_interval_seconds=0.1,
        ).run_once()
        completed = repository.get_task(task.id)
        if completed.status is not TaskStatus.SUCCESS or completed.attempt != 2:
            raise RuntimeError(
                f"worker B did not complete recovered attempt: {completed.status} "
                f"attempt={completed.attempt}"
            )
        try:
            repository.finish_task(claimed, TaskStatus.SUCCESS, result={"worker": "stale-a"})
        except StaleExecutionError:
            pass
        else:
            raise RuntimeError("stale worker A token unexpectedly wrote a terminal result")

        arguments.output_dir.mkdir(parents=True, exist_ok=True)
        tasks_path = arguments.output_dir / "tasks.jsonl"
        events_path = arguments.output_dir / "events.jsonl"
        repository.export_tasks_jsonl(tasks_path)
        repository.export_events_jsonl(events_path)
        tasks, _ = repository.list_tasks(limit=100)
        events = repository.list_events()
        errors = validate_experiment_data(tasks, events, task.run_id)
        if errors:
            raise RuntimeError("; ".join(errors))
        terminal_events = [
            event
            for event in events
            if event.event_type
            in {EventType.TASK_COMPLETED, EventType.TASK_FAILED, EventType.TASK_CANCELLED}
        ]
        if len(terminal_events) != 1:
            raise RuntimeError(f"expected one terminal event, found {len(terminal_events)}")
        if sum(event.event_type is EventType.LEASE_EXPIRED for event in events) != 1:
            raise RuntimeError("expected exactly one lease_expired event")
        print(
            f"Lease recovery smoke passed: task_id={task.id} attempt={completed.attempt} "
            f"events={len(events)} prefix={arguments.prefix}"
        )
        return 0
    finally:
        if worker_a.poll() is None:
            os.killpg(worker_a.pid, signal.SIGKILL)
            worker_a.wait(timeout=5)


if __name__ == "__main__":
    raise SystemExit(main())
