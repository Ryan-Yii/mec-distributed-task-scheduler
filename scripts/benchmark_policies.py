"""Run a small reproducible benchmark of the scheduler's existing policies.

The benchmark submits the same deterministic safe workload for FIFO, SJF, and
Priority. Each policy uses a temporary Redis key namespace that is removed only
after its own records have been exported.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from redis import Redis

from mec_scheduler.benchmarking import (
    benchmark_policy_prefix,
    build_task_records,
    delete_benchmark_namespace,
    generate_sleep_workload,
    sanitized_redis_connection,
    summarize_records,
    workload_rows,
)
from mec_scheduler.domain.enums import SchedulingPolicyName
from mec_scheduler.queue.repository import TaskRepository
from mec_scheduler.tasks.builtin import builtin_registry
from mec_scheduler.worker.runner import WorkerRunner


def utc_timestamp() -> str:
    """Return an ISO 8601 UTC time suitable for run metadata."""
    return datetime.now(timezone.utc).isoformat()


def docker_version() -> str | None:
    """Record the Docker CLI version when available, without host details."""
    try:
        return subprocess.check_output(
            ["docker", "version", "--format", "{{.Client.Version}}"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def git_revision(project_root: Path) -> str | None:
    """Record the checked-out revision when Git metadata is available."""
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=project_root, text=True, stderr=subprocess.DEVNULL
        ).strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def run_workers(
    *,
    redis_url: str,
    prefix: str,
    worker_count: int,
) -> None:
    """Drain one namespace with concurrent WorkerRunner instances."""
    barrier = threading.Barrier(worker_count + 1)

    def consume(worker_index: int) -> None:
        client = Redis.from_url(redis_url, decode_responses=True)
        repository = TaskRepository(client, prefix=prefix)
        runner = WorkerRunner(
            worker_id=f"benchmark-worker-{worker_index + 1}",
            repository=repository,
            registry=builtin_registry,
            heartbeat_interval_seconds=0.1,
        )
        barrier.wait()
        while runner.run_once():
            pass
        client.close()

    with ThreadPoolExecutor(max_workers=worker_count) as pool:
        futures = [pool.submit(consume, index) for index in range(worker_count)]
        barrier.wait()
        for future in futures:
            future.result()


def run_policy(
    *,
    client: Redis,
    redis_url: str,
    namespace: str,
    policy: SchedulingPolicyName,
    worker_count: int,
    workload: list[Any],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Submit and execute the shared workload under one selected policy."""
    prefix = benchmark_policy_prefix(namespace, policy)
    delete_benchmark_namespace(client, prefix)
    repository = TaskRepository(client, prefix=prefix)
    repository.set_policy(policy)
    records = build_task_records(workload)

    started_at = utc_timestamp()
    started = time.monotonic()
    for record in records:
        repository.enqueue(record, policy)
    run_workers(redis_url=redis_url, prefix=prefix, worker_count=worker_count)
    elapsed = time.monotonic() - started
    finished_at = utc_timestamp()

    persisted, total = repository.list_tasks(limit=100_000)
    if total != len(records):
        raise RuntimeError(f"expected {len(records)} task records, found {total}")
    summary = summarize_records(persisted, elapsed)
    if summary["completion_count"] != len(records):
        raise RuntimeError(f"{policy.value} left tasks unfinished: {summary}")
    if summary["success_count"] != len(records):
        raise RuntimeError(f"{policy.value} completed a task unsuccessfully: {summary}")
    raw_records = [
        task.model_dump(mode="json") for task in sorted(persisted, key=lambda task: task.id)
    ]
    summary.update(
        {
            "policy": policy.value,
            "started_at": started_at,
            "finished_at": finished_at,
            "elapsed_seconds": elapsed,
        }
    )
    return summary, raw_records


def write_json(path: Path, payload: Any) -> None:
    """Write readable UTF-8 JSON without changing scheduler data directories."""
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def parse_arguments() -> argparse.Namespace:
    """Parse bounded workload and output controls."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--redis-url", default=os.getenv("BENCHMARK_REDIS_URL", "redis://localhost:6379/15")
    )
    parser.add_argument("--output-dir", type=Path, default=Path("benchmark-results"))
    parser.add_argument("--seed", type=int, default=20260722)
    parser.add_argument("--task-count", type=int, default=24)
    parser.add_argument("--worker-count", type=int, default=3)
    parser.add_argument("--min-seconds", type=float, default=0.1)
    parser.add_argument("--max-seconds", type=float, default=0.3)
    return parser.parse_args()


def main() -> int:
    """Execute FIFO, SJF, and Priority against one shared deterministic workload."""
    arguments = parse_arguments()
    if arguments.worker_count < 1:
        raise ValueError("worker_count must be at least 1")

    workload = generate_sleep_workload(
        task_count=arguments.task_count,
        seed=arguments.seed,
        min_seconds=arguments.min_seconds,
        max_seconds=arguments.max_seconds,
    )
    client = Redis.from_url(arguments.redis_url, decode_responses=True)
    client.ping()
    namespace = f"benchmark:{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%f')}"
    output_dir = arguments.output_dir.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    project_root = Path(__file__).resolve().parents[1]
    run_metadata = {
        "started_at": utc_timestamp(),
        "git_revision": git_revision(project_root),
        "python": sys.version,
        "platform": platform.platform(),
        "docker_version": docker_version(),
        "redis_connection": sanitized_redis_connection(arguments.redis_url),
        "redis_version": client.info().get("redis_version"),
        "namespace": namespace,
        "policies": [policy.value for policy in SchedulingPolicyName],
        "workload": {
            "task_type": "sleep",
            "seed": arguments.seed,
            "task_count": arguments.task_count,
            "worker_count": arguments.worker_count,
            "min_seconds": arguments.min_seconds,
            "max_seconds": arguments.max_seconds,
        },
        "interpretation": (
            "These measurements describe one local Redis environment and demonstrate the "
            "benchmarking workflow; they do not establish universal policy superiority."
        ),
    }

    try:
        write_json(output_dir / "config.json", run_metadata)
        write_json(output_dir / "workload.json", workload_rows(workload))
        summaries: list[dict[str, Any]] = []
        all_records: dict[str, list[dict[str, Any]]] = {}
        for policy in SchedulingPolicyName:
            summary, records = run_policy(
                client=client,
                redis_url=arguments.redis_url,
                namespace=namespace,
                policy=policy,
                worker_count=arguments.worker_count,
                workload=workload,
            )
            summaries.append(summary)
            all_records[policy.value] = records
        write_json(output_dir / "summary.json", {"metadata": run_metadata, "policies": summaries})
        write_json(output_dir / "task_records.json", all_records)
        run_metadata["finished_at"] = utc_timestamp()
        write_json(output_dir / "environment.json", run_metadata)
        print(f"Benchmark completed: {output_dir}")
        return 0
    finally:
        for policy in SchedulingPolicyName:
            delete_benchmark_namespace(client, benchmark_policy_prefix(namespace, policy))
        client.close()


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (RuntimeError, ValueError, OSError) as error:
        print(f"Benchmark failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
