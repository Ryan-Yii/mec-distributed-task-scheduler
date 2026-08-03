"""Minimal real-Redis trace, worker, event, export, manifest, and validation smoke."""

import argparse
from pathlib import Path
from uuid import uuid4

from mec_scheduler.domain.enums import SchedulingPolicyName
from mec_scheduler.experiment_validation import validate_experiment_data
from mec_scheduler.experiments import TraceReplay, load_workload_trace
from mec_scheduler.queue.redis_client import create_redis_client
from mec_scheduler.queue.repository import TaskRepository
from mec_scheduler.tasks.builtin import builtin_registry
from mec_scheduler.worker.runner import WorkerRunner


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--redis-url", default="redis://localhost:6379/15")
    parser.add_argument("--trace", type=Path, default=Path("examples/workload_trace.jsonl"))
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--prefix", default=f"instrumentation-smoke:{uuid4().hex}")
    arguments = parser.parse_args(argv)

    policy = SchedulingPolicyName.FIFO
    trace = load_workload_trace(arguments.trace)
    repository = TaskRepository(create_redis_client(arguments.redis_url), prefix=arguments.prefix)
    repository.ping()
    repository.set_policy(policy)
    manifest_path = arguments.output_dir / "manifest.json"

    def submit(entry, run_id: str) -> None:
        payload = builtin_registry.validate_payload(entry.task_type, entry.payload)
        task = entry.to_task(run_id).model_copy(update={"payload": payload.model_dump()})
        repository.enqueue(task, policy)

    manifest = TraceReplay().replay(
        trace,
        submit,
        manifest_path=manifest_path,
        policy=policy,
        worker_count=1,
        random_seed=0,
        speed_multiplier=1000,
        configuration={"redis_prefix": arguments.prefix, "smoke": True},
    )
    runner = WorkerRunner("smoke-worker", repository, builtin_registry, 1)
    while runner.run_once():
        pass

    tasks_path = arguments.output_dir / "tasks.jsonl"
    events_path = arguments.output_dir / "events.jsonl"
    repository.export_tasks_jsonl(tasks_path)
    repository.export_events_jsonl(events_path)
    tasks, _ = repository.list_tasks(limit=100_000)
    errors = validate_experiment_data(tasks, repository.list_events(), manifest.run_id)
    if errors:
        raise RuntimeError("; ".join(errors))
    print(
        f"Smoke passed: run_id={manifest.run_id} tasks={len(tasks)} "
        f"events={len(repository.list_events())} prefix={arguments.prefix}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
