"""Submit a validated workload trace to one isolated Redis scheduler namespace."""

import argparse
from pathlib import Path
from uuid import uuid4

from mec_scheduler.domain.enums import SchedulingPolicyName
from mec_scheduler.experiments import TraceReplay, load_workload_trace
from mec_scheduler.queue.redis_client import create_redis_client
from mec_scheduler.queue.repository import TaskRepository
from mec_scheduler.tasks.builtin import builtin_registry


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path)
    parser.add_argument("--redis-url", default="redis://localhost:6379/0")
    parser.add_argument("--prefix", default=f"trace:{uuid4().hex}")
    parser.add_argument(
        "--policy", choices=[item.value for item in SchedulingPolicyName], default="fifo"
    )
    parser.add_argument("--worker-count", type=int, default=1)
    parser.add_argument("--random-seed", type=int, default=0)
    parser.add_argument("--speed-multiplier", type=float, default=1.0)
    parser.add_argument("--manifest", type=Path, default=Path("run-manifest.json"))
    arguments = parser.parse_args(argv)

    trace = load_workload_trace(arguments.trace)
    policy = SchedulingPolicyName(arguments.policy)
    repository = TaskRepository(create_redis_client(arguments.redis_url), prefix=arguments.prefix)
    repository.set_policy(policy)

    def submit(entry, run_id: str) -> None:
        payload = builtin_registry.validate_payload(entry.task_type, entry.payload)
        task = entry.to_task(run_id).model_copy(update={"payload": payload.model_dump()})
        repository.enqueue(task, policy)

    manifest = TraceReplay().replay(
        trace,
        submit,
        manifest_path=arguments.manifest,
        policy=policy,
        worker_count=arguments.worker_count,
        random_seed=arguments.random_seed,
        speed_multiplier=arguments.speed_multiplier,
        configuration={"redis_prefix": arguments.prefix},
    )
    print(
        f"Submitted {len(trace.entries)} trace requests; "
        f"run_id={manifest.run_id} prefix={arguments.prefix}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
