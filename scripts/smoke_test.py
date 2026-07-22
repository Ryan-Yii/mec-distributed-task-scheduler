"""End-to-end Compose smoke test using only public HTTP endpoints."""

import os
import sys
import time
from collections.abc import Callable

import httpx

BASE_URL = os.getenv("API_BASE_URL", "http://localhost:8000").rstrip("/")


def wait_for(predicate: Callable[[], bool], description: str, timeout: float = 45) -> None:
    """Poll a condition with an explicit deadline and understandable failure."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            ready = predicate()
        except httpx.HTTPError:
            ready = False
        if ready:
            return
        time.sleep(1)
    raise RuntimeError(f"Timed out waiting for {description}")


def main() -> int:
    """Submit demo work and prove worker distribution and final stats through HTTP."""
    with httpx.Client(base_url=BASE_URL, timeout=5) as client:
        wait_for(lambda: client.get("/ready").is_success, "API readiness")
        wait_for(
            lambda: sum(worker["online"] for worker in client.get("/api/v1/workers").json()) >= 3,
            "three online workers",
        )
        payloads = [
            {"task_type": "sleep", "payload": {"seconds": 0.3}, "priority": 1},
            {"task_type": "compute", "payload": {"number_limit": 1000}, "priority": 3},
            {"task_type": "data_processing", "payload": {"values": [1, 2, 3, 4]}, "priority": 2},
            {"task_type": "sleep", "payload": {"seconds": 0.4}, "priority": 0},
            {"task_type": "compute", "payload": {"number_limit": 1500}, "priority": 2},
            {"task_type": "data_processing", "payload": {"size": 50, "seed": 7}, "priority": 1},
        ]
        response = client.post("/api/v1/tasks/batch", json={"tasks": payloads})
        response.raise_for_status()
        task_ids = [task["id"] for task in response.json()]
        final_tasks: list[dict[str, object]] = []

        def all_done() -> bool:
            nonlocal final_tasks
            final_tasks = [client.get(f"/api/v1/tasks/{task_id}").json() for task_id in task_ids]
            return all(task["status"] == "SUCCESS" for task in final_tasks)

        wait_for(all_done, "demo tasks to complete")
        worker_ids = {str(task["worker_id"]) for task in final_tasks if task["worker_id"]}
        if len(worker_ids) < 2:
            raise RuntimeError("Expected tasks to be processed by at least two workers")
        stats = client.get("/api/v1/stats").json()
        if stats["total_tasks"] < len(task_ids) or stats["success_rate"] <= 0:
            raise RuntimeError("Statistics did not report completed demo work")
    print(
        f"Smoke test passed: {len(task_ids)} tasks succeeded across {len(worker_ids)} workers; "
        f"success rate={stats['success_rate']:.0%}."
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (httpx.HTTPError, RuntimeError) as error:
        print(f"Smoke test failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
