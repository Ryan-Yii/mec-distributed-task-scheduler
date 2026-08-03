"""Runnable local-only SchedulingPolicy registration example."""

from datetime import datetime, timezone

from mec_scheduler.domain.models import TaskRecord
from mec_scheduler.scheduling.base import BaseSchedulingPolicy
from mec_scheduler.scheduling.service import SchedulingPolicyRegistry


class ExampleStablePolicy(BaseSchedulingPolicy):
    name = "example_stable"

    def key(self, task: TaskRecord) -> tuple[object, ...]:
        return (task.created_at, task.id)


def main() -> None:
    registry = SchedulingPolicyRegistry()
    registry.register(ExampleStablePolicy())
    created_at = datetime(2026, 1, 1, tzinfo=timezone.utc)
    tasks = [
        TaskRecord(id="b", task_type="sleep", payload={"seconds": 0.1}, created_at=created_at),
        TaskRecord(id="a", task_type="sleep", payload={"seconds": 0.1}, created_at=created_at),
    ]
    ordered = registry.get("example_stable").order(tasks)
    assert [task.id for task in ordered] == ["a", "b"]
    print([task.id for task in ordered])


if __name__ == "__main__":
    main()
