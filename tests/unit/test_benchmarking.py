from datetime import datetime, timedelta, timezone

import pytest
from fakeredis import FakeRedis

from mec_scheduler.benchmarking import (
    benchmark_policy_prefix,
    build_task_records,
    delete_benchmark_namespace,
    environment_metadata,
    generate_sleep_workload,
    percentile,
    sanitized_redis_connection,
    summarize_records,
    validate_benchmark_export,
    workload_rows,
)
from mec_scheduler.domain.enums import SchedulingPolicyName, TaskStatus


def test_sleep_workload_is_deterministic_and_bounded() -> None:
    first = generate_sleep_workload(task_count=4, seed=17, min_seconds=0.1, max_seconds=0.3)
    second = generate_sleep_workload(task_count=4, seed=17, min_seconds=0.1, max_seconds=0.3)

    assert first == second
    assert [item.id for item in first] == ["task-0000", "task-0001", "task-0002", "task-0003"]
    assert all(0.1 <= item.seconds <= 0.3 for item in first)


@pytest.mark.parametrize(
    ("values", "percentage", "expected"),
    [([1.0, 2.0, 3.0, 4.0], 50, 2.5), ([1.0, 2.0, 3.0, 4.0], 95, 3.85)],
)
def test_percentile_uses_documented_linear_interpolation(
    values: list[float], percentage: float, expected: float
) -> None:
    assert percentile(values, percentage) == pytest.approx(expected)


def test_benchmark_summary_uses_persisted_lifecycle_timestamps() -> None:
    records = build_task_records(
        generate_sleep_workload(task_count=2, seed=5, min_seconds=0.1, max_seconds=0.1)
    )
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    first = records[0].model_copy(
        update={
            "status": TaskStatus.SUCCESS,
            "queued_at": base,
            "started_at": base + timedelta(seconds=1),
            "finished_at": base + timedelta(seconds=3),
            "worker_id": "worker-a",
        }
    )
    second = records[1].model_copy(
        update={
            "status": TaskStatus.SUCCESS,
            "queued_at": base,
            "started_at": base + timedelta(seconds=2),
            "finished_at": base + timedelta(seconds=5),
            "worker_id": "worker-b",
        }
    )

    summary = summarize_records([first, second], elapsed_seconds=4)

    assert summary["completion_count"] == 2
    assert summary["mean_queue_wait_seconds"] == pytest.approx(1.5)
    assert summary["p95_queue_wait_seconds"] == pytest.approx(1.95)
    assert summary["mean_turnaround_seconds"] == pytest.approx(4.0)
    assert summary["throughput_tasks_per_second"] == pytest.approx(0.5)
    assert summary["per_worker_task_count"] == {"worker-a": 1, "worker-b": 1}


def test_sanitized_redis_connection_excludes_credentials_and_host() -> None:
    assert sanitized_redis_connection("redis://user:secret@example.test:6380/15") == {
        "scheme": "redis",
        "port": 6380,
        "database": "15",
    }


def test_environment_metadata_contains_required_facts_without_connection_identifiers() -> None:
    metadata = environment_metadata(
        {
            "started_at": "2026-07-22T09:46:39+00:00",
            "git_revision": "abc123",
            "platform": "test-platform",
            "python": "test-python",
            "docker_version": "29.6.2",
            "redis_version": "7.4.9",
            "policies": ["fifo", "shortest_job_first", "priority"],
            "interpretation": "local only",
            "workload": {
                "task_type": "sleep",
                "seed": 20260722,
                "task_count": 12,
                "worker_count": 3,
                "min_seconds": 0.1,
                "max_seconds": 0.2,
            },
            "redis_connection": {"host": "should-not-be-present"},
            "namespace": "benchmark:should-not-be-present",
        }
    )

    assert metadata["date_utc"] == "2026-07-22"
    assert metadata["worker_count"] == 3
    assert metadata["benchmark_seed"] == 20260722
    assert metadata["policies"] == ["fifo", "shortest_job_first", "priority"]
    assert "redis_connection" not in metadata
    assert "namespace" not in metadata


def test_benchmark_cleanup_is_limited_to_its_own_namespace() -> None:
    client = FakeRedis(decode_responses=True)
    prefix = benchmark_policy_prefix("benchmark:example", SchedulingPolicyName.FIFO)
    client.set(f"{prefix}:task:one", "benchmark")
    client.set("mec:task:preserved", "normal")

    delete_benchmark_namespace(client, prefix)

    assert client.get(f"{prefix}:task:one") is None
    assert client.get("mec:task:preserved") == "normal"
    with pytest.raises(ValueError, match="non-benchmark"):
        delete_benchmark_namespace(client, "mec")


def test_benchmark_export_reconstructs_each_policy_summary() -> None:
    workload = generate_sleep_workload(task_count=1, seed=5, min_seconds=0.1, max_seconds=0.1)
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    policies = ("fifo", "shortest_job_first", "priority")
    records_by_policy = {}
    summaries = []
    for policy in policies:
        record = build_task_records(workload)[0].model_copy(
            update={
                "status": TaskStatus.SUCCESS,
                "queued_at": base,
                "started_at": base + timedelta(seconds=1),
                "finished_at": base + timedelta(seconds=2),
                "worker_id": "worker-a",
            }
        )
        records_by_policy[policy] = [record.model_dump(mode="json")]
        summaries.append(
            {"policy": policy, "elapsed_seconds": 2.0, **summarize_records([record], 2.0)}
        )

    validate_benchmark_export(
        workload_payload=workload_rows(workload),
        summary_payload={"policies": summaries},
        task_records_payload=records_by_policy,
    )


def test_benchmark_export_rejects_non_matching_workload() -> None:
    workload = generate_sleep_workload(task_count=1, seed=5, min_seconds=0.1, max_seconds=0.1)
    records_by_policy = {}
    summaries = []
    for policy in ("fifo", "shortest_job_first", "priority"):
        record = build_task_records(workload)[0].model_copy(
            update={
                "status": TaskStatus.SUCCESS,
                "queued_at": datetime(2026, 1, 1, tzinfo=timezone.utc),
                "started_at": datetime(2026, 1, 1, 0, 0, 1, tzinfo=timezone.utc),
                "finished_at": datetime(2026, 1, 1, 0, 0, 2, tzinfo=timezone.utc),
            }
        )
        if policy == "fifo":
            record = record.model_copy(update={"id": "unexpected-task"})
        records_by_policy[policy] = [record.model_dump(mode="json")]
        summaries.append(
            {"policy": policy, "elapsed_seconds": 2.0, **summarize_records([record], 2.0)}
        )
    with pytest.raises(ValueError, match="task IDs differ"):
        validate_benchmark_export(
            workload_payload=workload_rows(workload),
            summary_payload={"policies": summaries},
            task_records_payload=records_by_policy,
        )
