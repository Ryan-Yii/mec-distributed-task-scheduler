import json
from datetime import datetime, timezone
from pathlib import Path

import pytest
from pydantic import ValidationError

from mec_scheduler.domain.enums import SchedulingPolicyName
from mec_scheduler.experiments import (
    RunManifest,
    TraceReplay,
    WorkloadTrace,
    WorkloadTraceEntry,
    load_workload_trace,
)


class FakeClock:
    def __init__(self) -> None:
        self.value = 100.0
        self.sleeps: list[float] = []

    def now(self) -> float:
        return self.value

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.value += seconds


def write_trace(path: Path) -> None:
    path.write_text(
        "\n".join(
            [
                json.dumps(
                    {
                        "request_id": "req-2",
                        "arrival_offset_ms": 100,
                        "estimated_size": 512,
                        "priority": 1,
                        "timeout_ms": 30000,
                        "task_type": "sleep",
                        "payload": {"seconds": 0.1},
                    }
                ),
                json.dumps(
                    {
                        "request_id": "req-1",
                        "arrival_offset_ms": 0,
                        "estimated_size": 256,
                        "priority": 2,
                        "timeout_ms": 1000,
                        "task_type": "sleep",
                        "payload": {"seconds": 0.1},
                    }
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )


def test_trace_schema_and_duplicate_request_validation(tmp_path: Path) -> None:
    trace_path = tmp_path / "trace.jsonl"
    write_trace(trace_path)
    trace = load_workload_trace(trace_path)

    assert {entry.request_id for entry in trace.entries} == {"req-1", "req-2"}
    with pytest.raises(ValueError, match="duplicate request_id"):
        WorkloadTrace(name="duplicate", entries=[trace.entries[0], trace.entries[0]])
    with pytest.raises(ValidationError):
        WorkloadTraceEntry(request_id="bad", arrival_offset_ms=-1, estimated_size=1)
    with pytest.raises(ValidationError):
        WorkloadTraceEntry(
            request_id="bad-timeout", arrival_offset_ms=0, estimated_size=1, timeout_ms=0
        )


def test_trace_loader_reports_invalid_line(tmp_path: Path) -> None:
    path = tmp_path / "bad.jsonl"
    path.write_text('{"request_id":"missing-fields"}\n', encoding="utf-8")

    with pytest.raises(ValueError, match="line 1"):
        load_workload_trace(path)


def test_replay_is_deterministic_and_injects_sleep(tmp_path: Path) -> None:
    path = tmp_path / "trace.jsonl"
    write_trace(path)
    trace = load_workload_trace(path)
    clock = FakeClock()
    submitted: list[tuple[str, str]] = []
    manifest_path = tmp_path / "manifest.json"

    manifest = TraceReplay(clock=clock.now, sleeper=clock.sleep).replay(
        trace,
        lambda entry, run_id: submitted.append((entry.request_id, run_id)),
        manifest_path=manifest_path,
        policy=SchedulingPolicyName.FIFO,
        worker_count=2,
        random_seed=7,
        speed_multiplier=2,
        configuration={"source": "unit-test"},
        run_id="run-fixed",
        started_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
        git_commit="abc123",
        software_version="0.1.0",
    )

    assert submitted == [("req-1", "run-fixed"), ("req-2", "run-fixed")]
    assert clock.sleeps == [pytest.approx(0.05)]
    assert manifest_path.exists()
    assert RunManifest.model_validate_json(manifest_path.read_text()) == manifest
    assert manifest.trace_digest == trace.digest()
    assert manifest.configuration == {"source": "unit-test", "speed_multiplier": 2}


def test_manifest_requires_serializable_configuration(tmp_path: Path) -> None:
    trace = WorkloadTrace(
        name="one",
        entries=[WorkloadTraceEntry(request_id="one", arrival_offset_ms=0, estimated_size=1)],
    )

    with pytest.raises(ValueError, match="configuration must be JSON serializable"):
        TraceReplay().replay(
            trace,
            lambda entry, run_id: None,
            manifest_path=tmp_path / "manifest.json",
            policy=SchedulingPolicyName.FIFO,
            worker_count=1,
            random_seed=0,
            configuration={"bad": object()},
        )


def test_speed_multiplier_must_be_positive(tmp_path: Path) -> None:
    trace = WorkloadTrace(
        name="one",
        entries=[WorkloadTraceEntry(request_id="one", arrival_offset_ms=0, estimated_size=1)],
    )
    with pytest.raises(ValueError, match="speed_multiplier"):
        TraceReplay().replay(
            trace,
            lambda entry, run_id: None,
            manifest_path=tmp_path / "manifest.json",
            policy=SchedulingPolicyName.FIFO,
            worker_count=1,
            random_seed=0,
            speed_multiplier=0,
        )
