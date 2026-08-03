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


def test_trace_payload_is_a_defensive_json_copy() -> None:
    payload = {"nested": {"value": "before"}}
    entry = WorkloadTraceEntry(
        request_id="copy", arrival_offset_ms=0, estimated_size=1, payload=payload
    )

    payload["nested"]["value"] = "after"

    assert entry.payload == {"nested": {"value": "before"}}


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


@pytest.mark.parametrize("speed_multiplier", [-1, float("nan"), float("inf")])
def test_speed_multiplier_must_be_positive_and_finite(
    tmp_path: Path, speed_multiplier: float
) -> None:
    trace = WorkloadTrace(
        name="one",
        entries=[WorkloadTraceEntry(request_id="one", arrival_offset_ms=0, estimated_size=1)],
    )
    with pytest.raises(ValueError, match="finite"):
        TraceReplay().replay(
            trace,
            lambda entry, run_id: None,
            manifest_path=tmp_path / "manifest.json",
            policy=SchedulingPolicyName.FIFO,
            worker_count=1,
            random_seed=0,
            speed_multiplier=speed_multiplier,
        )


def test_equal_offsets_replay_by_request_id_independent_of_line_order(tmp_path: Path) -> None:
    first = WorkloadTraceEntry(request_id="b", arrival_offset_ms=10, estimated_size=1)
    second = WorkloadTraceEntry(request_id="a", arrival_offset_ms=10, estimated_size=1)
    submitted: list[str] = []
    clock = FakeClock()
    trace = WorkloadTrace(name="ordered", entries=[first, second])
    reversed_trace = WorkloadTrace(name="reversed", entries=[second, first])

    TraceReplay(clock=clock.now, sleeper=clock.sleep).replay(
        trace,
        lambda entry, run_id: submitted.append(entry.request_id),
        manifest_path=tmp_path / "manifest.json",
        policy=SchedulingPolicyName.FIFO,
        worker_count=1,
        random_seed=0,
        git_commit="commit",
        software_version="0.1.0",
    )

    assert submitted == ["a", "b"]
    assert trace.digest() != reversed_trace.digest()


def test_replay_stops_and_writes_no_manifest_when_sleep_or_submit_fails(tmp_path: Path) -> None:
    entries = [
        WorkloadTraceEntry(request_id="first", arrival_offset_ms=0, estimated_size=1),
        WorkloadTraceEntry(request_id="second", arrival_offset_ms=10, estimated_size=1),
    ]
    trace = WorkloadTrace(name="failure", entries=entries)
    manifest_path = tmp_path / "manifest.json"

    with pytest.raises(RuntimeError, match="sleep failed"):
        TraceReplay(
            clock=lambda: 0,
            sleeper=lambda seconds: (_ for _ in ()).throw(RuntimeError("sleep failed")),
        ).replay(
            trace,
            lambda entry, run_id: None,
            manifest_path=manifest_path,
            policy=SchedulingPolicyName.FIFO,
            worker_count=1,
            random_seed=0,
        )
    assert not manifest_path.exists()

    submitted: list[str] = []

    def fail_second(entry, run_id: str) -> None:
        submitted.append(entry.request_id)
        if entry.request_id == "second":
            raise RuntimeError("submit failed")

    clock = FakeClock()
    with pytest.raises(RuntimeError, match="submit failed"):
        TraceReplay(clock=clock.now, sleeper=clock.sleep).replay(
            trace,
            fail_second,
            manifest_path=manifest_path,
            policy=SchedulingPolicyName.FIFO,
            worker_count=1,
            random_seed=0,
        )
    assert submitted == ["first", "second"]
    assert not manifest_path.exists()


@pytest.mark.parametrize(
    "configuration",
    [
        {"password": "secret"},
        {"redis_url": "redis://user:secret@localhost:6379/0"},
        {"environment": {"PATH": "/private"}},
    ],
)
def test_manifest_rejects_sensitive_configuration(
    tmp_path: Path, configuration: dict[str, object]
) -> None:
    trace = WorkloadTrace(
        name="one",
        entries=[WorkloadTraceEntry(request_id="one", arrival_offset_ms=0, estimated_size=1)],
    )
    with pytest.raises(ValueError, match="sensitive"):
        TraceReplay().replay(
            trace,
            lambda entry, run_id: None,
            manifest_path=tmp_path / "manifest.json",
            policy=SchedulingPolicyName.FIFO,
            worker_count=1,
            random_seed=0,
            configuration=configuration,
        )
