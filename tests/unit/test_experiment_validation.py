from datetime import datetime, timedelta, timezone
from pathlib import Path

from mec_scheduler.domain.enums import TaskStatus
from mec_scheduler.domain.models import TaskRecord
from mec_scheduler.events import EventRecord, EventType
from mec_scheduler.experiment_validation import main, validate_experiment_data

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


def completed_task(*, finished_before_start: bool = False) -> TaskRecord:
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return TaskRecord(
        id="task-1",
        task_type="sleep",
        payload={"seconds": 0.1},
        run_id="run-1",
        status=TaskStatus.SUCCESS,
        created_at=now,
        queued_at=now + timedelta(seconds=1),
        started_at=now + timedelta(seconds=2),
        finished_at=now + timedelta(seconds=1 if finished_before_start else 3),
    )


def valid_events() -> list[EventRecord]:
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return [
        EventRecord(
            event_type=EventType.TASK_SUBMITTED,
            task_id="task-1",
            run_id="run-1",
            timestamp=now,
        ),
        EventRecord(
            event_type=EventType.TASK_QUEUED,
            task_id="task-1",
            run_id="run-1",
            timestamp=now + timedelta(seconds=1),
        ),
        EventRecord(
            event_type=EventType.TASK_CLAIMED,
            task_id="task-1",
            worker_id="worker-a",
            run_id="run-1",
            timestamp=now + timedelta(seconds=2),
        ),
        EventRecord(
            event_type=EventType.TASK_STARTED,
            task_id="task-1",
            worker_id="worker-a",
            run_id="run-1",
            timestamp=now + timedelta(seconds=2),
        ),
        EventRecord(
            event_type=EventType.TASK_COMPLETED,
            task_id="task-1",
            worker_id="worker-a",
            run_id="run-1",
            timestamp=now + timedelta(seconds=3),
        ),
    ]


def test_validator_accepts_consistent_export() -> None:
    assert validate_experiment_data([completed_task()], valid_events(), "run-1") == []


def test_validator_detects_all_required_failure_classes() -> None:
    task = completed_task(finished_before_start=True)
    other = task.model_copy(update={"run_id": "run-2"})
    events = valid_events()
    events.append(events[-1].model_copy(update={"event_id": events[0].event_id}))
    events.append(
        EventRecord(
            event_type=EventType.TASK_FAILED,
            task_id="task-1",
            run_id="run-2",
            timestamp=events[-1].timestamp,
        )
    )
    events.append(EventRecord(event_type=EventType.TASK_QUEUED, task_id="missing", run_id="run-1"))

    errors = validate_experiment_data([task, other], events, "run-1")

    assert any("duplicate task_id" in error for error in errors)
    assert any("duplicate event_id" in error for error in errors)
    assert any("multiple terminal events" in error for error in errors)
    assert any("negative duration" in error for error in errors)
    assert any("missing task" in error for error in errors)
    assert any("run_id" in error for error in errors)
    assert any("terminal event count" in error for error in errors)
    assert any("invalid event transition" in error for error in errors)


def test_validator_cli_returns_nonzero_for_invalid_data(tmp_path: Path) -> None:
    tasks = tmp_path / "tasks.jsonl"
    events = tmp_path / "events.jsonl"
    tasks.write_text(completed_task(finished_before_start=True).model_dump_json() + "\n")
    events.write_text("\n".join(event.model_dump_json() for event in valid_events()) + "\n")

    assert main(["--tasks", str(tasks), "--events", str(events), "--run-id", "run-1"]) == 1


def test_validator_cli_returns_zero_for_valid_data(tmp_path: Path) -> None:
    tasks = tmp_path / "tasks.jsonl"
    events = tmp_path / "events.jsonl"
    tasks.write_text(completed_task().model_dump_json() + "\n")
    events.write_text("\n".join(event.model_dump_json() for event in valid_events()) + "\n")

    assert main(["--tasks", str(tasks), "--events", str(events), "--run-id", "run-1"]) == 0


def test_validator_rejects_empty_exports_and_missing_required_events() -> None:
    assert "task export is empty" in validate_experiment_data([], [])
    errors = validate_experiment_data([completed_task()], [], "run-1")

    assert any("missing required event task_submitted" in error for error in errors)
    assert any("missing required event task_completed" in error for error in errors)


def test_validator_reports_multiple_corrupt_jsonl_records(tmp_path: Path, capsys) -> None:
    tasks = tmp_path / "tasks.jsonl"
    events = tmp_path / "events.jsonl"
    tasks.write_text('{"id":"broken"\n{}\n', encoding="utf-8")
    events.write_text('{"event_type":"unknown"}\n{"truncated"\n', encoding="utf-8")

    assert main(["--tasks", str(tasks), "--events", str(events)]) == 1
    error = capsys.readouterr().err
    assert "tasks.jsonl record at line 1" in error
    assert "tasks.jsonl record at line 2" in error
    assert "events.jsonl record at line 1" in error
    assert "events.jsonl record at line 2" in error


def test_validator_rejects_missing_run_ids_when_run_is_otherwise_identified() -> None:
    task = completed_task().model_copy(update={"run_id": None})
    errors = validate_experiment_data([task], valid_events())

    assert any("task run_id is missing" in error for error in errors)


def test_validator_rejects_static_adversarial_fixture(capsys) -> None:
    result = main(
        [
            "--tasks",
            str(FIXTURES / "adversarial_tasks.jsonl"),
            "--events",
            str(FIXTURES / "adversarial_events.jsonl"),
            "--run-id",
            "run-a",
        ]
    )

    error = capsys.readouterr().err
    assert result == 1
    assert "duplicate task_id" in error
    assert "negative duration" in error
    assert "multiple terminal events" in error
    assert "invalid event transition" in error
    assert "references missing task" in error
    assert "run_id" in error
