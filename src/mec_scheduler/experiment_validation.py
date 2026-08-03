"""Validate exported task and event JSONL without interpreting policy performance."""

import argparse
import sys
from collections import Counter, defaultdict
from pathlib import Path

from mec_scheduler.domain.enums import TaskStatus
from mec_scheduler.domain.models import TaskRecord
from mec_scheduler.events import EventRecord, EventType

TERMINAL_EVENT_TO_STATUS = {
    EventType.TASK_COMPLETED: TaskStatus.SUCCESS,
    EventType.TASK_FAILED: TaskStatus.FAILED,
    EventType.TASK_CANCELLED: TaskStatus.CANCELLED,
}
TASK_EVENT_TYPES = {
    EventType.TASK_SUBMITTED,
    EventType.TASK_QUEUED,
    EventType.TASK_CLAIMED,
    EventType.TASK_STARTED,
    EventType.TASK_COMPLETED,
    EventType.TASK_FAILED,
    EventType.TASK_RETRIED,
    EventType.TASK_CANCELLED,
    EventType.LEASE_RENEWED,
    EventType.LEASE_EXPIRED,
}
ALLOWED_EVENT_TRANSITIONS: dict[EventType | None, set[EventType]] = {
    None: {EventType.TASK_SUBMITTED, EventType.TASK_QUEUED, EventType.TASK_CANCELLED},
    EventType.TASK_SUBMITTED: {EventType.TASK_QUEUED, EventType.TASK_CANCELLED},
    EventType.TASK_QUEUED: {EventType.TASK_CLAIMED, EventType.TASK_CANCELLED},
    EventType.TASK_CLAIMED: {
        EventType.TASK_STARTED,
        EventType.LEASE_EXPIRED,
        EventType.TASK_CANCELLED,
    },
    EventType.LEASE_RENEWED: {
        EventType.LEASE_RENEWED,
        EventType.LEASE_EXPIRED,
        EventType.TASK_RETRIED,
        EventType.TASK_COMPLETED,
        EventType.TASK_FAILED,
        EventType.TASK_CANCELLED,
    },
    EventType.LEASE_EXPIRED: {
        EventType.TASK_RETRIED,
        EventType.TASK_FAILED,
        EventType.TASK_CANCELLED,
    },
    EventType.TASK_STARTED: {
        EventType.LEASE_RENEWED,
        EventType.LEASE_EXPIRED,
        EventType.TASK_RETRIED,
        EventType.TASK_COMPLETED,
        EventType.TASK_FAILED,
        EventType.TASK_CANCELLED,
    },
    EventType.TASK_RETRIED: {EventType.TASK_QUEUED},
    EventType.TASK_COMPLETED: set(),
    EventType.TASK_FAILED: set(),
    EventType.TASK_CANCELLED: set(),
}


def _duplicates(values: list[str]) -> set[str]:
    counts = Counter(values)
    return {value for value, count in counts.items() if count > 1}


def validate_experiment_data(
    tasks: list[TaskRecord], events: list[EventRecord], expected_run_id: str | None = None
) -> list[str]:
    """Return every detected contract violation rather than stopping at the first one."""
    errors: list[str] = []
    if not tasks:
        errors.append("task export is empty")
    if not events:
        errors.append("event export is empty")
    task_ids = [task.id for task in tasks]
    for task_id in sorted(_duplicates(task_ids)):
        errors.append(f"duplicate task_id: {task_id}")
    event_ids = [event.event_id for event in events]
    for event_id in sorted(_duplicates(event_ids)):
        errors.append(f"duplicate event_id: {event_id}")

    task_by_id = {task.id: task for task in tasks}
    task_events: dict[str, list[EventRecord]] = defaultdict(list)
    for event in events:
        if event.event_type not in TASK_EVENT_TYPES:
            continue
        if event.task_id is None:
            errors.append(f"task event {event.event_id} has no task_id")
            continue
        if event.task_id not in task_by_id:
            errors.append(f"event {event.event_id} references missing task {event.task_id}")
            continue
        task_events[event.task_id].append(event)

    for task in tasks:
        timestamps = [task.created_at, task.queued_at, task.started_at, task.finished_at]
        present = [timestamp for timestamp in timestamps if timestamp is not None]
        if present != sorted(present):
            errors.append(f"task {task.id} lifecycle timestamps are out of order")
        if (
            task.started_at is not None
            and task.finished_at is not None
            and task.finished_at < task.started_at
        ):
            errors.append(f"task {task.id} has negative duration")

        previous: EventType | None = None
        previous_timestamp = None
        terminal_events: list[EventRecord] = []
        for event in task_events.get(task.id, []):
            if previous_timestamp is not None and event.timestamp < previous_timestamp:
                errors.append(f"task {task.id} event timestamps are out of order")
            if event.event_type not in ALLOWED_EVENT_TRANSITIONS.get(previous, set()):
                errors.append(
                    f"task {task.id} invalid event transition: "
                    f"{previous.value if previous else 'start'} -> {event.event_type.value}"
                )
            if event.event_type in TERMINAL_EVENT_TO_STATUS:
                terminal_events.append(event)
            previous = event.event_type
            previous_timestamp = event.timestamp
        if len(terminal_events) > 1:
            errors.append(f"task {task.id} has multiple terminal events")
        if terminal_events:
            expected_status = TERMINAL_EVENT_TO_STATUS[terminal_events[0].event_type]
            if task.status is not expected_status:
                errors.append(
                    f"task {task.id} terminal event {terminal_events[0].event_type.value} "
                    f"does not match state {task.status.value}"
                )

        present_event_types = {event.event_type for event in task_events.get(task.id, [])}
        required_event_types = {EventType.TASK_SUBMITTED, EventType.TASK_QUEUED}
        if task.status in {TaskStatus.RUNNING, TaskStatus.SUCCESS, TaskStatus.FAILED}:
            required_event_types.add(EventType.TASK_CLAIMED)
            if task.error is None or task.error.code != "lease_expired":
                required_event_types.add(EventType.TASK_STARTED)
        if task.status in {TaskStatus.SUCCESS, TaskStatus.FAILED, TaskStatus.CANCELLED}:
            required_event_types.add(
                {
                    TaskStatus.SUCCESS: EventType.TASK_COMPLETED,
                    TaskStatus.FAILED: EventType.TASK_FAILED,
                    TaskStatus.CANCELLED: EventType.TASK_CANCELLED,
                }[task.status]
            )
        if task.status is TaskStatus.CANCELLED and task.started_at is not None:
            required_event_types.update({EventType.TASK_CLAIMED, EventType.TASK_STARTED})
        for missing in sorted(
            required_event_types - present_event_types, key=lambda item: item.value
        ):
            errors.append(f"task {task.id} missing required event {missing.value}")

    for status, event_type in [
        (TaskStatus.SUCCESS, EventType.TASK_COMPLETED),
        (TaskStatus.FAILED, EventType.TASK_FAILED),
        (TaskStatus.CANCELLED, EventType.TASK_CANCELLED),
    ]:
        task_count = sum(task.status is status for task in tasks)
        event_count = sum(event.event_type is event_type for event in events)
        if task_count != event_count:
            errors.append(
                f"terminal event count mismatch for {status.value}: "
                f"tasks={task_count} events={event_count}"
            )

    run_ids = {task.run_id for task in tasks if task.run_id is not None}
    run_ids.update(event.run_id for event in events if event.run_id is not None)
    if expected_run_id is not None:
        if any(task.run_id != expected_run_id for task in tasks):
            errors.append(f"task run_id is inconsistent with expected {expected_run_id}")
        if any(event.task_id is not None and event.run_id != expected_run_id for event in events):
            errors.append(f"event run_id is inconsistent with expected {expected_run_id}")
    if len(run_ids) > 1:
        errors.append(f"multiple run_id values found: {sorted(run_ids)}")
    if run_ids:
        for task in tasks:
            if task.run_id is None:
                errors.append(f"task run_id is missing for {task.id}")
        for event in events:
            if event.task_id is not None and event.run_id is None:
                errors.append(f"event run_id is missing for {event.event_id}")
    return errors


def _load_jsonl(
    path: Path, model: type[TaskRecord] | type[EventRecord]
) -> tuple[list[TaskRecord] | list[EventRecord], list[str]]:
    records = []
    errors: list[str] = []
    for line_number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        if not line.strip():
            continue
        try:
            records.append(model.model_validate_json(line))
        except Exception as error:
            errors.append(f"invalid {path.name} record at line {line_number}: {error}")
    return records, errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tasks", type=Path, required=True)
    parser.add_argument("--events", type=Path, required=True)
    parser.add_argument("--run-id")
    arguments = parser.parse_args(argv)
    try:
        tasks, task_errors = _load_jsonl(arguments.tasks, TaskRecord)
        events, event_errors = _load_jsonl(arguments.events, EventRecord)
    except OSError as error:
        print(f"Experiment data validation failed: {error}", file=sys.stderr)
        return 1
    errors = [*task_errors, *event_errors]
    errors.extend(
        validate_experiment_data(
            list(tasks),  # type: ignore[arg-type]
            list(events),  # type: ignore[arg-type]
            arguments.run_id,
        )
    )
    if errors:
        print("Experiment data validation failed:", *errors, sep="\n", file=sys.stderr)
        return 1
    print(f"Experiment data validation passed: {len(tasks)} tasks, {len(events)} events.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
