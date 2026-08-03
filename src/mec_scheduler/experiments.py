"""Deterministic workload trace replay and reproducible run manifests."""

import hashlib
import json
import math
import subprocess
import time
from collections.abc import Callable
from datetime import datetime
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from mec_scheduler.domain.enums import SchedulingPolicyName
from mec_scheduler.domain.models import TaskRecord, utc_now


class WorkloadTraceEntry(BaseModel):
    """One safe scheduler submission at a deterministic relative arrival time."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    request_id: str = Field(min_length=1, max_length=128)
    arrival_offset_ms: int = Field(ge=0, le=86_400_000)
    estimated_size: int = Field(ge=0, le=10_000_000)
    priority: int = Field(default=0, ge=0, le=100)
    timeout_ms: int = Field(default=60_000, ge=1_000, le=120_000)
    task_type: str = Field(default="sleep", min_length=1, max_length=64)
    payload: dict[str, Any] = Field(default_factory=lambda: {"seconds": 0.1})

    @field_validator("payload")
    @classmethod
    def payload_is_json_serializable(cls, value: dict[str, Any]) -> dict[str, Any]:
        try:
            json.dumps(value, sort_keys=True, allow_nan=False)
        except (TypeError, ValueError) as error:
            raise ValueError("trace payload must be JSON serializable") from error
        return value

    def to_task(self, run_id: str) -> TaskRecord:
        """Create a pending record; the normal registry still validates its payload."""
        return TaskRecord(
            id=self.request_id,
            task_type=self.task_type,
            payload=self.payload,
            priority=self.priority,
            timeout_seconds=math.ceil(self.timeout_ms / 1000),
            run_id=run_id,
            estimated_size=self.estimated_size,
        )


class WorkloadTrace(BaseModel):
    """A named trace with globally unique request identifiers."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=255)
    entries: list[WorkloadTraceEntry] = Field(min_length=1, max_length=100_000)

    @model_validator(mode="after")
    def request_ids_are_unique(self) -> "WorkloadTrace":
        request_ids = [entry.request_id for entry in self.entries]
        if len(request_ids) != len(set(request_ids)):
            raise ValueError("duplicate request_id in workload trace")
        return self

    def digest(self) -> str:
        """Hash normalized JSONL content in file order."""
        normalized = "\n".join(
            json.dumps(
                entry.model_dump(mode="json"),
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            )
            for entry in self.entries
        )
        return hashlib.sha256((normalized + "\n").encode()).hexdigest()


def load_workload_trace(path: Path) -> WorkloadTrace:
    """Load JSONL with a line number in every invalid-record error."""
    entries: list[WorkloadTraceEntry] = []
    for line_number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        if not line.strip():
            continue
        try:
            entries.append(WorkloadTraceEntry.model_validate_json(line))
        except Exception as error:
            raise ValueError(
                f"invalid workload trace record at line {line_number}: {error}"
            ) from error
    if not entries:
        raise ValueError("workload trace must contain at least one record")
    try:
        return WorkloadTrace(name=path.name, entries=entries)
    except Exception as error:
        raise ValueError(f"invalid workload trace {path.name}: {error}") from error


class RunManifest(BaseModel):
    """Stable provenance for one replay; it contains no policy comparison result."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    run_id: str = Field(default_factory=lambda: str(uuid4()), min_length=1, max_length=128)
    started_at: datetime = Field(default_factory=utc_now)
    git_commit: str | None
    policy: SchedulingPolicyName
    worker_count: int = Field(ge=0, le=100_000)
    random_seed: int
    trace_name: str
    trace_digest: str = Field(pattern=r"^[0-9a-f]{64}$")
    configuration: dict[str, Any]
    software_version: str | None

    @field_validator("started_at")
    @classmethod
    def started_at_is_aware(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("started_at must include a timezone")
        return value

    @field_validator("configuration")
    @classmethod
    def configuration_is_json_serializable(cls, value: dict[str, Any]) -> dict[str, Any]:
        try:
            json.dumps(value, sort_keys=True, allow_nan=False)
        except (TypeError, ValueError) as error:
            raise ValueError("configuration must be JSON serializable") from error
        return value

    def write_json(self, destination: Path) -> None:
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(self.model_dump_json(indent=2) + "\n", encoding="utf-8")


def detect_git_commit() -> str | None:
    """Return the checked-out revision, or null when Git metadata is unavailable."""
    try:
        result = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
        )
    except (OSError, subprocess.CalledProcessError):
        return None
    return result.stdout.strip() or None


def detect_software_version() -> str | None:
    """Return installed package metadata without inventing a fallback version."""
    try:
        return version("mec-distributed-task-scheduler")
    except PackageNotFoundError:
        return None


class TraceReplay:
    """Arrival-offset replay with injectable timing for fast deterministic tests."""

    def __init__(
        self,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        self.clock = clock
        self.sleeper = sleeper

    def replay(
        self,
        trace: WorkloadTrace,
        submit: Callable[[WorkloadTraceEntry, str], None],
        *,
        manifest_path: Path,
        policy: SchedulingPolicyName,
        worker_count: int,
        random_seed: int,
        speed_multiplier: float = 1.0,
        configuration: dict[str, Any] | None = None,
        run_id: str | None = None,
        started_at: datetime | None = None,
        git_commit: str | None = None,
        software_version: str | None = None,
    ) -> RunManifest:
        """Replay in offset/request-ID order and always write one run manifest on success."""
        if speed_multiplier <= 0:
            raise ValueError("speed_multiplier must be greater than zero")
        manifest_configuration = dict(configuration or {})
        manifest_configuration["speed_multiplier"] = speed_multiplier
        manifest = RunManifest(
            run_id=run_id or str(uuid4()),
            started_at=started_at or utc_now(),
            git_commit=git_commit if git_commit is not None else detect_git_commit(),
            policy=policy,
            worker_count=worker_count,
            random_seed=random_seed,
            trace_name=trace.name,
            trace_digest=trace.digest(),
            configuration=manifest_configuration,
            software_version=(
                software_version if software_version is not None else detect_software_version()
            ),
        )
        origin = self.clock()
        ordered = sorted(
            trace.entries, key=lambda entry: (entry.arrival_offset_ms, entry.request_id)
        )
        for entry in ordered:
            target = origin + entry.arrival_offset_ms / 1000 / speed_multiplier
            delay = target - self.clock()
            if delay > 0:
                self.sleeper(delay)
            submit(entry, manifest.run_id)
        manifest.write_json(manifest_path)
        return manifest
