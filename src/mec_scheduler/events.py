"""Bounded scheduler lifecycle events for development and experiment records.

Events describe state changes after they commit. They are not a distributed tracing product.
"""

import os
import tempfile
import threading
from collections.abc import Iterable
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Protocol
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator

from mec_scheduler.core.serialization import normalize_json_object
from mec_scheduler.domain.models import utc_now

MAX_METADATA_BYTES = 4096


class EventType(str, Enum):
    TASK_SUBMITTED = "task_submitted"
    TASK_QUEUED = "task_queued"
    TASK_CLAIMED = "task_claimed"
    TASK_STARTED = "task_started"
    TASK_COMPLETED = "task_completed"
    TASK_FAILED = "task_failed"
    TASK_RETRIED = "task_retried"
    TASK_CANCELLED = "task_cancelled"
    LEASE_RENEWED = "lease_renewed"
    LEASE_EXPIRED = "lease_expired"
    WORKER_REGISTERED = "worker_registered"
    WORKER_HEARTBEAT = "worker_heartbeat"
    WORKER_OFFLINE = "worker_offline"


class EventRecord(BaseModel):
    """Portable event with references rather than an unconditional payload copy."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    event_id: str = Field(default_factory=lambda: str(uuid4()), min_length=1, max_length=128)
    event_type: EventType
    timestamp: datetime = Field(default_factory=utc_now)
    task_id: str | None = Field(default=None, max_length=128)
    worker_id: str | None = Field(default=None, max_length=128)
    attempt: int | None = Field(default=None, ge=0)
    policy: str | None = Field(default=None, max_length=64)
    run_id: str | None = Field(default=None, max_length=128)
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("timestamp")
    @classmethod
    def timestamp_is_aware(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("event timestamp must include a timezone")
        return value.astimezone(timezone.utc)

    @field_validator("metadata")
    @classmethod
    def metadata_is_safe_and_bounded(cls, value: dict[str, Any]) -> dict[str, Any]:
        return normalize_json_object(
            value,
            label="event metadata",
            max_bytes=MAX_METADATA_BYTES,
            reject_sensitive=True,
            reject_credential_urls=True,
        )


class EventWriteError(RuntimeError):
    """Raised by a sink when an event could not be delivered."""


class EventSink(Protocol):
    """Append-only event destination independent from scheduler state persistence."""

    def emit(self, event: EventRecord) -> None:
        """Append one event or raise EventWriteError."""

    def list_events(self) -> list[EventRecord]:
        """Return events in append order for export."""


class MemoryEventSink:
    """Deterministic development/test sink with optional failure injection."""

    def __init__(self, *, fail_writes: bool = False) -> None:
        self._events: list[EventRecord] = []
        self._lock = threading.Lock()
        self.fail_writes = fail_writes

    def emit(self, event: EventRecord) -> None:
        if self.fail_writes:
            raise EventWriteError("injected event write failure")
        with self._lock:
            self._events.append(event.model_copy(deep=True))

    def list_events(self) -> list[EventRecord]:
        with self._lock:
            return [event.model_copy(deep=True) for event in self._events]


class RedisEventSink:
    """Redis-backed append-only sink used by the default repository configuration."""

    def __init__(self, client: Any, keys: Any) -> None:
        self.client = client
        self.keys = keys

    def emit(self, event: EventRecord) -> None:
        try:
            with self.client.pipeline(transaction=True) as pipeline:
                pipeline.set(self.keys.event(event.event_id), event.model_dump_json())
                pipeline.rpush(self.keys.events, event.event_id)
                pipeline.execute()
        except Exception as error:
            raise EventWriteError("unable to persist scheduler event") from error

    def list_events(self) -> list[EventRecord]:
        try:
            event_ids = self.client.lrange(self.keys.events, 0, -1)
            if not event_ids:
                return []
            values = self.client.mget([self.keys.event(event_id) for event_id in event_ids])
            return [EventRecord.model_validate_json(value) for value in values if value]
        except Exception as error:
            raise EventWriteError("unable to read scheduler events") from error


def export_events_jsonl(events: Iterable[EventRecord], destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            "w",
            encoding="utf-8",
            dir=destination.parent,
            prefix=f".{destination.name}.",
            delete=False,
        ) as output:
            temporary_path = Path(output.name)
            for event in events:
                output.write(event.model_dump_json() + "\n")
        os.replace(temporary_path, destination)
    except Exception:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)
        raise
