"""Common stable ordering contract for queued task selection."""

from collections.abc import Iterable
from typing import Protocol

from mec_scheduler.domain.models import TaskRecord


class SchedulingPolicy(Protocol):
    """Order queued tasks without mutating their persisted values."""

    name: str

    def key(self, task: TaskRecord) -> tuple[object, ...]:
        """Return an ordering tuple; created time and ID preserve deterministic ties."""

    def order(self, tasks: Iterable[TaskRecord]) -> list[TaskRecord]:
        """Return tasks sorted according to this policy."""


class BaseSchedulingPolicy:
    """Provides the shared ordering implementation."""

    name: str

    def order(self, tasks: Iterable[TaskRecord]) -> list[TaskRecord]:
        """Sort an iterable with this policy's stable key."""
        return sorted(tasks, key=self.key)
