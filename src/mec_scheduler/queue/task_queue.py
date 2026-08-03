"""Central Redis key construction for scheduler data."""

from dataclasses import dataclass


@dataclass(frozen=True)
class RedisKeys:
    """All key names are centralized to make persistence discoverable."""

    prefix: str = "mec"

    @property
    def tasks(self) -> str:
        return f"{self.prefix}:tasks"

    @property
    def queue(self) -> str:
        return f"{self.prefix}:queue"

    @property
    def workers(self) -> str:
        return f"{self.prefix}:workers"

    @property
    def policy(self) -> str:
        return f"{self.prefix}:settings:policy"

    def task(self, task_id: str) -> str:
        return f"{self.prefix}:task:{task_id}"

    def worker(self, worker_id: str) -> str:
        return f"{self.prefix}:worker:{worker_id}"

    @property
    def events(self) -> str:
        return f"{self.prefix}:events"

    def event(self, event_id: str) -> str:
        return f"{self.prefix}:event:{event_id}"

    @property
    def leases(self) -> str:
        return f"{self.prefix}:leases"

    def idempotency(self, key_digest: str) -> str:
        return f"{self.prefix}:idempotency:{key_digest}"
