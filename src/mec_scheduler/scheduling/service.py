"""Explicit whitelist for runtime-switchable scheduling policy instances."""

from mec_scheduler.domain.enums import SchedulingPolicyName
from mec_scheduler.scheduling.base import SchedulingPolicy
from mec_scheduler.scheduling.fifo import FifoPolicy
from mec_scheduler.scheduling.priority import PriorityPolicy
from mec_scheduler.scheduling.shortest_job_first import ShortestJobFirstPolicy


class UnknownSchedulingPolicyError(ValueError):
    """Raised instead of silently degrading an unknown scheduling policy."""


class SchedulingPolicyRegistry:
    """Register selection-only policies under explicit stable names."""

    def __init__(self) -> None:
        self._policies: dict[str, SchedulingPolicy] = {}

    def register(self, policy: SchedulingPolicy) -> None:
        if not policy.name or len(policy.name) > 64:
            raise ValueError("scheduling policy name must be 1-64 characters")
        if policy.name in self._policies:
            raise ValueError(f"scheduling policy already registered: {policy.name}")
        self._policies[policy.name] = policy

    def get(self, name: SchedulingPolicyName | str) -> SchedulingPolicy:
        key = name.value if isinstance(name, SchedulingPolicyName) else name
        try:
            return self._policies[key]
        except KeyError as error:
            raise UnknownSchedulingPolicyError(f"unknown scheduling policy: {key}") from error

    @property
    def names(self) -> tuple[str, ...]:
        return tuple(self._policies)

    @classmethod
    def builtin(cls) -> "SchedulingPolicyRegistry":
        registry = cls()
        registry.register(FifoPolicy())
        registry.register(ShortestJobFirstPolicy())
        registry.register(PriorityPolicy())
        return registry


class SchedulingPolicyFactory:
    """Backward-compatible access to the built-in policy whitelist."""

    _registry = SchedulingPolicyRegistry.builtin()

    @classmethod
    def get(cls, name: SchedulingPolicyName | str) -> SchedulingPolicy:
        """Retrieve a configured policy implementation."""
        return cls._registry.get(name)
