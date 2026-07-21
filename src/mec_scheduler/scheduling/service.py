"""Registry for runtime-switchable scheduling policy instances."""

from mec_scheduler.domain.enums import SchedulingPolicyName
from mec_scheduler.scheduling.base import SchedulingPolicy
from mec_scheduler.scheduling.fifo import FifoPolicy
from mec_scheduler.scheduling.priority import PriorityPolicy
from mec_scheduler.scheduling.shortest_job_first import ShortestJobFirstPolicy


class SchedulingPolicyFactory:
    """Maps persisted policy names to small strategy objects."""

    _policies: dict[SchedulingPolicyName, SchedulingPolicy] = {
        SchedulingPolicyName.FIFO: FifoPolicy(),
        SchedulingPolicyName.SHORTEST_JOB_FIRST: ShortestJobFirstPolicy(),
        SchedulingPolicyName.PRIORITY: PriorityPolicy(),
    }

    @classmethod
    def get(cls, name: SchedulingPolicyName) -> SchedulingPolicy:
        """Retrieve a configured policy implementation."""
        return cls._policies[name]
