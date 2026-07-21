"""Finite states and configured scheduler policy names."""

from enum import Enum


class TaskStatus(str, Enum):
    PENDING = "PENDING"
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class SchedulingPolicyName(str, Enum):
    FIFO = "fifo"
    SHORTEST_JOB_FIRST = "shortest_job_first"
    PRIORITY = "priority"


class WorkerState(str, Enum):
    IDLE = "idle"
    BUSY = "busy"
    STOPPED = "stopped"
