"""Domain errors with stable, API-friendly codes."""


class SchedulerError(Exception):
    """Base application error exposing a safe machine-readable code."""

    code = "SCHEDULER_ERROR"

    def __init__(self, message: str, details: dict[str, object] | None = None) -> None:
        super().__init__(message)
        self.details = details or {}


class NotFoundError(SchedulerError):
    """Requested resource does not exist."""

    code = "TASK_NOT_FOUND"


class RedisUnavailableError(SchedulerError):
    """Redis could not satisfy a request."""

    code = "REDIS_UNAVAILABLE"


class ValidationDomainError(SchedulerError):
    """A valid HTTP shape failed domain validation."""

    code = "VALIDATION_ERROR"


class StaleExecutionError(SchedulerError):
    """A worker token no longer owns the running task."""

    code = "STALE_EXECUTION"


class IdempotencyConflictError(SchedulerError):
    """An idempotency key was already bound to a different logical request."""

    code = "IDEMPOTENCY_CONFLICT"
