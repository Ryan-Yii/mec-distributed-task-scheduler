"""Environment-backed settings for every process in the stack."""

from functools import lru_cache

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings, configurable without source-code changes."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    redis_url: str = "redis://localhost:6379/0"
    api_base_url: str = "http://localhost:8000"
    scheduling_policy: str = "fifo"
    worker_heartbeat_interval_seconds: float = Field(default=2, ge=0.1, le=60)
    worker_offline_after_seconds: float = Field(default=10, ge=1, le=300)
    default_task_timeout_seconds: int = Field(default=60, ge=1, le=120)
    default_max_retries: int = Field(default=2, ge=0, le=5)
    task_lease_seconds: float = Field(default=30, gt=0, le=3600)
    task_lease_renew_interval_seconds: float = Field(default=10, gt=0, le=1800)
    recovery_scan_interval_seconds: float = Field(default=2, gt=0, le=300)
    recovery_batch_size: int = Field(default=100, ge=1, le=10_000)
    idempotency_retention_seconds: int = Field(default=86_400, ge=1, le=2_592_000)
    log_level: str = "INFO"

    @model_validator(mode="after")
    def lease_renewal_precedes_expiry(self) -> "Settings":
        if self.task_lease_renew_interval_seconds >= self.task_lease_seconds:
            raise ValueError("task lease renew interval must be less than lease duration")
        return self


@lru_cache
def get_settings() -> Settings:
    """Return cached validated configuration for the current process."""
    return Settings()
