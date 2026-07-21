"""Environment-backed settings for every process in the stack."""

from functools import lru_cache

from pydantic import Field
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
    log_level: str = "INFO"


@lru_cache
def get_settings() -> Settings:
    """Return cached validated configuration for the current process."""
    return Settings()
