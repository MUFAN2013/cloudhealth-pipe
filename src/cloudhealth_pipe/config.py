"""Application settings loaded from environment variables or .env."""

from functools import lru_cache
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration for CloudHealth Pipe."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: str = "local"
    log_level: str = "INFO"
    storage_backend: Literal["memory", "postgres"] = "memory"
    database_url: str = "postgresql+asyncpg://cloudhealth:cloudhealth@localhost:5432/cloudhealth"
    redis_url: str | None = None
    cache_ttl_stats_seconds: int = 60
    cache_ttl_summary_seconds: int = 120


@lru_cache
def get_settings() -> Settings:
    """Return cached runtime settings."""
    return Settings()
