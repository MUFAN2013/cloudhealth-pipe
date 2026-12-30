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

    # Week 3: Async queue & worker settings
    ingest_stream_key: str = "cloudhealth:v1:stream:ingest"
    ingest_consumer_group: str = "cloudhealth-workers"
    worker_max_retries: int = 3
    worker_backoff_base_seconds: float = 0.25
    worker_max_concurrency: int = 4

    # Week 3: Security, RBAC & rate-limiting settings
    auth_enabled: bool = False
    jwt_secret_key: str = "local-dev-insecure-secret-change-in-production-32bytes"
    jwt_algorithm: str = "HS256"
    # Comma-separated format: "<key>:<actor_id>:<role>:<site1|site2>:<use1|use2>"
    api_keys_config: str = ""
    rate_limit_enabled: bool = False
    rate_limit_requests_per_minute: int = 120


@lru_cache
def get_settings() -> Settings:
    """Return cached runtime settings."""
    return Settings()
