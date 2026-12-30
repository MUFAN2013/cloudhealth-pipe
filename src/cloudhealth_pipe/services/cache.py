"""Redis read-through caching with graceful fail-open fallback."""

import logging
from typing import Protocol

from redis.asyncio import Redis
from redis.exceptions import RedisError

from cloudhealth_pipe.models.fhir import PatientClinicalSummary, PipelineStats

logger = logging.getLogger(__name__)

STATS_CACHE_KEY = "cloudhealth:v1:stats"
SUMMARY_CACHE_PREFIX = "cloudhealth:v1:patient_summary:"


class CacheService(Protocol):
    """Protocol for read-through clinical API caching."""

    @property
    def enabled(self) -> bool:
        """Whether a backing cache store is active."""
        ...

    async def ping(self) -> bool:
        """Return True if cache store is reachable."""
        ...

    async def get_stats(self) -> PipelineStats | None:
        """Retrieve cached aggregate pipeline stats if present."""
        ...

    async def set_stats(self, stats: PipelineStats) -> None:
        """Store aggregate pipeline stats with configured TTL."""
        ...

    async def get_patient_summary(self, patient_id: str) -> PatientClinicalSummary | None:
        """Retrieve cached longitudinal patient summary if present."""
        ...

    async def set_patient_summary(
        self, patient_id: str, summary: PatientClinicalSummary
    ) -> None:
        """Store longitudinal patient summary with configured TTL."""
        ...

    async def invalidate_after_ingest(self, patient_ids: list[str]) -> None:
        """Evict aggregate stats and affected patient summaries after ingestion."""
        ...

    async def close(self) -> None:
        """Release underlying network connections."""
        ...


class NullCacheService:
    """No-op cache implementation used when Redis is not configured."""

    @property
    def enabled(self) -> bool:
        return False

    async def ping(self) -> bool:
        return False

    async def get_stats(self) -> PipelineStats | None:
        return None

    async def set_stats(self, stats: PipelineStats) -> None:
        return None

    async def get_patient_summary(self, patient_id: str) -> PatientClinicalSummary | None:
        return None

    async def set_patient_summary(
        self, patient_id: str, summary: PatientClinicalSummary
    ) -> None:
        return None

    async def invalidate_after_ingest(self, patient_ids: list[str]) -> None:
        return None

    async def close(self) -> None:
        return None


class RedisCacheService:
    """Async Redis read-through cache for clinical summary and stats endpoints."""

    def __init__(
        self,
        redis_url: str,
        *,
        stats_ttl_seconds: int = 60,
        summary_ttl_seconds: int = 120,
    ) -> None:
        self._client: Redis = Redis.from_url(redis_url, decode_responses=True)
        self._stats_ttl = stats_ttl_seconds
        self._summary_ttl = summary_ttl_seconds

    @property
    def enabled(self) -> bool:
        return True

    async def ping(self) -> bool:
        try:
            return bool(await self._client.ping())
        except RedisError as exc:
            logger.warning("Redis ping failed: %s", exc)
            return False

    async def get_stats(self) -> PipelineStats | None:
        try:
            raw = await self._client.get(STATS_CACHE_KEY)
            if raw is None:
                return None
            return PipelineStats.model_validate_json(raw)
        except (RedisError, ValueError) as exc:
            logger.warning("Redis get_stats failed (failing open): %s", exc)
            return None

    async def set_stats(self, stats: PipelineStats) -> None:
        try:
            await self._client.set(
                STATS_CACHE_KEY,
                stats.model_dump_json(),
                ex=self._stats_ttl,
            )
        except RedisError as exc:
            logger.warning("Redis set_stats failed (failing open): %s", exc)

    async def get_patient_summary(self, patient_id: str) -> PatientClinicalSummary | None:
        try:
            raw = await self._client.get(f"{SUMMARY_CACHE_PREFIX}{patient_id}")
            if raw is None:
                return None
            return PatientClinicalSummary.model_validate_json(raw)
        except (RedisError, ValueError) as exc:
            logger.warning("Redis get_patient_summary failed (failing open): %s", exc)
            return None

    async def set_patient_summary(
        self, patient_id: str, summary: PatientClinicalSummary
    ) -> None:
        try:
            await self._client.set(
                f"{SUMMARY_CACHE_PREFIX}{patient_id}",
                summary.model_dump_json(),
                ex=self._summary_ttl,
            )
        except RedisError as exc:
            logger.warning("Redis set_patient_summary failed (failing open): %s", exc)

    async def invalidate_after_ingest(self, patient_ids: list[str]) -> None:
        keys = [STATS_CACHE_KEY, *(f"{SUMMARY_CACHE_PREFIX}{pid}" for pid in set(patient_ids))]
        try:
            await self._client.delete(*keys)
        except RedisError as exc:
            logger.warning("Redis invalidation failed (failing open): %s", exc)

    async def close(self) -> None:
        await self._client.aclose()
