"""Async FHIR ingestion worker with bounded concurrency, exponential backoff, and DLQ routing."""

import asyncio
import logging
import signal
from typing import Literal

from pydantic import ValidationError

from cloudhealth_pipe.config import get_settings
from cloudhealth_pipe.db.base import create_engine_and_sessionmaker
from cloudhealth_pipe.db.repository import ClinicalRepository, PostgresClinicalRepository
from cloudhealth_pipe.models.fhir import FhirBundle
from cloudhealth_pipe.services.cache import CacheService, NullCacheService, RedisCacheService
from cloudhealth_pipe.services.queue import (
    IngestionQueue,
    QueuedIngestMessage,
    RedisStreamIngestionQueue,
)

logger = logging.getLogger(__name__)


class PoisonPillError(ValueError):
    """Non-retryable payload error that should route directly to the Dead-Letter Queue."""


def validate_bundle_payload(raw_payload: dict[str, object]) -> FhirBundle:
    """Pre-delivery validation gate verifying outer FHIR R4 Bundle contract."""
    if raw_payload.get("resourceType") != "Bundle":
        raise PoisonPillError(
            f"Pre-delivery gate rejected payload: expected resourceType='Bundle', "
            f"got {raw_payload.get('resourceType')!r}."
        )
    try:
        return FhirBundle.model_validate(raw_payload)
    except ValidationError as exc:
        raise PoisonPillError(f"Invalid FHIR Bundle schema: {exc.errors()[0]['msg']}") from exc


class IngestWorker:
    """Consumes queued FHIR bundles concurrently with retries, backoff, and DLQ routing."""

    def __init__(
        self,
        *,
        repository: ClinicalRepository,
        queue: IngestionQueue,
        cache: CacheService | None = None,
        max_retries: int = 3,
        backoff_base_seconds: float = 0.25,
        max_concurrency: int = 4,
        consumer_name: str = "worker-1",
    ) -> None:
        self._repo = repository
        self._queue = queue
        self._cache = cache or NullCacheService()
        self._max_retries = max(1, max_retries)
        self._backoff_base = max(0.0, backoff_base_seconds)
        self._semaphore = asyncio.Semaphore(max(1, max_concurrency))
        self._consumer_name = consumer_name

    async def process_message(
        self, message: QueuedIngestMessage
    ) -> Literal["completed", "dlq"]:
        """Process a single queued message with bounded retries and DLQ fallback."""
        async with self._semaphore:
            last_error = ""
            attempts = 0

            for attempt in range(1, self._max_retries + 1):
                attempts = attempt
                await self._repo.update_ingestion_job(
                    message.job_id,
                    status="processing",
                    attempt_count=attempt,
                )
                try:
                    bundle = validate_bundle_payload(message.raw_payload)
                    result = await self._repo.ingest_bundle(
                        bundle,
                        site_id=message.site_id,
                        source_partner_id=message.source_partner_id,
                        payload_sha256=message.payload_sha256,
                    )
                    if result.processed_count == 0 and result.error_count > 0:
                        raise PoisonPillError(
                            "Pre-delivery gate rejected bundle: all entries failed validation "
                            f"({'; '.join(result.errors[:3])})."
                        )

                    if self._cache.enabled:
                        await self._cache.invalidate_after_ingest(
                            result.patient_ids, site_id=message.site_id
                        )

                    await self._repo.update_ingestion_job(
                        message.job_id,
                        status="completed",
                        attempt_count=attempt,
                        run_id=result.run_id,
                        last_error=None,
                    )
                    if message.stream_id:
                        await self._queue.ack(message.stream_id)
                    return "completed"

                except PoisonPillError as exc:
                    last_error = str(exc)
                    logger.warning("Poison pill on job %s: %s", message.job_id, last_error)
                    break

                except Exception as exc:
                    last_error = f"{type(exc).__name__}: {exc}"
                    logger.warning(
                        "Transient failure on job %s (attempt %d/%d): %s",
                        message.job_id,
                        attempt,
                        self._max_retries,
                        last_error,
                    )
                    if attempt < self._max_retries and self._backoff_base > 0:
                        await asyncio.sleep(self._backoff_base * (2 ** (attempt - 1)))

            dlq_item = await self._repo.record_dead_letter(
                job_id=message.job_id,
                site_id=message.site_id,
                source_partner_id=message.source_partner_id,
                payload_sha256=message.payload_sha256,
                raw_payload=message.raw_payload,
                error_message=last_error or "Unknown worker error",
                attempt_count=attempts,
            )
            await self._repo.update_ingestion_job(
                message.job_id,
                status="dlq",
                attempt_count=attempts,
                dlq_id=dlq_item.dlq_id,
                last_error=last_error,
            )
            await self._repo.record_audit_event(
                event_type="dlq_routed",
                action="route_to_dlq",
                resource_type="DeadLetterMessage",
                resource_id=dlq_item.dlq_id,
                actor_id=self._consumer_name,
                outcome="dlq",
                metadata={
                    "job_id": message.job_id,
                    "site_id": message.site_id,
                    "attempt_count": attempts,
                    "error": last_error,
                },
            )
            if message.stream_id:
                await self._queue.ack(message.stream_id)
            return "dlq"

    async def run_once(self, *, batch_size: int = 10, block_ms: int = 100) -> int:
        """Fetch and concurrently process one batch of queued messages."""
        messages = await self._queue.read_batch(
            consumer_name=self._consumer_name,
            count=batch_size,
            block_ms=block_ms,
        )
        if not messages:
            return 0
        await asyncio.gather(*(self.process_message(msg) for msg in messages))
        return len(messages)

    async def run_forever(self, stop_event: asyncio.Event) -> None:
        """Continuously poll the stream until stop_event is set (graceful shutdown)."""
        logger.info(
            "Starting CloudHealth Pipe worker '%s' (backend=%s, max_retries=%d)",
            self._consumer_name,
            self._queue.backend_name,
            self._max_retries,
        )
        while not stop_event.is_set():
            try:
                await self.run_once(batch_size=10, block_ms=1000)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.exception("Worker poll error: %s", exc)
                await asyncio.sleep(1.0)
        logger.info("Worker '%s' shut down cleanly.", self._consumer_name)


async def _run_worker_cli() -> None:
    settings = get_settings()
    if not settings.redis_url:
        raise RuntimeError("REDIS_URL must be configured to run cloudhealth-worker.")

    engine, session_factory = create_engine_and_sessionmaker(settings.database_url)
    repo = PostgresClinicalRepository(session_factory)
    queue = RedisStreamIngestionQueue(
        settings.redis_url,
        stream_key=settings.ingest_stream_key,
        consumer_group=settings.ingest_consumer_group,
    )
    cache = RedisCacheService(
        settings.redis_url,
        stats_ttl_seconds=settings.cache_ttl_stats_seconds,
        summary_ttl_seconds=settings.cache_ttl_summary_seconds,
    )
    worker = IngestWorker(
        repository=repo,
        queue=queue,
        cache=cache,
        max_retries=settings.worker_max_retries,
        backoff_base_seconds=settings.worker_backoff_base_seconds,
        max_concurrency=settings.worker_max_concurrency,
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    try:
        await worker.run_forever(stop_event)
    finally:
        await queue.close()
        await cache.close()
        await engine.dispose()


def main() -> int:
    """CLI entrypoint for `cloudhealth-worker`."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    try:
        asyncio.run(_run_worker_cli())
    except KeyboardInterrupt:
        return 0
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
