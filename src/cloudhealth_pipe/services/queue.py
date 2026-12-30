"""Asynchronous ingestion queue supporting Redis Streams and in-memory fallback."""

import json
import logging
from collections import deque
from datetime import UTC, datetime
from typing import Any, Protocol

from pydantic import BaseModel, Field
from redis.asyncio import Redis
from redis.exceptions import RedisError, ResponseError

logger = logging.getLogger(__name__)


class QueuedIngestMessage(BaseModel):
    """Envelope placed on the ingestion stream for asynchronous worker processing."""

    job_id: str
    stream_id: str = ""
    site_id: str = "default-site"
    source_partner_id: str = "synthea"
    payload_sha256: str
    raw_payload: dict[str, Any]
    enqueued_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


class IngestionQueue(Protocol):
    """Async producer/consumer queue contract for decoupled FHIR ingestion."""

    @property
    def backend_name(self) -> str:
        ...

    async def ping(self) -> bool:
        ...

    async def enqueue(self, message: QueuedIngestMessage) -> str:
        """Append a job message to the queue and return its stream/message ID."""
        ...

    async def read_batch(
        self,
        *,
        consumer_name: str = "worker-1",
        count: int = 10,
        block_ms: int = 1000,
    ) -> list[QueuedIngestMessage]:
        """Fetch up to `count` pending messages for processing."""
        ...

    async def ack(self, stream_id: str) -> None:
        """Acknowledge successful or DLQ-routed handling of a stream message."""
        ...

    async def close(self) -> None:
        ...


class InMemoryIngestionQueue:
    """In-memory deque queue used for fast deterministic unit and integration tests."""

    def __init__(self) -> None:
        self._items: deque[QueuedIngestMessage] = deque()
        self._seq: int = 0
        self.acked_ids: list[str] = []

    @property
    def backend_name(self) -> str:
        return "memory"

    async def ping(self) -> bool:
        return True

    async def enqueue(self, message: QueuedIngestMessage) -> str:
        self._seq += 1
        stream_id = f"mem-{self._seq}"
        self._items.append(message.model_copy(update={"stream_id": stream_id}))
        return stream_id

    async def read_batch(
        self,
        *,
        consumer_name: str = "worker-1",
        count: int = 10,
        block_ms: int = 1000,
    ) -> list[QueuedIngestMessage]:
        batch: list[QueuedIngestMessage] = []
        while self._items and len(batch) < count:
            batch.append(self._items.popleft())
        return batch

    async def ack(self, stream_id: str) -> None:
        self.acked_ids.append(stream_id)

    async def close(self) -> None:
        self._items.clear()


class RedisStreamIngestionQueue:
    """Redis Streams producer/consumer group queue for decoupled FHIR ingestion."""

    def __init__(
        self,
        redis_url: str,
        *,
        stream_key: str = "cloudhealth:v1:stream:ingest",
        consumer_group: str = "cloudhealth-workers",
    ) -> None:
        self._client: Redis = Redis.from_url(redis_url, decode_responses=True)
        self._stream_key = stream_key
        self._consumer_group = consumer_group
        self._group_ready = False

    @property
    def backend_name(self) -> str:
        return "redis_streams"

    async def ping(self) -> bool:
        try:
            return bool(await self._client.ping())
        except RedisError as exc:
            logger.warning("Redis stream ping failed: %s", exc)
            return False

    async def ensure_consumer_group(self) -> None:
        """Create the Redis Stream consumer group idempotently if not already created."""
        if self._group_ready:
            return
        try:
            await self._client.xgroup_create(
                name=self._stream_key,
                groupname=self._consumer_group,
                id="0",
                mkstream=True,
            )
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise
        self._group_ready = True

    async def enqueue(self, message: QueuedIngestMessage) -> str:
        await self.ensure_consumer_group()
        fields = {
            "job_id": message.job_id,
            "site_id": message.site_id,
            "source_partner_id": message.source_partner_id,
            "payload_sha256": message.payload_sha256,
            "raw_payload": json.dumps(message.raw_payload),
            "enqueued_at": message.enqueued_at.isoformat(),
        }
        stream_id = await self._client.xadd(self._stream_key, fields)  # type: ignore[arg-type]
        return str(stream_id)

    async def read_batch(
        self,
        *,
        consumer_name: str = "worker-1",
        count: int = 10,
        block_ms: int = 1000,
    ) -> list[QueuedIngestMessage]:
        await self.ensure_consumer_group()
        raw_response: Any = await self._client.xreadgroup(
            groupname=self._consumer_group,
            consumername=consumer_name,
            streams={self._stream_key: ">"},
            count=count,
            block=block_ms,
        )
        messages: list[QueuedIngestMessage] = []
        if not isinstance(raw_response, list):
            return messages
        for _stream, entries in raw_response:
            for stream_id, data in entries:
                raw_payload = json.loads(data["raw_payload"])
                messages.append(
                    QueuedIngestMessage(
                        job_id=data["job_id"],
                        stream_id=str(stream_id),
                        site_id=data.get("site_id", "default-site"),
                        source_partner_id=data.get("source_partner_id", "synthea"),
                        payload_sha256=data["payload_sha256"],
                        raw_payload=raw_payload,
                        enqueued_at=datetime.fromisoformat(data["enqueued_at"]),
                    )
                )
        return messages

    async def ack(self, stream_id: str) -> None:
        await self._client.xack(self._stream_key, self._consumer_group, stream_id)

    async def close(self) -> None:
        await self._client.aclose()
