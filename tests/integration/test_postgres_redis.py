"""End-to-end integration tests against real PostgreSQL 16 (pgvector) and Redis 7.

Run automatically in GitHub Actions CI or locally when TEST_DATABASE_URL is set:
    $env:TEST_DATABASE_URL="postgresql+asyncpg://cloudhealth:cloudhealth@localhost:5432/cloudhealth"
    $env:TEST_REDIS_URL="redis://localhost:6379/0"
    uv run pytest tests/integration/test_postgres_redis.py -v
"""

import os
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import func, select

from cloudhealth_pipe.db.base import create_engine_and_sessionmaker
from cloudhealth_pipe.db.models import AuditEventRecord, IngestionRunRecord
from cloudhealth_pipe.db.repository import PostgresClinicalRepository
from cloudhealth_pipe.main import create_app
from cloudhealth_pipe.services.cache import CacheService, NullCacheService, RedisCacheService

TEST_DATABASE_URL = os.environ.get("TEST_DATABASE_URL")
TEST_REDIS_URL = os.environ.get("TEST_REDIS_URL")

pytestmark = pytest.mark.skipif(
    not TEST_DATABASE_URL,
    reason="Set TEST_DATABASE_URL to run real PostgreSQL/Redis integration tests.",
)


@pytest_asyncio.fixture
async def pg_env() -> AsyncIterator[tuple[AsyncClient, PostgresClinicalRepository]]:
    assert TEST_DATABASE_URL is not None
    engine, session_factory = create_engine_and_sessionmaker(TEST_DATABASE_URL)
    repo = PostgresClinicalRepository(session_factory)
    cache: CacheService = (
        RedisCacheService(TEST_REDIS_URL) if TEST_REDIS_URL else NullCacheService()
    )

    await repo.clear()
    await cache.invalidate_after_ingest(["pg-pat-1", "pg-pat-2"])
    app = create_app(repository=repo, cache=cache)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        yield client, repo

    await repo.clear()
    await cache.close()
    await engine.dispose()


async def test_postgres_idempotent_upsert_audit_provenance_and_redis_cache(
    pg_env: tuple[AsyncClient, PostgresClinicalRepository],
) -> None:
    client, repo = pg_env

    ready = await client.get("/health/ready")
    assert ready.status_code == 200
    assert ready.json()["storage_backend"] == "postgres"
    assert ready.json()["database_ok"] is True

    bundle = {
        "resourceType": "Bundle",
        "id": "pg-bundle-001",
        "type": "transaction",
        "entry": [
            {
                "resource": {
                    "resourceType": "Patient",
                    "id": "pg-pat-1",
                    "identifier": [{"value": "MRN-PG-1"}],
                    "name": [{"use": "official", "family": "Wright", "given": ["Jordan"]}],
                    "gender": "male",
                    "birthDate": "1985-06-15",
                    "address": [{"city": "Wauwatosa", "state": "WI", "postalCode": "53213"}],
                }
            },
            {
                "resource": {
                    "resourceType": "Encounter",
                    "id": "pg-enc-1",
                    "status": "finished",
                    "class": {"code": "AMB"},
                    "subject": {"reference": "urn:uuid:pg-pat-1"},
                }
            },
            {
                "resource": {
                    "resourceType": "Condition",
                    "id": "pg-cond-1",
                    "clinicalStatus": {"coding": [{"code": "active"}]},
                    "code": {"coding": [{"code": "44054006", "display": "Type 2 diabetes"}]},
                    "subject": {"reference": "urn:uuid:pg-pat-1"},
                    "encounter": {"reference": "urn:uuid:pg-enc-1"},
                }
            },
            {
                "resource": {
                    "resourceType": "Observation",
                    "id": "pg-obs-1",
                    "status": "final",
                    "code": {"coding": [{"code": "4548-4", "display": "Hemoglobin A1c"}]},
                    "subject": {"reference": "urn:uuid:pg-pat-1"},
                    "encounter": {"reference": "urn:uuid:pg-enc-1"},
                    "valueQuantity": {"value": 6.4, "unit": "%"},
                }
            },
            {
                "resource": {
                    "resourceType": "Encounter",
                    "id": "pg-enc-orphan",
                    "status": "finished",
                    "subject": {"reference": "urn:uuid:missing-patient-id"},
                }
            },
        ],
    }

    # First ingest: 4 created, 1 orphan FK safely captured as error
    first = await client.post(
        "/v1/ingest/fhir",
        json=bundle,
        headers={"X-Source-Partner": "wi-hie-partner"},
    )
    assert first.status_code == 202
    first_body = first.json()
    assert first_body["created_count"] == 4
    assert first_body["updated_count"] == 0
    assert first_body["error_count"] == 1
    assert "missing-patient-id" in first_body["errors"][0]

    # Second ingest: Postgres ON CONFLICT DO UPDATE (xmax != 0) -> 0 created, 4 updated
    second = await client.post("/v1/ingest/fhir", json=bundle)
    assert second.status_code == 202
    assert second.json()["created_count"] == 0
    assert second.json()["updated_count"] == 4

    # Verify paginated search & state filtering
    search_res = await client.get("/v1/patients", params={"search": "Wright", "state": "WI"})
    assert search_res.status_code == 200
    assert search_res.json()["total"] == 1
    assert search_res.json()["items"][0]["patient_id"] == "pg-pat-1"

    # Verify summary & Redis cache MISS -> HIT -> invalidation
    summary_1 = await client.get("/v1/patients/pg-pat-1/summary", headers={"X-Actor-Id": "dr-1"})
    assert summary_1.status_code == 200
    assert summary_1.json()["observation_count"] == 1
    if TEST_REDIS_URL:
        assert summary_1.headers["X-Cache"] == "MISS"
        summary_2 = await client.get("/v1/patients/pg-pat-1/summary")
        assert summary_2.headers["X-Cache"] == "HIT"

        await client.post("/v1/ingest/fhir", json=bundle)
        summary_3 = await client.get("/v1/patients/pg-pat-1/summary")
        assert summary_3.headers["X-Cache"] == "MISS"

    # Verify immutable provenance & audit tables in Postgres
    async with repo._session_factory() as session:
        run_count = int(
            (await session.execute(select(func.count()).select_from(IngestionRunRecord)))
            .scalar_one()
        )
        audit_count = int(
            (await session.execute(select(func.count()).select_from(AuditEventRecord)))
            .scalar_one()
        )
    assert run_count >= 2
    assert audit_count >= 3
