"""Integration tests for CloudHealth Pipe FastAPI endpoints (in-memory & fake cache)."""

from collections.abc import Generator

import pytest
from fastapi.testclient import TestClient

from cloudhealth_pipe.config import Settings
from cloudhealth_pipe.db.repository import InMemoryClinicalRepository
from cloudhealth_pipe.main import create_app
from cloudhealth_pipe.models.fhir import PatientClinicalSummary, PipelineStats
from cloudhealth_pipe.services.queue import InMemoryIngestionQueue


class FakeCacheService:
    """In-memory CacheService double for deterministic cache HIT/MISS/invalidation tests."""

    def __init__(self) -> None:
        self._stats: dict[str, PipelineStats] = {}
        self._summaries: dict[str, PatientClinicalSummary] = {}

    @property
    def enabled(self) -> bool:
        return True

    async def ping(self) -> bool:
        return True

    async def get_stats(self, scope: str = "all") -> PipelineStats | None:
        return self._stats.get(scope)

    async def set_stats(self, stats: PipelineStats, scope: str = "all") -> None:
        self._stats[scope] = stats

    async def get_patient_summary(self, patient_id: str) -> PatientClinicalSummary | None:
        return self._summaries.get(patient_id)

    async def set_patient_summary(
        self, patient_id: str, summary: PatientClinicalSummary
    ) -> None:
        self._summaries[patient_id] = summary

    async def invalidate_after_ingest(
        self, patient_ids: list[str], *, site_id: str | None = None
    ) -> None:
        self._stats.pop("all", None)
        if site_id:
            self._stats.pop(site_id, None)
        for pid in patient_ids:
            self._summaries.pop(pid, None)

    async def close(self) -> None:
        return None


@pytest.fixture
def client() -> Generator[TestClient, None, None]:
    """Build an isolated TestClient with fresh in-memory repository, queue, and cache."""
    repo = InMemoryClinicalRepository()
    cache = FakeCacheService()
    queue = InMemoryIngestionQueue()
    settings = Settings(
        storage_backend="memory",
        redis_url=None,
        auth_enabled=False,
        rate_limit_enabled=False,
    )
    app = create_app(settings=settings, repository=repo, cache=cache, queue=queue)
    with TestClient(app) as test_client:
        yield test_client


def test_health_and_readiness_checks(client: TestClient) -> None:
    health = client.get("/health")
    assert health.status_code == 200
    assert health.json() == {"status": "ok"}

    ready = client.get("/health/ready")
    assert ready.status_code == 200
    assert ready.json() == {
        "status": "ready",
        "storage_backend": "memory",
        "database_ok": True,
        "cache_enabled": True,
        "cache_ok": True,
        "queue_backend": "memory",
        "queue_ok": True,
        "auth_enabled": False,
    }


def test_ingest_multi_resource_synthea_bundle_and_query_summary(client: TestClient) -> None:
    bundle_payload = {
        "resourceType": "Bundle",
        "id": "bundle-synthetic-001",
        "type": "transaction",
        "entry": [
            {
                "resource": {
                    "resourceType": "Patient",
                    "id": "syn-100",
                    "identifier": [{"value": "MRN-100"}],
                    "name": [{"use": "official", "family": "Rivera", "given": ["Elena"]}],
                    "gender": "female",
                    "birthDate": "1979-11-02",
                    "address": [{"city": "Sacramento", "state": "CA", "postalCode": "95814"}],
                }
            },
            {
                "resource": {
                    "resourceType": "Encounter",
                    "id": "enc-100",
                    "status": "finished",
                    "class": {"code": "AMB"},
                    "subject": {"reference": "urn:uuid:syn-100"},
                }
            },
            {
                "resource": {
                    "resourceType": "Condition",
                    "id": "cond-100",
                    "clinicalStatus": {"coding": [{"code": "active"}]},
                    "code": {"coding": [{"code": "38341003", "display": "Hypertension"}]},
                    "subject": {"reference": "urn:uuid:syn-100"},
                    "encounter": {"reference": "urn:uuid:enc-100"},
                }
            },
            {
                "resource": {
                    "resourceType": "Observation",
                    "id": "obs-100",
                    "status": "final",
                    "code": {"coding": [{"code": "8302-2", "display": "Body Height"}]},
                    "subject": {"reference": "urn:uuid:syn-100"},
                    "encounter": {"reference": "urn:uuid:enc-100"},
                    "valueQuantity": {"value": 165.2, "unit": "cm"},
                }
            },
            {
                "resource": {
                    "resourceType": "Claim",
                    "id": "claim-skipped-100",
                }
            },
        ],
    }

    ingest_res = client.post(
        "/v1/ingest/fhir",
        json=bundle_payload,
        headers={"X-Source-Partner": "ca-payer-alpha"},
    )
    assert ingest_res.status_code == 202
    body = ingest_res.json()
    assert body["run_id"] is not None
    assert len(body["payload_sha256"]) == 64
    assert body["processed_count"] == 4
    assert body["created_count"] == 4
    assert body["updated_count"] == 0
    assert body["skipped_count"] == 1
    assert body["resource_counts"] == {
        "Patient": 1,
        "Encounter": 1,
        "Condition": 1,
        "Observation": 1,
    }

    # Verify read-through cache MISS -> HIT behavior on summary and stats
    first_summary = client.get("/v1/patients/syn-100/summary")
    assert first_summary.status_code == 200
    assert first_summary.headers["X-Cache"] == "MISS"
    summary = first_summary.json()
    assert summary["patient"]["first_name"] == "Elena"
    assert summary["encounter_count"] == 1
    assert summary["condition_count"] == 1
    assert summary["observation_count"] == 1
    assert summary["observations"][0]["value_numeric"] == 165.2

    second_summary = client.get("/v1/patients/syn-100/summary")
    assert second_summary.status_code == 200
    assert second_summary.headers["X-Cache"] == "HIT"

    first_stats = client.get("/v1/stats")
    assert first_stats.status_code == 200
    assert first_stats.headers["X-Cache"] == "MISS"
    assert first_stats.json() == {
        "patients": 1,
        "encounters": 1,
        "conditions": 1,
        "observations": 1,
        "total_resources": 4,
    }
    second_stats = client.get("/v1/stats")
    assert second_stats.headers["X-Cache"] == "HIT"

    # Re-ingesting the same bundle is idempotent AND invalidates caches
    duplicate_res = client.post("/v1/ingest/fhir", json=bundle_payload)
    assert duplicate_res.status_code == 202
    assert duplicate_res.json()["created_count"] == 0
    assert duplicate_res.json()["updated_count"] == 4

    post_ingest_stats = client.get("/v1/stats")
    assert post_ingest_stats.headers["X-Cache"] == "MISS"

    # Audit provenance runs are recorded with SHA-256 and partner ID
    runs_res = client.get("/v1/audit/runs")
    assert runs_res.status_code == 200
    runs = runs_res.json()
    assert len(runs) == 2
    assert runs[1]["source_partner_id"] == "ca-payer-alpha"
    assert runs[0]["payload_sha256"] == runs[1]["payload_sha256"]


def test_list_patients_supports_search_state_filter_and_pagination(client: TestClient) -> None:
    bundle = {
        "resourceType": "Bundle",
        "type": "collection",
        "entry": [
            {
                "resource": {
                    "resourceType": "Patient",
                    "id": "pat-ca-1",
                    "identifier": [{"value": "MRN-CA-1"}],
                    "name": [{"use": "official", "family": "Alvarez", "given": ["Sofia"]}],
                    "gender": "female",
                    "address": [{"city": "Los Angeles", "state": "CA"}],
                }
            },
            {
                "resource": {
                    "resourceType": "Patient",
                    "id": "pat-ca-2",
                    "identifier": [{"value": "MRN-CA-2"}],
                    "name": [{"use": "official", "family": "Bennett", "given": ["Marcus"]}],
                    "gender": "male",
                    "address": [{"city": "San Diego", "state": "CA"}],
                }
            },
            {
                "resource": {
                    "resourceType": "Patient",
                    "id": "pat-wi-1",
                    "identifier": [{"value": "MRN-WI-1"}],
                    "name": [{"use": "official", "family": "Carter", "given": ["Nadia"]}],
                    "gender": "female",
                    "address": [{"city": "Wauwatosa", "state": "WI"}],
                }
            },
        ],
    }
    assert client.post("/v1/ingest/fhir", json=bundle).status_code == 202

    # State filter + pagination
    page_1 = client.get("/v1/patients", params={"state": "ca", "limit": 1, "offset": 0})
    assert page_1.status_code == 200
    p1_data = page_1.json()
    assert p1_data["total"] == 2
    assert p1_data["has_more"] is True
    assert [item["patient_id"] for item in p1_data["items"]] == ["pat-ca-1"]

    page_2 = client.get("/v1/patients", params={"state": "CA", "limit": 1, "offset": 1})
    assert page_2.status_code == 200
    p2_data = page_2.json()
    assert p2_data["has_more"] is False
    assert [item["patient_id"] for item in p2_data["items"]] == ["pat-ca-2"]

    # Search by MRN or name
    search_res = client.get("/v1/patients", params={"search": "MRN-WI-1"})
    assert search_res.status_code == 200
    assert search_res.json()["total"] == 1
    assert search_res.json()["items"][0]["last_name"] == "Carter"


def test_partial_validation_error_recorded_without_dropping_valid_entries(
    client: TestClient,
) -> None:
    bundle_payload = {
        "resourceType": "Bundle",
        "type": "transaction",
        "entry": [
            {"resource": {"resourceType": "Patient", "id": "syn-200", "gender": "male"}},
            {"resource": {"resourceType": "Patient", "id": ""}},  # invalid empty id
        ],
    }

    response = client.post("/v1/ingest/fhir", json=bundle_payload)
    assert response.status_code == 202
    body = response.json()
    assert body["processed_count"] == 1
    assert body["error_count"] == 1
    assert len(body["errors"]) == 1


def test_get_missing_patient_returns_404(client: TestClient) -> None:
    assert client.get("/v1/patients/does-not-exist").status_code == 404
    assert client.get("/v1/patients/does-not-exist/summary").status_code == 404


def test_invalid_fhir_resource_type_returns_422(client: TestClient) -> None:
    bad_payload = {
        "resourceType": "NotABundle",
        "entry": [],
    }
    response = client.post("/v1/ingest/fhir", json=bad_payload)
    assert response.status_code == 422
