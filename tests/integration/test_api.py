"""Integration tests for CloudHealth Pipe FastAPI endpoints."""

from collections.abc import Generator

import pytest
from fastapi.testclient import TestClient

from cloudhealth_pipe.main import app, store


@pytest.fixture(autouse=True)
def reset_store() -> Generator[None, None, None]:
    """Ensure every test runs against an isolated in-memory store."""
    store.clear()
    yield
    store.clear()


client = TestClient(app)


def test_health_check() -> None:
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_ingest_and_retrieve_synthetic_fhir_bundle() -> None:
    bundle_payload = {
        "resourceType": "Bundle",
        "id": "bundle-synthetic-001",
        "type": "collection",
        "entry": [
            {
                "resource": {
                    "resourceType": "Patient",
                    "id": "syn-100",
                    "identifier": [{"value": "MRN-100"}],
                    "name": [{"use": "official", "family": "Rivera", "given": ["Elena"]}],
                    "gender": "female",
                    "birthDate": "1979-11-02",
                }
            }
        ],
    }

    ingest_res = client.post("/v1/ingest/fhir", json=bundle_payload)
    assert ingest_res.status_code == 202
    assert ingest_res.json() == {
        "status": "accepted",
        "processed_count": 1,
        "created_count": 1,
        "updated_count": 0,
        "patient_ids": ["syn-100"],
    }

    # Re-ingesting the same patient should be idempotent (updated_count == 1)
    duplicate_res = client.post("/v1/ingest/fhir", json=bundle_payload)
    assert duplicate_res.status_code == 202
    assert duplicate_res.json()["created_count"] == 0
    assert duplicate_res.json()["updated_count"] == 1

    get_res = client.get("/v1/patients/syn-100")
    assert get_res.status_code == 200
    body = get_res.json()
    assert body["patient_id"] == "syn-100"
    assert body["first_name"] == "Elena"
    assert body["last_name"] == "Rivera"


def test_get_missing_patient_returns_404() -> None:
    response = client.get("/v1/patients/does-not-exist")
    assert response.status_code == 404


def test_invalid_fhir_resource_type_returns_422() -> None:
    bad_payload = {
        "resourceType": "NotABundle",
        "entry": [],
    }
    response = client.post("/v1/ingest/fhir", json=bad_payload)
    assert response.status_code == 422
