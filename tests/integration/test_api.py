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


def test_ingest_multi_resource_synthea_bundle_and_query_summary() -> None:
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

    ingest_res = client.post("/v1/ingest/fhir", json=bundle_payload)
    assert ingest_res.status_code == 202
    body = ingest_res.json()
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

    # Re-ingesting the same bundle is idempotent
    duplicate_res = client.post("/v1/ingest/fhir", json=bundle_payload)
    assert duplicate_res.status_code == 202
    assert duplicate_res.json()["created_count"] == 0
    assert duplicate_res.json()["updated_count"] == 4

    summary_res = client.get("/v1/patients/syn-100/summary")
    assert summary_res.status_code == 200
    summary = summary_res.json()
    assert summary["patient"]["first_name"] == "Elena"
    assert summary["encounter_count"] == 1
    assert summary["condition_count"] == 1
    assert summary["observation_count"] == 1
    assert summary["observations"][0]["value_numeric"] == 165.2

    stats_res = client.get("/v1/stats")
    assert stats_res.status_code == 200
    assert stats_res.json() == {
        "patients": 1,
        "encounters": 1,
        "conditions": 1,
        "observations": 1,
        "total_resources": 4,
    }


def test_partial_validation_error_recorded_without_dropping_valid_entries() -> None:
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


def test_get_missing_patient_returns_404() -> None:
    assert client.get("/v1/patients/does-not-exist").status_code == 404
    assert client.get("/v1/patients/does-not-exist/summary").status_code == 404


def test_invalid_fhir_resource_type_returns_422() -> None:
    bad_payload = {
        "resourceType": "NotABundle",
        "entry": [],
    }
    response = client.post("/v1/ingest/fhir", json=bad_payload)
    assert response.status_code == 422
