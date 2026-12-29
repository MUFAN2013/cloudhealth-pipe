"""Unit tests for synthetic FHIR R4 normalization logic."""

from datetime import date

from cloudhealth_pipe.models.fhir import FhirPatient
from cloudhealth_pipe.services.normalizer import PatientStore, normalize_patient


def test_normalize_patient_prefers_official_name() -> None:
    payload = {
        "resourceType": "Patient",
        "id": "syn-patient-001",
        "active": True,
        "identifier": [{"system": "http://synthetic.example.org/mrn", "value": "MRN-9001"}],
        "name": [
            {"use": "nickname", "family": "Doe", "given": ["Johnny"]},
            {"use": "official", "family": "Doe", "given": ["Jonathan", "M"]},
        ],
        "gender": "male",
        "birthDate": "1984-05-14",
    }

    normalized = normalize_patient(FhirPatient.model_validate(payload))

    assert normalized.patient_id == "syn-patient-001"
    assert normalized.mrn == "MRN-9001"
    assert normalized.first_name == "Jonathan"
    assert normalized.last_name == "Doe"
    assert normalized.gender == "male"
    assert normalized.birth_date == date(1984, 5, 14)


def test_normalize_patient_handles_missing_optional_fields() -> None:
    payload = {
        "resourceType": "Patient",
        "id": "syn-patient-002",
    }

    normalized = normalize_patient(FhirPatient.model_validate(payload))

    assert normalized.patient_id == "syn-patient-002"
    assert normalized.mrn is None
    assert normalized.first_name is None
    assert normalized.last_name is None
    assert normalized.gender == "unknown"


def test_patient_store_upsert_is_idempotent() -> None:
    store = PatientStore()
    first_record = normalize_patient(
        FhirPatient.model_validate({"resourceType": "Patient", "id": "syn-003", "gender": "female"})
    )
    updated_record = normalize_patient(
        FhirPatient.model_validate(
            {
                "resourceType": "Patient",
                "id": "syn-003",
                "gender": "female",
                "name": [{"use": "official", "family": "Smith", "given": ["Jane"]}],
            }
        )
    )

    assert store.upsert(first_record) is True
    assert store.upsert(updated_record) is False

    stored = store.get("syn-003")
    assert stored is not None
    assert stored.first_name == "Jane"
    assert stored.last_name == "Smith"
