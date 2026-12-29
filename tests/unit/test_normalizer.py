"""Unit tests for synthetic FHIR R4 clinical resource normalization."""

from datetime import date
from pathlib import Path

from cloudhealth_pipe.models.fhir import (
    FhirBundle,
    FhirCondition,
    FhirEncounter,
    FhirObservation,
    FhirPatient,
    FhirReference,
)
from cloudhealth_pipe.scripts.batch_ingest import discover_patient_bundles
from cloudhealth_pipe.services.normalizer import (
    ClinicalStore,
    extract_reference_id,
    ingest_bundle,
    normalize_condition,
    normalize_encounter,
    normalize_observation,
    normalize_patient,
)


def test_extract_reference_id_handles_synthea_and_rest_formats() -> None:
    assert extract_reference_id(FhirReference(reference="urn:uuid:abc-123")) == "abc-123"
    assert extract_reference_id(FhirReference(reference="Patient/pat-456")) == "pat-456"
    assert extract_reference_id(FhirReference(reference="raw-id")) == "raw-id"
    assert extract_reference_id(None) is None


def test_normalize_patient_prefers_official_name_and_mrn() -> None:
    payload = {
        "resourceType": "Patient",
        "id": "syn-patient-001",
        "active": True,
        "identifier": [
            {"system": "https://github.com/synthetichealth/synthea", "value": "uuid-001"},
            {
                "type": {"coding": [{"code": "MR", "display": "Medical Record Number"}]},
                "value": "MRN-9001",
            },
        ],
        "name": [
            {"use": "nickname", "family": "Doe", "given": ["Johnny"]},
            {"use": "official", "family": "Doe", "given": ["Jonathan", "M"]},
        ],
        "gender": "male",
        "birthDate": "1984-05-14",
        "address": [{"city": "Sacramento", "state": "CA", "postalCode": "95814"}],
    }

    normalized = normalize_patient(FhirPatient.model_validate(payload))

    assert normalized.patient_id == "syn-patient-001"
    assert normalized.mrn == "MRN-9001"
    assert normalized.first_name == "Jonathan"
    assert normalized.last_name == "Doe"
    assert normalized.gender == "male"
    assert normalized.birth_date == date(1984, 5, 14)
    assert normalized.city == "Sacramento"
    assert normalized.state == "CA"
    assert normalized.postal_code == "95814"
    assert normalized.deceased is False


def test_normalize_encounter_condition_and_observations() -> None:
    encounter = normalize_encounter(
        FhirEncounter.model_validate(
            {
                "resourceType": "Encounter",
                "id": "enc-001",
                "status": "finished",
                "class": {"code": "AMB"},
                "type": [
                    {
                        "coding": [
                            {"code": "410620009", "display": "Well child visit (procedure)"}
                        ]
                    }
                ],
                "subject": {"reference": "urn:uuid:pat-001"},
                "period": {
                    "start": "2024-06-22T00:08:51-05:00",
                    "end": "2024-06-22T00:23:51-05:00",
                },
                "serviceProvider": {"display": "CLINICAS DEL CAMINO REAL INC"},
            }
        )
    )
    assert encounter.patient_id == "pat-001"
    assert encounter.encounter_class == "AMB"
    assert encounter.type_code == "410620009"
    assert encounter.provider_name == "CLINICAS DEL CAMINO REAL INC"

    condition = normalize_condition(
        FhirCondition.model_validate(
            {
                "resourceType": "Condition",
                "id": "cond-001",
                "clinicalStatus": {"coding": [{"code": "active"}]},
                "verificationStatus": {"coding": [{"code": "confirmed"}]},
                "code": {
                    "coding": [
                        {
                            "system": "http://snomed.info/sct",
                            "code": "44054006",
                            "display": "Diabetes mellitus type 2",
                        }
                    ]
                },
                "subject": {"reference": "urn:uuid:pat-001"},
                "encounter": {"reference": "urn:uuid:enc-001"},
            }
        )
    )
    assert condition.patient_id == "pat-001"
    assert condition.encounter_id == "enc-001"
    assert condition.clinical_status == "active"
    assert condition.code == "44054006"

    bp_obs = normalize_observation(
        FhirObservation.model_validate(
            {
                "resourceType": "Observation",
                "id": "obs-bp",
                "status": "final",
                "category": [{"coding": [{"code": "vital-signs"}]}],
                "code": {"coding": [{"system": "http://loinc.org", "code": "85354-9"}]},
                "subject": {"reference": "urn:uuid:pat-001"},
                "encounter": {"reference": "urn:uuid:enc-001"},
                "component": [
                    {
                        "code": {"coding": [{"display": "Systolic Blood Pressure"}]},
                        "valueQuantity": {"value": 120.0, "unit": "mm[Hg]"},
                    },
                    {
                        "code": {"coding": [{"display": "Diastolic Blood Pressure"}]},
                        "valueQuantity": {"value": 80.0, "unit": "mm[Hg]"},
                    },
                ],
            }
        )
    )
    assert bp_obs.category == "vital-signs"
    assert bp_obs.value_text == (
        "Systolic Blood Pressure: 120 mm[Hg]; Diastolic Blood Pressure: 80 mm[Hg]"
    )


def test_ingest_bundle_skips_unsupported_types_and_is_idempotent() -> None:
    store = ClinicalStore()
    bundle = FhirBundle.model_validate(
        {
            "resourceType": "Bundle",
            "type": "transaction",
            "entry": [
                {"resource": {"resourceType": "Patient", "id": "p-1", "gender": "female"}},
                {"resource": {"resourceType": "Claim", "id": "clm-1"}},
                {"resource": {"resourceType": "Procedure", "id": "proc-1"}},
            ],
        }
    )

    first = ingest_bundle(bundle, store)
    assert first.processed_count == 1
    assert first.created_count == 1
    assert first.skipped_count == 2
    assert first.skipped_resource_types == {"Claim": 1, "Procedure": 1}

    second = ingest_bundle(bundle, store)
    assert second.created_count == 0
    assert second.updated_count == 1


def test_discover_patient_bundles_skips_synthea_metadata_files(tmp_path: Path) -> None:
    (tmp_path / "hospitalInformation123.json").write_text("{}", encoding="utf-8")
    (tmp_path / "practitionerInformation123.json").write_text("{}", encoding="utf-8")
    (tmp_path / "Alice_Patient.json").write_text("{}", encoding="utf-8")
    (tmp_path / "Bob_Patient.json").write_text("{}", encoding="utf-8")

    found = discover_patient_bundles(tmp_path)
    assert [p.name for p in found] == ["Alice_Patient.json", "Bob_Patient.json"]

    limited = discover_patient_bundles(tmp_path, limit=1)
    assert [p.name for p in limited] == ["Alice_Patient.json"]
