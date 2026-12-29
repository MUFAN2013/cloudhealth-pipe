"""FHIR R4 Patient normalization and idempotent in-memory store."""

from cloudhealth_pipe.models.fhir import FhirPatient, NormalizedPatient


def normalize_patient(patient: FhirPatient) -> NormalizedPatient:
    """Convert a validated FHIR R4 Patient resource into a canonical model."""
    primary_name = next((n for n in patient.name if n.use == "official"), None)
    if primary_name is None and patient.name:
        primary_name = patient.name[0]

    first_name = primary_name.given[0].strip() if primary_name and primary_name.given else None
    last_name = (
        primary_name.family.strip() if primary_name and primary_name.family is not None else None
    )

    mrn = next(
        (ident.value.strip() for ident in patient.identifier if ident.value),
        None,
    )

    return NormalizedPatient(
        patient_id=patient.id.strip(),
        mrn=mrn,
        first_name=first_name,
        last_name=last_name,
        gender=patient.gender,
        birth_date=patient.birth_date,
        active=patient.active,
    )


class PatientStore:
    """Idempotent in-memory repository (replaced by async PostgreSQL in Phase 2)."""

    def __init__(self) -> None:
        self._patients: dict[str, NormalizedPatient] = {}

    def upsert(self, record: NormalizedPatient) -> bool:
        """Insert or update a normalized patient. Returns True if newly created."""
        is_new = record.patient_id not in self._patients
        self._patients[record.patient_id] = record
        return is_new

    def get(self, patient_id: str) -> NormalizedPatient | None:
        """Retrieve a normalized patient by canonical ID."""
        return self._patients.get(patient_id)

    def clear(self) -> None:
        """Reset all records (primarily for isolated test runs)."""
        self._patients.clear()
