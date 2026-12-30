"""FHIR R4 clinical resource normalization and idempotent in-memory store."""

from collections import Counter
from dataclasses import dataclass, field

from pydantic import ValidationError

from cloudhealth_pipe.models.fhir import (
    FhirBundle,
    FhirCodeableConcept,
    FhirCondition,
    FhirEncounter,
    FhirObservation,
    FhirPatient,
    FhirReference,
    IngestResponse,
    NormalizedCondition,
    NormalizedEncounter,
    NormalizedObservation,
    NormalizedPatient,
    PatientClinicalSummary,
    PipelineStats,
)


def extract_reference_id(ref: FhirReference | None) -> str | None:
    """Extract canonical resource ID from 'urn:uuid:<id>' or 'Resource/<id>' references."""
    if ref is None or not ref.reference:
        return None
    raw = ref.reference.strip()
    if raw.startswith("urn:uuid:"):
        return raw.removeprefix("urn:uuid:")
    if "/" in raw:
        return raw.rsplit("/", 1)[-1]
    return raw


def extract_primary_coding(
    concept: FhirCodeableConcept | None,
) -> tuple[str | None, str | None, str | None]:
    """Return (system, code, display) from a FHIR CodeableConcept."""
    if concept is None:
        return (None, None, None)
    if concept.coding:
        first = concept.coding[0]
        display = first.display or concept.text
        return (first.system, first.code, display)
    return (None, None, concept.text)


def normalize_patient(patient: FhirPatient) -> NormalizedPatient:
    """Convert a validated FHIR R4 Patient resource into a canonical model."""
    primary_name = next((n for n in patient.name if n.use == "official"), None)
    if primary_name is None and patient.name:
        primary_name = patient.name[0]

    first_name = primary_name.given[0].strip() if primary_name and primary_name.given else None
    last_name = (
        primary_name.family.strip() if primary_name and primary_name.family is not None else None
    )

    # Prefer explicit MRN identifier when present (Synthea includes an MR coding), else first value.
    mrn: str | None = None
    for ident in patient.identifier:
        if ident.value and ident.type:
            _, code, _ = extract_primary_coding(ident.type)
            if code == "MR":
                mrn = ident.value.strip()
                break
    if mrn is None:
        mrn = next(
            (ident.value.strip() for ident in patient.identifier if ident.value),
            None,
        )

    primary_address = patient.address[0] if patient.address else None

    return NormalizedPatient(
        patient_id=patient.id.strip(),
        mrn=mrn,
        first_name=first_name,
        last_name=last_name,
        gender=patient.gender,
        birth_date=patient.birth_date,
        deceased=patient.deceased_date_time is not None,
        city=primary_address.city if primary_address else None,
        state=primary_address.state if primary_address else None,
        postal_code=primary_address.postal_code if primary_address else None,
        active=patient.active,
    )


def normalize_encounter(encounter: FhirEncounter) -> NormalizedEncounter:
    """Convert a validated FHIR R4 Encounter resource into a canonical model."""
    primary_type = encounter.type[0] if encounter.type else None
    _, type_code, type_display = extract_primary_coding(primary_type)

    return NormalizedEncounter(
        encounter_id=encounter.id.strip(),
        patient_id=extract_reference_id(encounter.subject),
        status=encounter.status,
        encounter_class=encounter.encounter_class.code if encounter.encounter_class else None,
        type_code=type_code,
        type_display=type_display,
        start_time=encounter.period.start if encounter.period else None,
        end_time=encounter.period.end if encounter.period else None,
        provider_name=encounter.service_provider.display if encounter.service_provider else None,
    )


def normalize_condition(condition: FhirCondition) -> NormalizedCondition:
    """Convert a validated FHIR R4 Condition resource into a canonical model."""
    _, clinical_status, _ = extract_primary_coding(condition.clinical_status)
    _, verification_status, _ = extract_primary_coding(condition.verification_status)
    code_system, code, display = extract_primary_coding(condition.code)

    return NormalizedCondition(
        condition_id=condition.id.strip(),
        patient_id=extract_reference_id(condition.subject),
        encounter_id=extract_reference_id(condition.encounter),
        clinical_status=clinical_status,
        verification_status=verification_status,
        code_system=code_system,
        code=code,
        display=display,
        onset_time=condition.onset_date_time,
        abatement_time=condition.abatement_date_time,
        recorded_date=condition.recorded_date,
    )


def normalize_observation(observation: FhirObservation) -> NormalizedObservation:
    """Convert a validated FHIR R4 Observation resource into a canonical model."""
    primary_cat = observation.category[0] if observation.category else None
    _, category_code, category_display = extract_primary_coding(primary_cat)
    code_system, code, display = extract_primary_coding(observation.code)

    value_numeric: float | None = None
    value_unit: str | None = None
    value_text: str | None = None

    if observation.value_quantity is not None:
        value_numeric = observation.value_quantity.value
        value_unit = observation.value_quantity.unit or observation.value_quantity.code
    elif observation.value_codeable_concept is not None:
        _, _, value_text = extract_primary_coding(observation.value_codeable_concept)
    elif observation.value_string is not None:
        value_text = observation.value_string.strip()
    elif observation.component:
        parts: list[str] = []
        for comp in observation.component:
            _, _, comp_label = extract_primary_coding(comp.code)
            if comp.value_quantity is not None and comp.value_quantity.value is not None:
                unit = comp.value_quantity.unit or comp.value_quantity.code or ""
                formatted = f"{comp.value_quantity.value:g} {unit}".strip()
                parts.append(f"{comp_label}: {formatted}" if comp_label else formatted)
            elif comp.value_string:
                text_val = (
                    f"{comp_label}: {comp.value_string}" if comp_label else comp.value_string
                )
                parts.append(text_val)
        if parts:
            value_text = "; ".join(parts)

    return NormalizedObservation(
        observation_id=observation.id.strip(),
        patient_id=extract_reference_id(observation.subject),
        encounter_id=extract_reference_id(observation.encounter),
        status=observation.status,
        category=category_code or category_display,
        code_system=code_system,
        code=code,
        display=display,
        effective_time=observation.effective_date_time,
        value_numeric=value_numeric,
        value_unit=value_unit,
        value_text=value_text,
    )


class ClinicalStore:
    """Idempotent in-memory clinical repository (replaced by async PostgreSQL in Phase 2)."""

    def __init__(self) -> None:
        self._patients: dict[str, NormalizedPatient] = {}
        self._encounters: dict[str, NormalizedEncounter] = {}
        self._conditions: dict[str, NormalizedCondition] = {}
        self._observations: dict[str, NormalizedObservation] = {}

    def upsert_patient(self, record: NormalizedPatient) -> bool:
        """Insert or update a normalized patient. Returns True if newly created."""
        is_new = record.patient_id not in self._patients
        self._patients[record.patient_id] = record
        return is_new

    def upsert_encounter(self, record: NormalizedEncounter) -> bool:
        """Insert or update a normalized encounter. Returns True if newly created."""
        is_new = record.encounter_id not in self._encounters
        self._encounters[record.encounter_id] = record
        return is_new

    def upsert_condition(self, record: NormalizedCondition) -> bool:
        """Insert or update a normalized condition. Returns True if newly created."""
        is_new = record.condition_id not in self._conditions
        self._conditions[record.condition_id] = record
        return is_new

    def upsert_observation(self, record: NormalizedObservation) -> bool:
        """Insert or update a normalized observation. Returns True if newly created."""
        is_new = record.observation_id not in self._observations
        self._observations[record.observation_id] = record
        return is_new

    def get_patient(self, patient_id: str) -> NormalizedPatient | None:
        """Retrieve a normalized patient by canonical ID."""
        return self._patients.get(patient_id)

    def get_patient_summary(self, patient_id: str) -> PatientClinicalSummary | None:
        """Assemble a longitudinal summary for a patient across all clinical tables."""
        patient = self._patients.get(patient_id)
        if patient is None:
            return None

        encounters = [e for e in self._encounters.values() if e.patient_id == patient_id]
        conditions = [c for c in self._conditions.values() if c.patient_id == patient_id]
        observations = [o for o in self._observations.values() if o.patient_id == patient_id]

        return PatientClinicalSummary(
            patient=patient,
            encounter_count=len(encounters),
            condition_count=len(conditions),
            observation_count=len(observations),
            encounters=encounters,
            conditions=conditions,
            observations=observations,
        )

    def get_stats(self) -> PipelineStats:
        """Return aggregate counts across all stored clinical resource tables."""
        p_count = len(self._patients)
        e_count = len(self._encounters)
        c_count = len(self._conditions)
        o_count = len(self._observations)
        return PipelineStats(
            patients=p_count,
            encounters=e_count,
            conditions=c_count,
            observations=o_count,
            total_resources=p_count + e_count + c_count + o_count,
        )

    def clear(self) -> None:
        """Reset all stored records (primarily for isolated test runs)."""
        self._patients.clear()
        self._encounters.clear()
        self._conditions.clear()
        self._observations.clear()


@dataclass
class ParsedBundle:
    """Validated and normalized FHIR R4 resources partitioned by resourceType."""

    patients: list[NormalizedPatient] = field(default_factory=list)
    encounters: list[NormalizedEncounter] = field(default_factory=list)
    conditions: list[NormalizedCondition] = field(default_factory=list)
    observations: list[NormalizedObservation] = field(default_factory=list)
    skipped_types: Counter[str] = field(default_factory=Counter)
    errors: list[str] = field(default_factory=list)


def parse_bundle_resources(bundle: FhirBundle) -> ParsedBundle:
    """Validate and normalize supported FHIR R4 entries while isolating per-entry errors."""
    parsed = ParsedBundle()

    for idx, entry in enumerate(bundle.entry):
        raw = entry.resource
        if not raw:
            parsed.skipped_types["EmptyEntry"] += 1
            continue

        resource_type = raw.get("resourceType")
        if not isinstance(resource_type, str):
            parsed.errors.append(f"entry[{idx}]: missing or non-string resourceType")
            continue

        try:
            if resource_type == "Patient":
                parsed.patients.append(normalize_patient(FhirPatient.model_validate(raw)))
            elif resource_type == "Encounter":
                parsed.encounters.append(normalize_encounter(FhirEncounter.model_validate(raw)))
            elif resource_type == "Condition":
                parsed.conditions.append(normalize_condition(FhirCondition.model_validate(raw)))
            elif resource_type == "Observation":
                parsed.observations.append(
                    normalize_observation(FhirObservation.model_validate(raw))
                )
            else:
                parsed.skipped_types[resource_type] += 1
        except ValidationError as exc:
            first_err = exc.errors()[0]["msg"] if exc.errors() else str(exc)
            parsed.errors.append(f"entry[{idx}] ({resource_type}): {first_err}")

    return parsed


def ingest_bundle(bundle: FhirBundle, store: ClinicalStore) -> IngestResponse:
    """Validate, normalize, and idempotently store supported FHIR R4 resources from a Bundle."""
    parsed = parse_bundle_resources(bundle)
    created_count = 0
    updated_count = 0
    resource_counts: Counter[str] = Counter()
    patient_ids: list[str] = []

    for patient in parsed.patients:
        if store.upsert_patient(patient):
            created_count += 1
        else:
            updated_count += 1
        resource_counts["Patient"] += 1
        patient_ids.append(patient.patient_id)

    for encounter in parsed.encounters:
        if store.upsert_encounter(encounter):
            created_count += 1
        else:
            updated_count += 1
        resource_counts["Encounter"] += 1

    for condition in parsed.conditions:
        if store.upsert_condition(condition):
            created_count += 1
        else:
            updated_count += 1
        resource_counts["Condition"] += 1

    for observation in parsed.observations:
        if store.upsert_observation(observation):
            created_count += 1
        else:
            updated_count += 1
        resource_counts["Observation"] += 1

    processed_count = sum(resource_counts.values())
    skipped_count = sum(parsed.skipped_types.values())

    return IngestResponse(
        processed_count=processed_count,
        created_count=created_count,
        updated_count=updated_count,
        skipped_count=skipped_count,
        error_count=len(parsed.errors),
        resource_counts=dict(resource_counts),
        skipped_resource_types=dict(parsed.skipped_types),
        patient_ids=patient_ids,
        errors=parsed.errors,
    )
