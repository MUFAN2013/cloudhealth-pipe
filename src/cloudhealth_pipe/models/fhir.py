"""FHIR R4 input schemas and internal normalized clinical domain models."""

from datetime import date, datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class FhirCoding(BaseModel):
    """Minimal FHIR R4 Coding representation."""

    model_config = ConfigDict(extra="ignore")

    system: str | None = None
    code: str | None = None
    display: str | None = None


class FhirCodeableConcept(BaseModel):
    """Minimal FHIR R4 CodeableConcept representation."""

    model_config = ConfigDict(extra="ignore")

    coding: list[FhirCoding] = Field(default_factory=list)
    text: str | None = None


class FhirReference(BaseModel):
    """Minimal FHIR R4 Reference (supports urn:uuid:... and Resource/id formats)."""

    model_config = ConfigDict(extra="ignore")

    reference: str | None = None
    display: str | None = None


class FhirPeriod(BaseModel):
    """Minimal FHIR R4 Period with ISO start/end timestamps."""

    model_config = ConfigDict(extra="ignore")

    start: datetime | None = None
    end: datetime | None = None


class FhirQuantity(BaseModel):
    """Minimal FHIR R4 Quantity representation for Observation values."""

    model_config = ConfigDict(extra="ignore")

    value: float | None = None
    unit: str | None = None
    system: str | None = None
    code: str | None = None


class FhirIdentifier(BaseModel):
    """Minimal FHIR R4 Identifier representation."""

    model_config = ConfigDict(extra="ignore")

    system: str | None = None
    value: str | None = None
    type: FhirCodeableConcept | None = None


class FhirHumanName(BaseModel):
    """Minimal FHIR R4 HumanName representation."""

    model_config = ConfigDict(extra="ignore")

    use: str | None = None
    family: str | None = None
    given: list[str] = Field(default_factory=list)


class FhirAddress(BaseModel):
    """Minimal FHIR R4 Address representation."""

    model_config = ConfigDict(extra="ignore")

    city: str | None = None
    state: str | None = None
    postal_code: str | None = Field(default=None, alias="postalCode")
    country: str | None = None


class FhirPatient(BaseModel):
    """Strict Pydantic v2 schema for inbound FHIR R4 Patient resources."""

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    resource_type: Literal["Patient"] = Field(alias="resourceType")
    id: str = Field(min_length=1)
    active: bool = True
    identifier: list[FhirIdentifier] = Field(default_factory=list)
    name: list[FhirHumanName] = Field(default_factory=list)
    gender: Literal["male", "female", "other", "unknown"] = "unknown"
    birth_date: date | None = Field(default=None, alias="birthDate")
    deceased_date_time: datetime | None = Field(default=None, alias="deceasedDateTime")
    address: list[FhirAddress] = Field(default_factory=list)


class FhirEncounter(BaseModel):
    """Strict Pydantic v2 schema for inbound FHIR R4 Encounter resources."""

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    resource_type: Literal["Encounter"] = Field(alias="resourceType")
    id: str = Field(min_length=1)
    status: str = "unknown"
    encounter_class: FhirCoding | None = Field(default=None, alias="class")
    type: list[FhirCodeableConcept] = Field(default_factory=list)
    subject: FhirReference | None = None
    period: FhirPeriod | None = None
    service_provider: FhirReference | None = Field(default=None, alias="serviceProvider")


class FhirCondition(BaseModel):
    """Strict Pydantic v2 schema for inbound FHIR R4 Condition resources."""

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    resource_type: Literal["Condition"] = Field(alias="resourceType")
    id: str = Field(min_length=1)
    clinical_status: FhirCodeableConcept | None = Field(default=None, alias="clinicalStatus")
    verification_status: FhirCodeableConcept | None = Field(
        default=None, alias="verificationStatus"
    )
    code: FhirCodeableConcept | None = None
    subject: FhirReference | None = None
    encounter: FhirReference | None = None
    onset_date_time: datetime | None = Field(default=None, alias="onsetDateTime")
    abatement_date_time: datetime | None = Field(default=None, alias="abatementDateTime")
    recorded_date: datetime | None = Field(default=None, alias="recordedDate")


class FhirObservationComponent(BaseModel):
    """Component entry inside multi-part FHIR Observations (e.g., Blood Pressure)."""

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    code: FhirCodeableConcept | None = None
    value_quantity: FhirQuantity | None = Field(default=None, alias="valueQuantity")
    value_codeable_concept: FhirCodeableConcept | None = Field(
        default=None, alias="valueCodeableConcept"
    )
    value_string: str | None = Field(default=None, alias="valueString")


class FhirObservation(BaseModel):
    """Strict Pydantic v2 schema for inbound FHIR R4 Observation resources."""

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    resource_type: Literal["Observation"] = Field(alias="resourceType")
    id: str = Field(min_length=1)
    status: str = "unknown"
    category: list[FhirCodeableConcept] = Field(default_factory=list)
    code: FhirCodeableConcept | None = None
    subject: FhirReference | None = None
    encounter: FhirReference | None = None
    effective_date_time: datetime | None = Field(default=None, alias="effectiveDateTime")
    value_quantity: FhirQuantity | None = Field(default=None, alias="valueQuantity")
    value_codeable_concept: FhirCodeableConcept | None = Field(
        default=None, alias="valueCodeableConcept"
    )
    value_string: str | None = Field(default=None, alias="valueString")
    component: list[FhirObservationComponent] = Field(default_factory=list)


class FhirBundleEntry(BaseModel):
    """Single entry inside a FHIR R4 Bundle (accepts any resourceType for routing)."""

    model_config = ConfigDict(extra="ignore")

    full_url: str | None = Field(default=None, alias="fullUrl")
    resource: dict[str, Any] | None = None


class FhirBundle(BaseModel):
    """Strict Pydantic v2 schema for inbound FHIR R4 Bundle payloads."""

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    resource_type: Literal["Bundle"] = Field(alias="resourceType")
    id: str | None = None
    type: str = "collection"
    entry: list[FhirBundleEntry] = Field(default_factory=list)


class NormalizedPatient(BaseModel):
    """Canonical internal representation of a Patient."""

    patient_id: str
    site_id: str = "default-site"
    mrn: str | None = None
    first_name: str | None = None
    last_name: str | None = None
    gender: str
    birth_date: date | None = None
    deceased: bool = False
    city: str | None = None
    state: str | None = None
    postal_code: str | None = None
    active: bool = True


class NormalizedEncounter(BaseModel):
    """Canonical internal representation of an Encounter."""

    encounter_id: str
    patient_id: str | None = None
    status: str
    encounter_class: str | None = None
    type_code: str | None = None
    type_display: str | None = None
    start_time: datetime | None = None
    end_time: datetime | None = None
    provider_name: str | None = None


class NormalizedCondition(BaseModel):
    """Canonical internal representation of a Condition / Diagnosis."""

    condition_id: str
    patient_id: str | None = None
    encounter_id: str | None = None
    clinical_status: str | None = None
    verification_status: str | None = None
    code_system: str | None = None
    code: str | None = None
    display: str | None = None
    onset_time: datetime | None = None
    abatement_time: datetime | None = None
    recorded_date: datetime | None = None


class NormalizedObservation(BaseModel):
    """Canonical internal representation of an Observation (vitals, labs, surveys)."""

    observation_id: str
    patient_id: str | None = None
    encounter_id: str | None = None
    status: str
    category: str | None = None
    code_system: str | None = None
    code: str | None = None
    display: str | None = None
    effective_time: datetime | None = None
    value_numeric: float | None = None
    value_unit: str | None = None
    value_text: str | None = None


class PatientClinicalSummary(BaseModel):
    """Longitudinal patient record combining demographics and linked clinical data."""

    patient: NormalizedPatient
    encounter_count: int
    condition_count: int
    observation_count: int
    encounters: list[NormalizedEncounter]
    conditions: list[NormalizedCondition]
    observations: list[NormalizedObservation]


class PipelineStats(BaseModel):
    """Aggregate counts across all ingested clinical resources."""

    patients: int
    encounters: int
    conditions: int
    observations: int
    total_resources: int


class PatientListResponse(BaseModel):
    """Paginated patient search response."""

    items: list[NormalizedPatient]
    total: int
    limit: int
    offset: int
    has_more: bool


class IngestionRunSummary(BaseModel):
    """Immutable provenance summary for a recorded FHIR bundle ingestion run."""

    run_id: str
    bundle_id: str | None = None
    site_id: str = "default-site"
    source_partner_id: str
    payload_sha256: str
    schema_version: str
    status: str
    processed_count: int
    created_count: int
    updated_count: int
    skipped_count: int
    error_count: int
    started_at: datetime
    completed_at: datetime


class EnqueueResponse(BaseModel):
    """Response returned when a FHIR payload is accepted onto the async ingestion queue."""

    status: Literal["queued"] = "queued"
    job_id: str
    stream_id: str
    site_id: str
    source_partner_id: str
    payload_sha256: str


class IngestionJobSummary(BaseModel):
    """Status snapshot for an asynchronous FHIR ingestion job."""

    job_id: str
    site_id: str
    source_partner_id: str
    payload_sha256: str
    status: str
    attempt_count: int
    run_id: str | None = None
    dlq_id: str | None = None
    last_error: str | None = None
    created_at: datetime
    updated_at: datetime


class DeadLetterItem(BaseModel):
    """Inspectable Dead-Letter Queue (DLQ) entry for poison-pill payloads."""

    dlq_id: str
    job_id: str
    site_id: str
    source_partner_id: str
    payload_sha256: str
    raw_payload: dict[str, Any]
    error_message: str
    attempt_count: int
    status: str
    replayed_run_id: str | None = None
    created_at: datetime
    replayed_at: datetime | None = None


class DeadLetterListResponse(BaseModel):
    """Paginated Dead-Letter Queue listing."""

    items: list[DeadLetterItem]
    total: int
    limit: int
    offset: int


class IngestResponse(BaseModel):
    """Summary returned after ingesting a FHIR R4 Bundle."""

    status: Literal["accepted"] = "accepted"
    run_id: str | None = None
    payload_sha256: str | None = None
    processed_count: int
    created_count: int
    updated_count: int
    skipped_count: int = 0
    error_count: int = 0
    resource_counts: dict[str, int] = Field(default_factory=dict)
    skipped_resource_types: dict[str, int] = Field(default_factory=dict)
    patient_ids: list[str] = Field(default_factory=list)
    errors: list[str] = Field(default_factory=list)


class DeadLetterReplayResponse(BaseModel):
    """Result returned after replaying a Dead-Letter Queue message."""

    dlq_id: str
    status: Literal["replayed", "failed"]
    run_id: str | None = None
    error_message: str | None = None
    ingest_result: IngestResponse | None = None
