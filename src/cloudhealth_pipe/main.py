"""FastAPI application entrypoint for synthetic FHIR R4 ingestion."""

from fastapi import FastAPI, HTTPException, status

from cloudhealth_pipe.models.fhir import FhirBundle, IngestResponse, NormalizedPatient
from cloudhealth_pipe.services.normalizer import PatientStore, normalize_patient

app = FastAPI(
    title="CloudHealth Pipe",
    description="Event-driven synthetic FHIR R4 ingestion and analytics API (zero PHI).",
    version="0.1.0",
)

store = PatientStore()


@app.get("/health", tags=["system"])
def health_check() -> dict[str, str]:
    """Liveness probe for container orchestrators and CI smoke tests."""
    return {"status": "ok"}


@app.post(
    "/v1/ingest/fhir",
    response_model=IngestResponse,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["ingestion"],
)
def ingest_fhir_bundle(bundle: FhirBundle) -> IngestResponse:
    """Validate, normalize, and idempotently store FHIR R4 Patient entries."""
    created_count = 0
    updated_count = 0
    patient_ids: list[str] = []

    for entry in bundle.entry:
        normalized = normalize_patient(entry.resource)
        if store.upsert(normalized):
            created_count += 1
        else:
            updated_count += 1
        patient_ids.append(normalized.patient_id)

    return IngestResponse(
        processed_count=len(patient_ids),
        created_count=created_count,
        updated_count=updated_count,
        patient_ids=patient_ids,
    )


@app.get(
    "/v1/patients/{patient_id}",
    response_model=NormalizedPatient,
    tags=["patients"],
)
def get_patient(patient_id: str) -> NormalizedPatient:
    """Fetch a normalized patient summary by canonical patient ID."""
    record = store.get(patient_id)
    if record is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Patient '{patient_id}' not found.",
        )
    return record
