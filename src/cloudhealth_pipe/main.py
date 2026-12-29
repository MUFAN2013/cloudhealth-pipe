"""FastAPI application entrypoint for synthetic FHIR R4 ingestion."""

from fastapi import FastAPI, HTTPException, status

from cloudhealth_pipe.models.fhir import (
    FhirBundle,
    IngestResponse,
    NormalizedPatient,
    PatientClinicalSummary,
    PipelineStats,
)
from cloudhealth_pipe.services.normalizer import ClinicalStore, ingest_bundle

app = FastAPI(
    title="CloudHealth Pipe",
    description="Event-driven synthetic FHIR R4 ingestion and analytics API (zero PHI).",
    version="0.2.0",
)

store = ClinicalStore()


@app.get("/health", tags=["system"])
def health_check() -> dict[str, str]:
    """Liveness probe for container orchestrators and CI smoke tests."""
    return {"status": "ok"}


@app.get("/v1/stats", response_model=PipelineStats, tags=["system"])
def get_pipeline_stats() -> PipelineStats:
    """Return aggregate counts across all ingested clinical resources."""
    return store.get_stats()


@app.post(
    "/v1/ingest/fhir",
    response_model=IngestResponse,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["ingestion"],
)
def ingest_fhir_bundle(bundle: FhirBundle) -> IngestResponse:
    """Validate, normalize, and idempotently store supported FHIR R4 resources."""
    return ingest_bundle(bundle, store)


@app.get(
    "/v1/patients/{patient_id}",
    response_model=NormalizedPatient,
    tags=["patients"],
)
def get_patient(patient_id: str) -> NormalizedPatient:
    """Fetch normalized patient demographics by canonical patient ID."""
    record = store.get_patient(patient_id)
    if record is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Patient '{patient_id}' not found.",
        )
    return record


@app.get(
    "/v1/patients/{patient_id}/summary",
    response_model=PatientClinicalSummary,
    tags=["patients"],
)
def get_patient_summary(patient_id: str) -> PatientClinicalSummary:
    """Fetch longitudinal clinical summary (demographics, encounters, conditions, observations)."""
    summary = store.get_patient_summary(patient_id)
    if summary is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Patient '{patient_id}' not found.",
        )
    return summary
