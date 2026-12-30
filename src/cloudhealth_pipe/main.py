"""FastAPI application entrypoint for synthetic FHIR R4 ingestion and analytics."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Header, HTTPException, Query, Response, status
from sqlalchemy.ext.asyncio import AsyncEngine

from cloudhealth_pipe.config import Settings, get_settings
from cloudhealth_pipe.db.base import create_engine_and_sessionmaker
from cloudhealth_pipe.db.repository import (
    ClinicalRepository,
    InMemoryClinicalRepository,
    PostgresClinicalRepository,
)
from cloudhealth_pipe.models.fhir import (
    FhirBundle,
    IngestionRunSummary,
    IngestResponse,
    NormalizedPatient,
    PatientClinicalSummary,
    PatientListResponse,
    PipelineStats,
)
from cloudhealth_pipe.services.cache import (
    CacheService,
    NullCacheService,
    RedisCacheService,
)
from cloudhealth_pipe.services.normalizer import ClinicalStore


def create_app(
    *,
    settings: Settings | None = None,
    repository: ClinicalRepository | None = None,
    cache: CacheService | None = None,
) -> FastAPI:
    """Create a configured CloudHealth Pipe FastAPI application instance."""
    runtime_settings = settings or get_settings()
    engine: AsyncEngine | None = None

    if repository is not None:
        repo = repository
    elif runtime_settings.storage_backend == "postgres":
        engine, session_factory = create_engine_and_sessionmaker(runtime_settings.database_url)
        repo = PostgresClinicalRepository(session_factory)
    else:
        repo = InMemoryClinicalRepository()

    if cache is not None:
        cache_service: CacheService = cache
    elif runtime_settings.redis_url:
        cache_service = RedisCacheService(
            runtime_settings.redis_url,
            stats_ttl_seconds=runtime_settings.cache_ttl_stats_seconds,
            summary_ttl_seconds=runtime_settings.cache_ttl_summary_seconds,
        )
    else:
        cache_service = NullCacheService()

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        yield
        await cache_service.close()
        if engine is not None:
            await engine.dispose()

    application = FastAPI(
        title="CloudHealth Pipe",
        description="Event-driven synthetic FHIR R4 ingestion and analytics API (zero PHI).",
        version="0.3.0",
        lifespan=lifespan,
    )
    application.state.repository = repo
    application.state.cache = cache_service

    @application.get("/health", tags=["system"])
    async def health_check() -> dict[str, str]:
        """Liveness probe for container orchestrators and CI smoke tests."""
        return {"status": "ok"}

    @application.get("/health/ready", tags=["system"])
    async def readiness_check(response: Response) -> dict[str, str | bool]:
        """Readiness probe checking database and optional Redis connectivity."""
        db_ok = await repo.ping()
        cache_ok = await cache_service.ping() if cache_service.enabled else True
        if not db_ok:
            response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return {
            "status": "ready" if db_ok else "degraded",
            "storage_backend": repo.backend_name,
            "database_ok": db_ok,
            "cache_enabled": cache_service.enabled,
            "cache_ok": cache_ok,
        }

    @application.get("/v1/stats", response_model=PipelineStats, tags=["system"])
    async def get_pipeline_stats(response: Response) -> PipelineStats:
        """Return aggregate counts across all ingested clinical resources."""
        if cache_service.enabled:
            cached = await cache_service.get_stats()
            if cached is not None:
                response.headers["X-Cache"] = "HIT"
                return cached
            stats = await repo.get_stats()
            await cache_service.set_stats(stats)
            response.headers["X-Cache"] = "MISS"
            return stats

        response.headers["X-Cache"] = "BYPASS"
        return await repo.get_stats()

    @application.post(
        "/v1/ingest/fhir",
        response_model=IngestResponse,
        status_code=status.HTTP_202_ACCEPTED,
        tags=["ingestion"],
    )
    async def ingest_fhir_bundle(
        bundle: FhirBundle,
        source_partner_id: str = Header(default="synthea", alias="X-Source-Partner"),
    ) -> IngestResponse:
        """Validate, normalize, and idempotently store supported FHIR R4 resources."""
        result = await repo.ingest_bundle(bundle, source_partner_id=source_partner_id)
        if cache_service.enabled:
            await cache_service.invalidate_after_ingest(result.patient_ids)
        return result

    @application.get(
        "/v1/patients",
        response_model=PatientListResponse,
        tags=["patients"],
    )
    async def list_patients(
        search: str | None = Query(default=None, description="Match name, MRN, or patient_id"),
        state: str | None = Query(default=None, description="Filter by two-letter state code"),
        limit: int = Query(default=20, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
    ) -> PatientListResponse:
        """Search and paginate normalized patient records."""
        return await repo.list_patients(
            search=search,
            state=state,
            limit=limit,
            offset=offset,
        )

    @application.get(
        "/v1/patients/{patient_id}",
        response_model=NormalizedPatient,
        tags=["patients"],
    )
    async def get_patient(
        patient_id: str,
        actor_id: str = Header(default="anonymous", alias="X-Actor-Id"),
    ) -> NormalizedPatient:
        """Fetch normalized patient demographics by canonical patient ID."""
        record = await repo.get_patient(patient_id)
        if record is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Patient '{patient_id}' not found.",
            )
        await repo.record_audit_event(
            event_type="patient_access",
            action="read_patient",
            resource_type="Patient",
            resource_id=patient_id,
            actor_id=actor_id,
        )
        return record

    @application.get(
        "/v1/patients/{patient_id}/summary",
        response_model=PatientClinicalSummary,
        tags=["patients"],
    )
    async def get_patient_summary(
        patient_id: str,
        response: Response,
        actor_id: str = Header(default="anonymous", alias="X-Actor-Id"),
    ) -> PatientClinicalSummary:
        """Fetch longitudinal clinical summary with Redis read-through caching."""
        if cache_service.enabled:
            cached = await cache_service.get_patient_summary(patient_id)
            if cached is not None:
                response.headers["X-Cache"] = "HIT"
                await repo.record_audit_event(
                    event_type="patient_access",
                    action="read_patient_summary",
                    resource_type="PatientSummary",
                    resource_id=patient_id,
                    actor_id=actor_id,
                    metadata={"cache": "HIT"},
                )
                return cached

        summary = await repo.get_patient_summary(patient_id)
        if summary is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Patient '{patient_id}' not found.",
            )

        if cache_service.enabled:
            await cache_service.set_patient_summary(patient_id, summary)
            response.headers["X-Cache"] = "MISS"
        else:
            response.headers["X-Cache"] = "BYPASS"

        await repo.record_audit_event(
            event_type="patient_access",
            action="read_patient_summary",
            resource_type="PatientSummary",
            resource_id=patient_id,
            actor_id=actor_id,
            metadata={"cache": response.headers["X-Cache"]},
        )
        return summary

    @application.get(
        "/v1/audit/runs",
        response_model=list[IngestionRunSummary],
        tags=["audit"],
    )
    async def list_ingestion_runs(
        limit: int = Query(default=20, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
    ) -> list[IngestionRunSummary]:
        """Return recent bundle ingestion provenance records."""
        return await repo.list_ingestion_runs(limit=limit, offset=offset)

    return application


store = ClinicalStore()
default_repository = InMemoryClinicalRepository(store=store)
app = create_app()
