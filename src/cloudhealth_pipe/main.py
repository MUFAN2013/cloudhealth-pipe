"""FastAPI application entrypoint for synthetic FHIR R4 ingestion, queueing, and RBAC."""

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Annotated, Any
from uuid import uuid4

from fastapi import Body, Depends, FastAPI, Header, HTTPException, Query, Request, Response, status
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import AsyncEngine

from cloudhealth_pipe.config import Settings, get_settings
from cloudhealth_pipe.db.base import create_engine_and_sessionmaker
from cloudhealth_pipe.db.repository import (
    ClinicalRepository,
    InMemoryClinicalRepository,
    PostgresClinicalRepository,
    compute_raw_payload_sha256,
)
from cloudhealth_pipe.models.fhir import (
    DeadLetterListResponse,
    DeadLetterReplayResponse,
    EnqueueResponse,
    FhirBundle,
    IngestionJobSummary,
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
from cloudhealth_pipe.services.queue import (
    IngestionQueue,
    InMemoryIngestionQueue,
    QueuedIngestMessage,
    RedisStreamIngestionQueue,
)
from cloudhealth_pipe.services.security import (
    AuthContext,
    InMemoryRateLimiter,
    NullRateLimiter,
    RateLimiter,
    RedisRateLimiter,
    SecurityManager,
)
from cloudhealth_pipe.workers.ingest_worker import PoisonPillError, validate_bundle_payload


def create_app(
    *,
    settings: Settings | None = None,
    repository: ClinicalRepository | None = None,
    cache: CacheService | None = None,
    queue: IngestionQueue | None = None,
    rate_limiter: RateLimiter | None = None,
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

    if queue is not None:
        ingest_queue: IngestionQueue = queue
    elif runtime_settings.redis_url:
        ingest_queue = RedisStreamIngestionQueue(
            runtime_settings.redis_url,
            stream_key=runtime_settings.ingest_stream_key,
            consumer_group=runtime_settings.ingest_consumer_group,
        )
    else:
        ingest_queue = InMemoryIngestionQueue()

    if rate_limiter is not None:
        limiter: RateLimiter = rate_limiter
    elif runtime_settings.rate_limit_enabled:
        if runtime_settings.redis_url:
            limiter = RedisRateLimiter(
                runtime_settings.redis_url,
                requests_per_minute=runtime_settings.rate_limit_requests_per_minute,
            )
        else:
            limiter = InMemoryRateLimiter(
                requests_per_minute=runtime_settings.rate_limit_requests_per_minute,
            )
    else:
        limiter = NullRateLimiter()

    security = SecurityManager(
        auth_enabled=runtime_settings.auth_enabled,
        jwt_secret_key=runtime_settings.jwt_secret_key,
        jwt_algorithm=runtime_settings.jwt_algorithm,
        api_keys_config=runtime_settings.api_keys_config,
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        yield
        await cache_service.close()
        await ingest_queue.close()
        await limiter.close()
        if engine is not None:
            await engine.dispose()

    application = FastAPI(
        title="CloudHealth Pipe",
        description="Event-driven synthetic FHIR R4 ingestion and analytics API (zero PHI).",
        version="0.4.0",
        lifespan=lifespan,
    )
    application.state.repository = repo
    application.state.cache = cache_service
    application.state.queue = ingest_queue
    application.state.security = security
    application.state.rate_limiter = limiter

    @application.middleware("http")
    async def security_and_rate_limit_middleware(
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        rate_headers: dict[str, str] = {}
        if limiter.enabled and request.url.path.startswith("/v1/"):
            caller_key = (
                request.headers.get("X-API-Key")
                or request.headers.get("Authorization")
                or (request.client.host if request.client else "unknown")
            )
            rl = await limiter.check(caller_key)
            rate_headers["X-RateLimit-Limit"] = str(rl.limit)
            rate_headers["X-RateLimit-Remaining"] = str(rl.remaining)
            if not rl.allowed:
                return JSONResponse(
                    status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                    content={"detail": "Rate limit exceeded. Retry later."},
                    headers={
                        **rate_headers,
                        "Retry-After": str(rl.retry_after_seconds),
                    },
                )

        response = await call_next(request)
        response.headers["X-API-Version"] = "v1"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["Referrer-Policy"] = "no-referrer"
        if request.url.path.startswith("/v1/"):
            response.headers["Cache-Control"] = "no-store"
        for header_name, header_val in rate_headers.items():
            response.headers[header_name] = header_val
        return response

    async def get_auth_context(
        authorization: str | None = Header(default=None, alias="Authorization"),
        api_key: str | None = Header(default=None, alias="X-API-Key"),
        actor_header: str | None = Header(default=None, alias="X-Actor-Id"),
    ) -> AuthContext:
        return security.authenticate(
            authorization=authorization,
            api_key=api_key,
            fallback_actor=actor_header,
        )

    AuthDep = Annotated[AuthContext, Depends(get_auth_context)]

    async def _deny(
        *,
        auth: AuthContext,
        action: str,
        resource_type: str,
        resource_id: str | None,
        reason: str,
    ) -> None:
        await repo.record_audit_event(
            event_type="access_denied",
            action=action,
            resource_type=resource_type,
            resource_id=resource_id,
            actor_id=auth.actor_id,
            outcome="denied",
            metadata={"role": auth.role, "reason": reason},
        )
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=reason)

    async def _require_roles(
        auth: AuthContext,
        roles: tuple[str, ...],
        *,
        action: str,
        resource_type: str,
        resource_id: str | None = None,
    ) -> None:
        if not auth.has_role(*roles):
            await _deny(
                auth=auth,
                action=action,
                resource_type=resource_type,
                resource_id=resource_id,
                reason=f"Role '{auth.role}' is not permitted to perform '{action}'.",
            )

    async def _require_site_and_purpose(
        auth: AuthContext,
        *,
        site_id: str,
        purpose: str,
        action: str,
        resource_type: str,
        resource_id: str | None = None,
    ) -> None:
        if not auth.can_use_for(purpose):
            await _deny(
                auth=auth,
                action=action,
                resource_type=resource_type,
                resource_id=resource_id,
                reason=f"Permitted use '{purpose}' is not authorized for this caller.",
            )
        if not auth.can_access_site(site_id):
            await _deny(
                auth=auth,
                action=action,
                resource_type=resource_type,
                resource_id=resource_id,
                reason=f"Caller is not authorized to access site '{site_id}'.",
            )

    @application.get("/health", tags=["system"])
    async def health_check() -> dict[str, str]:
        """Liveness probe for container orchestrators and CI smoke tests."""
        return {"status": "ok"}

    @application.get("/health/ready", tags=["system"])
    async def readiness_check(response: Response) -> dict[str, str | bool]:
        """Readiness probe checking database, queue, and optional Redis connectivity."""
        db_ok = await repo.ping()
        cache_ok = await cache_service.ping() if cache_service.enabled else True
        queue_ok = await ingest_queue.ping()
        if not db_ok:
            response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return {
            "status": "ready" if db_ok else "degraded",
            "storage_backend": repo.backend_name,
            "database_ok": db_ok,
            "cache_enabled": cache_service.enabled,
            "cache_ok": cache_ok,
            "queue_backend": ingest_queue.backend_name,
            "queue_ok": queue_ok,
            "auth_enabled": security.auth_enabled,
        }

    @application.get("/v1/stats", response_model=PipelineStats, tags=["system"])
    async def get_pipeline_stats(
        response: Response,
        auth: AuthDep,
    ) -> PipelineStats:
        """Return aggregate counts scoped to the caller's authorized sites."""
        scope = auth.cache_scope_key()
        if cache_service.enabled:
            cached = await cache_service.get_stats(scope=scope)
            if cached is not None:
                response.headers["X-Cache"] = "HIT"
                return cached
            stats = await repo.get_stats(allowed_sites=auth.allowed_sites)
            await cache_service.set_stats(stats, scope=scope)
            response.headers["X-Cache"] = "MISS"
            return stats

        response.headers["X-Cache"] = "BYPASS"
        return await repo.get_stats(allowed_sites=auth.allowed_sites)

    @application.post(
        "/v1/ingest/fhir",
        response_model=IngestResponse,
        status_code=status.HTTP_202_ACCEPTED,
        tags=["ingestion"],
    )
    async def ingest_fhir_bundle(
        bundle: FhirBundle,
        auth: AuthDep,
        source_partner_id: str = Header(default="synthea", alias="X-Source-Partner"),
        requested_site: str | None = Header(default=None, alias="X-Site-Id"),
    ) -> IngestResponse:
        """Validate, normalize, and idempotently store supported FHIR R4 resources."""
        await _require_roles(
            auth,
            ("admin", "ingestor"),
            action="ingest_fhir_bundle",
            resource_type="Bundle",
            resource_id=bundle.id,
        )
        site_id = auth.resolve_ingest_site(requested_site)
        if not auth.can_access_site(site_id):
            await _deny(
                auth=auth,
                action="ingest_fhir_bundle",
                resource_type="Bundle",
                resource_id=bundle.id,
                reason=f"Caller is not authorized to ingest data for site '{site_id}'.",
            )

        result = await repo.ingest_bundle(
            bundle,
            site_id=site_id,
            source_partner_id=source_partner_id,
        )
        if cache_service.enabled:
            await cache_service.invalidate_after_ingest(result.patient_ids, site_id=site_id)
        return result

    @application.post(
        "/v1/ingest/fhir/async",
        response_model=EnqueueResponse,
        status_code=status.HTTP_202_ACCEPTED,
        tags=["ingestion"],
    )
    async def enqueue_fhir_bundle(
        raw_payload: Annotated[dict[str, Any], Body(...)],
        auth: AuthDep,
        source_partner_id: str = Header(default="synthea", alias="X-Source-Partner"),
        requested_site: str | None = Header(default=None, alias="X-Site-Id"),
    ) -> EnqueueResponse:
        """Enqueue a raw FHIR payload onto the async worker stream for decoupled ingestion."""
        await _require_roles(
            auth,
            ("admin", "ingestor"),
            action="enqueue_fhir_bundle",
            resource_type="Bundle",
        )
        site_id = auth.resolve_ingest_site(requested_site)
        if not auth.can_access_site(site_id):
            await _deny(
                auth=auth,
                action="enqueue_fhir_bundle",
                resource_type="Bundle",
                resource_id=None,
                reason=f"Caller is not authorized to ingest data for site '{site_id}'.",
            )

        job_id = str(uuid4())
        digest = compute_raw_payload_sha256(raw_payload)
        await repo.create_ingestion_job(
            job_id=job_id,
            site_id=site_id,
            source_partner_id=source_partner_id,
            payload_sha256=digest,
        )
        stream_id = await ingest_queue.enqueue(
            QueuedIngestMessage(
                job_id=job_id,
                site_id=site_id,
                source_partner_id=source_partner_id,
                payload_sha256=digest,
                raw_payload=raw_payload,
            )
        )
        return EnqueueResponse(
            job_id=job_id,
            stream_id=stream_id,
            site_id=site_id,
            source_partner_id=source_partner_id,
            payload_sha256=digest,
        )

    @application.get(
        "/v1/ingest/jobs/{job_id}",
        response_model=IngestionJobSummary,
        tags=["ingestion"],
    )
    async def get_ingestion_job(
        job_id: str,
        auth: AuthDep,
    ) -> IngestionJobSummary:
        """Fetch status and retry/DLQ metadata for an asynchronous ingestion job."""
        job = await repo.get_ingestion_job(job_id)
        if job is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Ingestion job '{job_id}' not found.",
            )
        if not auth.can_access_site(job.site_id):
            await _deny(
                auth=auth,
                action="read_ingestion_job",
                resource_type="IngestionJob",
                resource_id=job_id,
                reason=f"Caller is not authorized to access site '{job.site_id}'.",
            )
        return job

    @application.get(
        "/v1/patients",
        response_model=PatientListResponse,
        tags=["patients"],
    )
    async def list_patients(
        auth: AuthDep,
        search: str | None = Query(default=None, description="Match name, MRN, or patient_id"),
        state: str | None = Query(default=None, description="Filter by two-letter state code"),
        limit: int = Query(default=20, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
        purpose: str = Header(default="treatment", alias="X-Permitted-Use"),
    ) -> PatientListResponse:
        """Search and paginate normalized patient records scoped to authorized sites."""
        if not auth.can_use_for(purpose):
            await _deny(
                auth=auth,
                action="list_patients",
                resource_type="Patient",
                resource_id=None,
                reason=f"Permitted use '{purpose}' is not authorized for this caller.",
            )
        return await repo.list_patients(
            search=search,
            state=state,
            allowed_sites=auth.allowed_sites,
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
        auth: AuthDep,
        purpose: str = Header(default="treatment", alias="X-Permitted-Use"),
    ) -> NormalizedPatient:
        """Fetch normalized patient demographics enforcing site and permitted-use RBAC."""
        record = await repo.get_patient(patient_id)
        if record is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Patient '{patient_id}' not found.",
            )
        await _require_site_and_purpose(
            auth,
            site_id=record.site_id,
            purpose=purpose,
            action="read_patient",
            resource_type="Patient",
            resource_id=patient_id,
        )
        await repo.record_audit_event(
            event_type="patient_access",
            action="read_patient",
            resource_type="Patient",
            resource_id=patient_id,
            actor_id=auth.actor_id,
            metadata={"site_id": record.site_id, "permitted_use": purpose},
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
        auth: AuthDep,
        purpose: str = Header(default="treatment", alias="X-Permitted-Use"),
    ) -> PatientClinicalSummary:
        """Fetch longitudinal clinical summary with tenant-safe Redis read-through caching."""
        if cache_service.enabled:
            cached = await cache_service.get_patient_summary(patient_id)
            if cached is not None:
                await _require_site_and_purpose(
                    auth,
                    site_id=cached.patient.site_id,
                    purpose=purpose,
                    action="read_patient_summary",
                    resource_type="PatientSummary",
                    resource_id=patient_id,
                )
                response.headers["X-Cache"] = "HIT"
                await repo.record_audit_event(
                    event_type="patient_access",
                    action="read_patient_summary",
                    resource_type="PatientSummary",
                    resource_id=patient_id,
                    actor_id=auth.actor_id,
                    metadata={
                        "site_id": cached.patient.site_id,
                        "permitted_use": purpose,
                        "cache": "HIT",
                    },
                )
                return cached

        summary = await repo.get_patient_summary(patient_id)
        if summary is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Patient '{patient_id}' not found.",
            )

        await _require_site_and_purpose(
            auth,
            site_id=summary.patient.site_id,
            purpose=purpose,
            action="read_patient_summary",
            resource_type="PatientSummary",
            resource_id=patient_id,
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
            actor_id=auth.actor_id,
            metadata={
                "site_id": summary.patient.site_id,
                "permitted_use": purpose,
                "cache": response.headers["X-Cache"],
            },
        )
        return summary

    @application.get(
        "/v1/audit/runs",
        response_model=list[IngestionRunSummary],
        tags=["audit"],
    )
    async def list_ingestion_runs(
        auth: AuthDep,
        limit: int = Query(default=20, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
    ) -> list[IngestionRunSummary]:
        """Return recent bundle ingestion provenance records (admin only)."""
        await _require_roles(
            auth,
            ("admin",),
            action="list_ingestion_runs",
            resource_type="IngestionRun",
        )
        return await repo.list_ingestion_runs(limit=limit, offset=offset)

    @application.get(
        "/v1/admin/dlq",
        response_model=DeadLetterListResponse,
        tags=["admin"],
    )
    async def list_dead_letter_messages(
        auth: AuthDep,
        status_filter: str | None = Query(
            default=None, alias="status", description="Filter by pending or replayed"
        ),
        limit: int = Query(default=20, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
    ) -> DeadLetterListResponse:
        """Inspect poison-pill or retry-exhausted payloads in the Dead-Letter Queue (admin only)."""
        await _require_roles(
            auth,
            ("admin",),
            action="list_dlq",
            resource_type="DeadLetterMessage",
        )
        return await repo.list_dead_letters(
            status_filter=status_filter,
            limit=limit,
            offset=offset,
        )

    @application.post(
        "/v1/admin/dlq/{dlq_id}/replay",
        response_model=DeadLetterReplayResponse,
        tags=["admin"],
    )
    async def replay_dead_letter_message(
        dlq_id: str,
        auth: AuthDep,
        payload_override: Annotated[dict[str, Any] | None, Body()] = None,
    ) -> DeadLetterReplayResponse:
        """Replay a stored DLQ payload (optionally corrected) through ingestion (admin only)."""
        await _require_roles(
            auth,
            ("admin",),
            action="replay_dlq",
            resource_type="DeadLetterMessage",
            resource_id=dlq_id,
        )
        dlq_item = await repo.get_dead_letter(dlq_id)
        if dlq_item is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Dead-letter message '{dlq_id}' not found.",
            )

        candidate_payload = (
            payload_override if payload_override is not None else dlq_item.raw_payload
        )
        try:
            bundle = validate_bundle_payload(candidate_payload)
            result = await repo.ingest_bundle(
                bundle,
                site_id=dlq_item.site_id,
                source_partner_id=dlq_item.source_partner_id,
                payload_sha256=compute_raw_payload_sha256(candidate_payload),
            )
            if result.processed_count == 0 and result.error_count > 0:
                raise PoisonPillError(
                    f"Replayed payload still failed validation: {'; '.join(result.errors[:3])}"
                )
        except PoisonPillError as exc:
            await repo.record_audit_event(
                event_type="dlq_replay",
                action="replay_dlq",
                resource_type="DeadLetterMessage",
                resource_id=dlq_id,
                actor_id=auth.actor_id,
                outcome="failed",
                metadata={"error": str(exc)},
            )
            return DeadLetterReplayResponse(
                dlq_id=dlq_id,
                status="failed",
                error_message=str(exc),
            )

        assert result.run_id is not None
        await repo.mark_dead_letter_replayed(dlq_id, run_id=result.run_id)
        await repo.update_ingestion_job(
            dlq_item.job_id,
            status="completed",
            attempt_count=dlq_item.attempt_count + 1,
            run_id=result.run_id,
            dlq_id=dlq_id,
            last_error=None,
        )
        if cache_service.enabled:
            await cache_service.invalidate_after_ingest(
                result.patient_ids, site_id=dlq_item.site_id
            )
        await repo.record_audit_event(
            event_type="dlq_replay",
            action="replay_dlq",
            resource_type="DeadLetterMessage",
            resource_id=dlq_id,
            actor_id=auth.actor_id,
            outcome="success",
            metadata={"run_id": result.run_id, "site_id": dlq_item.site_id},
        )
        return DeadLetterReplayResponse(
            dlq_id=dlq_id,
            status="replayed",
            run_id=result.run_id,
            ingest_result=result,
        )

    return application


store = ClinicalStore()
default_repository = InMemoryClinicalRepository(store=store)
app = create_app()
