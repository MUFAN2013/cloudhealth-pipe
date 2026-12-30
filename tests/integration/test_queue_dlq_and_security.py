"""Integration tests for Week 3 async queue, retries, DLQ replay, JWT/RBAC, and rate limiting."""

from typing import Any

from fastapi.testclient import TestClient

from cloudhealth_pipe.config import Settings
from cloudhealth_pipe.db.repository import InMemoryClinicalRepository
from cloudhealth_pipe.main import create_app
from cloudhealth_pipe.models.fhir import (
    FhirBundle,
    IngestResponse,
    PatientClinicalSummary,
    PipelineStats,
)
from cloudhealth_pipe.services.queue import InMemoryIngestionQueue
from cloudhealth_pipe.services.security import InMemoryRateLimiter, issue_access_token
from cloudhealth_pipe.workers.ingest_worker import IngestWorker

TEST_JWT_SECRET = "test-only-jwt-secret-key-at-least-32-bytes-long"


def _isolated_settings(*, auth_enabled: bool = False, api_keys_config: str = "") -> Settings:
    return Settings(
        storage_backend="memory",
        redis_url=None,
        auth_enabled=auth_enabled,
        jwt_secret_key=TEST_JWT_SECRET,
        api_keys_config=api_keys_config,
        rate_limit_enabled=False,
    )


class LocalFakeCache:
    """Isolated in-memory cache double for Week 3 worker and RBAC tests."""

    def __init__(self) -> None:
        self._stats: dict[str, PipelineStats] = {}
        self._summaries: dict[str, PatientClinicalSummary] = {}

    @property
    def enabled(self) -> bool:
        return True

    async def ping(self) -> bool:
        return True

    async def get_stats(self, scope: str = "all") -> PipelineStats | None:
        return self._stats.get(scope)

    async def set_stats(self, stats: PipelineStats, scope: str = "all") -> None:
        self._stats[scope] = stats

    async def get_patient_summary(self, patient_id: str) -> PatientClinicalSummary | None:
        return self._summaries.get(patient_id)

    async def set_patient_summary(
        self, patient_id: str, summary: PatientClinicalSummary
    ) -> None:
        self._summaries[patient_id] = summary

    async def invalidate_after_ingest(
        self, patient_ids: list[str], *, site_id: str | None = None
    ) -> None:
        self._stats.pop("all", None)
        if site_id:
            self._stats.pop(site_id, None)
        for pid in patient_ids:
            self._summaries.pop(pid, None)

    async def close(self) -> None:
        return None


def _sample_patient_bundle(patient_id: str, last_name: str) -> dict[str, Any]:
    return {
        "resourceType": "Bundle",
        "id": f"bundle-{patient_id}",
        "type": "transaction",
        "entry": [
            {
                "resource": {
                    "resourceType": "Patient",
                    "id": patient_id,
                    "identifier": [{"value": f"MRN-{patient_id}"}],
                    "name": [{"use": "official", "family": last_name, "given": ["Alex"]}],
                    "gender": "female",
                    "birthDate": "1988-04-12",
                    "address": [{"city": "Wauwatosa", "state": "WI"}],
                }
            }
        ],
    }


async def test_async_enqueue_worker_happy_path_and_job_tracking() -> None:
    repo = InMemoryClinicalRepository()
    queue = InMemoryIngestionQueue()
    cache = LocalFakeCache()
    app = create_app(settings=_isolated_settings(), repository=repo, queue=queue, cache=cache)
    worker = IngestWorker(repository=repo, queue=queue, cache=cache, backoff_base_seconds=0.0)

    with TestClient(app) as client:
        enqueue_res = client.post(
            "/v1/ingest/fhir/async",
            json=_sample_patient_bundle("async-pat-1", "Chen"),
            headers={"X-Site-Id": "site-alpha", "X-Source-Partner": "epic-feed"},
        )
        assert enqueue_res.status_code == 202
        enqueue_data = enqueue_res.json()
        assert enqueue_data["status"] == "queued"
        assert enqueue_data["site_id"] == "site-alpha"
        job_id = enqueue_data["job_id"]

        queued_job = client.get(f"/v1/ingest/jobs/{job_id}")
        assert queued_job.status_code == 200
        assert queued_job.json()["status"] == "queued"

        processed = await worker.run_once()
        assert processed == 1
        assert len(queue.acked_ids) == 1

        completed_job = client.get(f"/v1/ingest/jobs/{job_id}")
        assert completed_job.status_code == 200
        job_body = completed_job.json()
        assert job_body["status"] == "completed"
        assert job_body["attempt_count"] == 1
        assert job_body["run_id"] is not None

        patient_res = client.get("/v1/patients/async-pat-1")
        assert patient_res.status_code == 200
        assert patient_res.json()["site_id"] == "site-alpha"


async def test_poison_pill_routes_to_dlq_and_admin_replay_recovers() -> None:
    repo = InMemoryClinicalRepository()
    queue = InMemoryIngestionQueue()
    app = create_app(settings=_isolated_settings(), repository=repo, queue=queue)
    worker = IngestWorker(repository=repo, queue=queue, max_retries=3, backoff_base_seconds=0.0)

    with TestClient(app) as client:
        bad_res = client.post(
            "/v1/ingest/fhir/async",
            json={"resourceType": "NotABundle", "broken": True},
            headers={"X-Site-Id": "site-alpha"},
        )
        assert bad_res.status_code == 202
        job_id = bad_res.json()["job_id"]

        await worker.run_once()

        # Non-retryable poison pill stops after 1 attempt and routes straight to DLQ
        job_res = client.get(f"/v1/ingest/jobs/{job_id}")
        assert job_res.json()["status"] == "dlq"
        assert job_res.json()["attempt_count"] == 1
        dlq_id = job_res.json()["dlq_id"]
        assert dlq_id is not None

        dlq_list = client.get("/v1/admin/dlq", params={"status": "pending"})
        assert dlq_list.status_code == 200
        assert dlq_list.json()["total"] == 1
        assert dlq_list.json()["items"][0]["dlq_id"] == dlq_id

        # Replaying broken payload without fix returns status="failed" cleanly
        failed_replay = client.post(f"/v1/admin/dlq/{dlq_id}/replay")
        assert failed_replay.status_code == 200
        assert failed_replay.json()["status"] == "failed"

        # Replaying with corrected payload ingests cleanly and marks DLQ item replayed
        fixed_replay = client.post(
            f"/v1/admin/dlq/{dlq_id}/replay",
            json=_sample_patient_bundle("recovered-pat-1", "Patel"),
        )
        assert fixed_replay.status_code == 200
        replay_body = fixed_replay.json()
        assert replay_body["status"] == "replayed"
        assert replay_body["run_id"] is not None
        assert replay_body["ingest_result"]["created_count"] == 1

        assert client.get("/v1/patients/recovered-pat-1").status_code == 200
        assert client.get("/v1/admin/dlq", params={"status": "pending"}).json()["total"] == 0
        assert client.get(f"/v1/ingest/jobs/{job_id}").json()["status"] == "completed"


class FlakyRepository(InMemoryClinicalRepository):
    """Repository double that raises transient errors a configured number of times."""

    def __init__(self, failures_before_success: int) -> None:
        super().__init__()
        self._remaining_failures = failures_before_success

    async def ingest_bundle(
        self,
        bundle: FhirBundle,
        *,
        site_id: str = "default-site",
        source_partner_id: str = "synthea",
        payload_sha256: str | None = None,
    ) -> IngestResponse:
        if self._remaining_failures > 0:
            self._remaining_failures -= 1
            raise RuntimeError("Simulated transient DB connection drop")
        return await super().ingest_bundle(
            bundle,
            site_id=site_id,
            source_partner_id=source_partner_id,
            payload_sha256=payload_sha256,
        )


async def test_worker_retries_transient_errors_and_routes_exhausted_jobs_to_dlq() -> None:
    # Case 1: 2 transient failures, succeeds on 3rd attempt
    recovering_repo = FlakyRepository(failures_before_success=2)
    queue_1 = InMemoryIngestionQueue()
    app_1 = create_app(settings=_isolated_settings(), repository=recovering_repo, queue=queue_1)
    worker_1 = IngestWorker(
        repository=recovering_repo, queue=queue_1, max_retries=3, backoff_base_seconds=0.0
    )

    with TestClient(app_1) as client_1:
        job_id = client_1.post(
            "/v1/ingest/fhir/async", json=_sample_patient_bundle("retry-ok-1", "Kim")
        ).json()["job_id"]
        await worker_1.run_once()
        job = client_1.get(f"/v1/ingest/jobs/{job_id}").json()
        assert job["status"] == "completed"
        assert job["attempt_count"] == 3

    # Case 2: 5 transient failures exhaust max_retries=3 -> routed to DLQ
    exhausted_repo = FlakyRepository(failures_before_success=5)
    queue_2 = InMemoryIngestionQueue()
    app_2 = create_app(settings=_isolated_settings(), repository=exhausted_repo, queue=queue_2)
    worker_2 = IngestWorker(
        repository=exhausted_repo, queue=queue_2, max_retries=3, backoff_base_seconds=0.0
    )

    with TestClient(app_2) as client_2:
        job_id = client_2.post(
            "/v1/ingest/fhir/async", json=_sample_patient_bundle("retry-fail-1", "Lopez")
        ).json()["job_id"]
        await worker_2.run_once()
        job = client_2.get(f"/v1/ingest/jobs/{job_id}").json()
        assert job["status"] == "dlq"
        assert job["attempt_count"] == 3
        assert "transient DB" in (job["last_error"] or "")


def test_jwt_api_key_auth_tenant_isolation_and_permitted_use_rbac() -> None:
    repo = InMemoryClinicalRepository()
    cache = LocalFakeCache()
    settings = _isolated_settings(
        auth_enabled=True,
        api_keys_config="ingest-key-a:partner-a:ingestor:site-a:operations",
    )
    app = create_app(settings=settings, repository=repo, cache=cache)

    admin_token = issue_access_token(
        subject="admin-1",
        role="admin",
        site_ids=["*"],
        permitted_uses=["treatment", "operations", "quality", "admin"],
        secret_key=TEST_JWT_SECRET,
    )
    clinician_a_token = issue_access_token(
        subject="dr-site-a",
        role="clinician",
        site_ids=["site-a"],
        permitted_uses=["treatment"],
        secret_key=TEST_JWT_SECRET,
    )

    with TestClient(app) as client:
        # Unauthenticated calls fail with 401
        assert client.get("/v1/patients").status_code == 401
        bad_jwt_res = client.get(
            "/v1/patients", headers={"Authorization": "Bearer bad.jwt.token"}
        )
        assert bad_jwt_res.status_code == 401
        assert client.get("/v1/patients", headers={"X-API-Key": "wrong-key"}).status_code == 401

        # API key for site-a ingests into site-a, but is denied for site-b
        ok_ingest_a = client.post(
            "/v1/ingest/fhir",
            json=_sample_patient_bundle("pat-site-a", "Adams"),
            headers={"X-API-Key": "ingest-key-a", "X-Site-Id": "site-a"},
        )
        assert ok_ingest_a.status_code == 202

        denied_ingest_b = client.post(
            "/v1/ingest/fhir",
            json=_sample_patient_bundle("pat-site-b", "Baker"),
            headers={"X-API-Key": "ingest-key-a", "X-Site-Id": "site-b"},
        )
        assert denied_ingest_b.status_code == 403

        # Admin ingests patient into site-b and warms summary cache for site-b
        assert (
            client.post(
                "/v1/ingest/fhir",
                json=_sample_patient_bundle("pat-site-b", "Baker"),
                headers={"Authorization": f"Bearer {admin_token}", "X-Site-Id": "site-b"},
            ).status_code
            == 202
        )
        assert (
            client.get(
                "/v1/patients/pat-site-b/summary",
                headers={"Authorization": f"Bearer {admin_token}"},
            ).status_code
            == 200
        )

        # Clinician from site-a only sees site-a in list and stats
        list_a = client.get(
            "/v1/patients", headers={"Authorization": f"Bearer {clinician_a_token}"}
        )
        assert list_a.status_code == 200
        assert [p["patient_id"] for p in list_a.json()["items"]] == ["pat-site-a"]

        stats_a = client.get("/v1/stats", headers={"Authorization": f"Bearer {clinician_a_token}"})
        assert stats_a.status_code == 200
        assert stats_a.json()["patients"] == 1

        # Cross-tenant read denied on both /patients/{id} and cached /summary!
        assert (
            client.get(
                "/v1/patients/pat-site-b",
                headers={"Authorization": f"Bearer {clinician_a_token}"},
            ).status_code
            == 403
        )
        assert (
            client.get(
                "/v1/patients/pat-site-b/summary",
                headers={"Authorization": f"Bearer {clinician_a_token}"},
            ).status_code
            == 403
        )

        # Unauthorized permitted use ("marketing") denied with 403
        assert (
            client.get(
                "/v1/patients/pat-site-a",
                headers={
                    "Authorization": f"Bearer {clinician_a_token}",
                    "X-Permitted-Use": "marketing",
                },
            ).status_code
            == 403
        )

        # Clinician denied from admin-only DLQ, audit runs, and ingestion endpoints
        assert (
            client.get("/v1/admin/dlq", headers={"Authorization": f"Bearer {clinician_a_token}"})
            .status_code
            == 403
        )
        assert (
            client.get("/v1/audit/runs", headers={"Authorization": f"Bearer {clinician_a_token}"})
            .status_code
            == 403
        )
        assert (
            client.post(
                "/v1/ingest/fhir",
                json=_sample_patient_bundle("pat-denied", "Denied"),
                headers={"Authorization": f"Bearer {clinician_a_token}"},
            ).status_code
            == 403
        )

        # Verify access_denied security audit events were recorded
        denied_events = [e for e in repo.audit_events if e["event_type"] == "access_denied"]
        assert len(denied_events) >= 5


def test_rate_limiting_and_security_headers() -> None:
    repo = InMemoryClinicalRepository()
    limiter = InMemoryRateLimiter(requests_per_minute=2)
    app = create_app(settings=_isolated_settings(), repository=repo, rate_limiter=limiter)

    with TestClient(app) as client:
        r1 = client.get("/v1/stats")
        assert r1.status_code == 200
        assert r1.headers["X-API-Version"] == "v1"
        assert r1.headers["X-Content-Type-Options"] == "nosniff"
        assert r1.headers["X-Frame-Options"] == "DENY"
        assert r1.headers["Cache-Control"] == "no-store"
        assert r1.headers["X-RateLimit-Limit"] == "2"
        assert r1.headers["X-RateLimit-Remaining"] == "1"

        r2 = client.get("/v1/stats")
        assert r2.status_code == 200
        assert r2.headers["X-RateLimit-Remaining"] == "0"

        r3 = client.get("/v1/stats")
        assert r3.status_code == 429
        assert "Retry-After" in r3.headers
