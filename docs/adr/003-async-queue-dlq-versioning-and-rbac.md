# ADR-003: Async Ingestion Queue, Dead-Letter Queue (DLQ), Versioning & Permitted-Use RBAC

* **Status:** Accepted
* **Date:** 2026-12-30

## Context
Healthcare ingestion workloads experience sharp peak cycles (e.g., nightly EHR/HIE batch drops and seasonal HEDIS measurement submissions) alongside noisy external partner payloads. Processing every bundle synchronously inside HTTP request handlers couples partner latency to database load, while lacking durable poison-pill isolation risks halting ingestion pipelines. Simultaneously, multi-site healthcare data platforms require strict tenant (`site_id`) isolation, permitted-use enforcement, rate limiting, and immutable audit trails for denied and approved access.

## Decision
1. **Backward-Compatible Dual Ingestion (`/v1/ingest/fhir` + `/v1/ingest/fhir/async`):**
   * Preserves `POST /v1/ingest/fhir` unchanged for existing synchronous callers and batch benchmarks (`X-API-Version: v1`).
   * Adds `POST /v1/ingest/fhir/async` (`202 Accepted`) backed by **Redis Streams** (`cloudhealth:v1:stream:ingest` with consumer group `cloudhealth-workers`) and a durable Postgres `ingestion_jobs` tracker (`GET /v1/ingest/jobs/{job_id}`).
2. **Bounded-Concurrency Async Worker with Exponential Backoff & Pre-Delivery Gate:**
   * Standalone `cloudhealth-worker` (`src/cloudhealth_pipe/workers/ingest_worker.py`) processes batches via `asyncio.gather` bounded by `asyncio.Semaphore`, supporting graceful `SIGINT`/`SIGTERM` shutdown.
   * Non-retryable schema/contract violations (`PoisonPillError`) fail fast at the pre-delivery gate rather than wasting retries; transient errors retry up to `WORKER_MAX_RETRIES` with exponential backoff (`base * 2^(attempt-1)`).
3. **Durable Dead-Letter Queue (DLQ) Inspection & Replay:**
   * Poison-pill and retry-exhausted payloads are written to `dead_letter_messages` in PostgreSQL (Alembic migration `0002_tenant_scoping_and_dlq`) so operators can inspect failures (`GET /v1/admin/dlq`) and replay either raw or corrected payloads (`POST /v1/admin/dlq/{dlq_id}/replay`) with full audit trails.
4. **JWT / API-Key Authentication & Permitted-Use RBAC:**
   * Supports `HS256` Bearer JWTs and partner `X-API-Key` credentials carrying `role` (`admin`, `ingestor`, `clinician`, `analyst`), `site_ids`, and `permitted_uses` (`treatment`, `operations`, `quality`, `admin`).
   * Enforces site isolation on list queries, aggregate stats (including tenant-scoped Redis cache keys), and single-patient reads **even on Redis cache hits**, preventing cross-tenant cache leakage. Every `403 Forbidden` logs an immutable `access_denied` event in `audit_events`.
5. **Distributed Rate Limiting & Security Headers:**
   * Adds fixed-window rate limiting backed by Redis atomic `INCR` + `EXPIRE` (failing open if Redis disconnects) and standard HTTP security headers (`X-Content-Type-Options`, `X-Frame-Options`, `Referrer-Policy`, `Cache-Control: no-store`).

## Consequences
* **Positive:** Decouples HTTP intake from DB bursts, prevents poison-pill batches from stalling pipelines, provides auditable operator recovery via DLQ replay, and enforces HIPAA-aligned multi-tenant and permitted-use boundaries across both Postgres and Redis.
* **Trade-offs:** Redis Streams is ideal for local development and single-cluster deployments; in Week 9 AWS Terraform, this same `IngestionQueue` protocol maps cleanly to managed **Amazon SQS + native SQS DLQ** with zero changes to API or worker business logic.
