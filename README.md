# CloudHealth Pipe

[![CI](https://github.com/MUFAN2013/cloudhealth-pipe/actions/workflows/ci.yml/badge.svg)](https://github.com/MUFAN2013/cloudhealth-pipe/actions/workflows/ci.yml)
![Python 3.12+](https://img.shields.io/badge/python-3.12+-blue.svg)
![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)

Full-stack, audit-traceable cloud ingestion and clinical AI platform for **synthetic FHIR R4 & CCDA** healthcare data—built with **Async Python (FastAPI, SQLAlchemy 2.0, Pydantic v2), PostgreSQL 16 (`pgvector`), Redis 7 (Cache + Streams Queue + Rate Limiting), Alembic, JWT/RBAC, Docker, Terraform, and GitHub Actions CI**.

> **Data Privacy Notice:** This repository uses **100% synthetic healthcare data** (generated via [Synthea](https://github.com/synthetichealth/synthea) or unit-test fixtures). Zero real Protected Health Information (PHI) is stored or processed.

---

## Architecture Overview

```mermaid
flowchart LR
    Client["FHIR R4 Producer / Synthea CLI"] --> Auth["JWT / API-Key + Permitted-Use RBAC + Rate Limit"]
    Auth --> API["FastAPI Service (/v1/ OpenAPI)"]
    API <--> Cache["Redis 7 (Tenant-Safe Read-Through Cache)"]
    API -->|Sync Ingest| DB["PostgreSQL 16 + pgvector (Clinical Tables + Audit Provenance)"]
    API -->|Async Ingest| Stream["Redis Streams Queue"]
    Stream --> Worker["Async Worker (Semaphore + Exponential Backoff)"]
    Worker -->|Valid Records| DB
    Worker -->|Poison Pill / Exhausted Retries| DLQ["Dead-Letter Queue (dead_letter_messages + Replay API)"]
```

### Architecture Decision Records (ADRs)
* [ADR-001: API, Schema Validation & Normalization Strategy](docs/adr/001-api-and-validation-strategy.md)
* [ADR-002: Unified PostgreSQL (`pgvector`), Redis Read-Through Caching & Audit Provenance](docs/adr/002-postgres-pgvector-redis-and-provenance.md)
* [ADR-003: Async Ingestion Queue, Dead-Letter Queue (DLQ), Versioning & Permitted-Use RBAC](docs/adr/003-async-queue-dlq-versioning-and-rbac.md)

---

## Local Quickstart

### 1. Start PostgreSQL 16 (`pgvector`) & Redis 7 with Docker Compose
```powershell
docker compose up -d postgres redis
```

Copy `.env.example` to `.env`, install dependencies, and apply Alembic migrations:
```powershell
Copy-Item .env.example .env
uv sync --extra dev
uv run alembic upgrade head
uv run uvicorn cloudhealth_pipe.main:app --reload
```
*(Optional — in another terminal, run the decoupled async worker for `/v1/ingest/fhir/async`:)*
```powershell
uv run cloudhealth-worker
```

Interactive OpenAPI docs are available at `http://localhost:8000/docs` (check `GET /health/ready` to verify Postgres, Redis cache, and queue status).

### 2. Batch-Ingest Synthea FHIR R4 Bundles
```powershell
uv run cloudhealth-ingest --input-dir synthea_output/fhir --url http://127.0.0.1:8000
```
Or benchmark parsing/normalization directly in-process:
```powershell
uv run cloudhealth-ingest --input-dir synthea_output/fhir --local
```

Key endpoints:
* `POST /v1/ingest/fhir` & `POST /v1/ingest/fhir/async` — sync or decoupled stream ingestion (`X-Site-Id`, `X-Source-Partner`)
* `GET /v1/ingest/jobs/{job_id}` — async job status, retry count, `run_id`, and `dlq_id`
* `GET /v1/patients?search=&state=&limit=20&offset=0` — tenant-scoped paginated search
* `GET /v1/patients/{patient_id}/summary` & `GET /v1/stats` — Redis read-through cached (`X-Cache: MISS | HIT`)
* `GET /v1/audit/runs` — immutable ingestion provenance (`run_id`, `payload_sha256`, `site_id`)
* `GET /v1/admin/dlq` & `POST /v1/admin/dlq/{dlq_id}/replay` — Dead-Letter Queue inspection and recovery (admin role)

### 3. Run Quality Checks & Tests
```powershell
uv run ruff check .
uv run mypy src tests
uv run pytest -v
```
To run the real PostgreSQL + Redis Streams integration test suite locally:
```powershell
$env:TEST_DATABASE_URL="postgresql+asyncpg://cloudhealth:cloudhealth@localhost:5432/cloudhealth"
$env:TEST_REDIS_URL="redis://localhost:6379/0"
uv run pytest -v
```

### 4. Run Full Stack (API + Async Worker + Postgres + Redis) in Docker Compose
```powershell
docker compose up --build
```

---

## Project Roadmap
* [x] **Week 1:** FastAPI ingestion API, strict Pydantic v2 multi-resource FHIR R4 validation, `cloudhealth-ingest` CLI (114 Synthea bundles), `pytest` suite, and GitHub Actions CI
* [x] **Week 2:** Async PostgreSQL 16 (`pgvector`) + SQLAlchemy 2.0, Alembic migrations & rollback verification, atomic `ON CONFLICT` idempotency, immutable audit provenance (`ingestion_runs`, `audit_events`), paginated search, and Redis 7 read-through caching
* [x] **Week 3:** Redis Streams async worker queue (`asyncio.Semaphore`, exponential backoff retries), durable Dead-Letter Queue (`dead_letter_messages`) with admin inspection/replay, JWT & API-key auth, permitted-use & multi-site RBAC, rate limiting, and security headers
* [ ] **Weeks 4–6:** Multi-tenant Clinical AI + Rules engine (Bedrock), Hybrid RAG (`pgvector` + BM25), Safe Text-to-SQL, MCP Server, automated evals, clinical red-teaming, C4/DFD/STRIDE & FinOps
* [ ] **Weeks 7–8:** Strict TypeScript + React UI (OpenAPI contracts, Patient Explorer, HITL review, AI Copilot, Eval/FinOps dashboard)
* [ ] **Weeks 9–10:** Modular AWS Terraform IaC, OpenTelemetry cross-stack observability, `locust` load tests, and on-call debugging drills
