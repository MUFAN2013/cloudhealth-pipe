# CloudHealth Pipe

[![CI](https://github.com/MUFAN2013/cloudhealth-pipe/actions/workflows/ci.yml/badge.svg)](https://github.com/MUFAN2013/cloudhealth-pipe/actions/workflows/ci.yml)
![Python 3.12+](https://img.shields.io/badge/python-3.12+-blue.svg)
![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)

Full-stack, audit-traceable cloud ingestion and clinical AI platform for **synthetic FHIR R4 & CCDA** healthcare data—built with **Async Python (FastAPI, SQLAlchemy 2.0, Pydantic v2), PostgreSQL 16 (`pgvector`), Redis 7, Alembic, Docker, Terraform, and GitHub Actions CI**.

> **Data Privacy Notice:** This repository uses **100% synthetic healthcare data** (generated via [Synthea](https://github.com/synthetichealth/synthea) or unit-test fixtures). Zero real Protected Health Information (PHI) is stored or processed.

---

## Architecture Overview

```mermaid
flowchart LR
    Client["FHIR R4 Producer / Synthea CLI"] --> API["FastAPI Service (Pydantic v2 + OpenAPI)"]
    API <--> Cache["Redis 7 (Read-Through Cache + Invalidation)"]
    API --> DB["PostgreSQL 16 + pgvector (Clinical Tables + Audit Provenance)"]
    API -.->|Week 3| Queue["Async Worker Queue + DLQ"]
    DB -.->|Weeks 4-5| AI["Clinical AI Extraction, Hybrid RAG, Safe SQL & MCP"]
```

### Architecture Decision Records (ADRs)
* [ADR-001: API, Schema Validation & Normalization Strategy](docs/adr/001-api-and-validation-strategy.md)
* [ADR-002: Unified PostgreSQL (`pgvector`), Redis Read-Through Caching & Audit Provenance](docs/adr/002-postgres-pgvector-redis-and-provenance.md)

---

## Local Quickstart

### 1. Start PostgreSQL 16 (`pgvector`) & Redis 7 with Docker Compose
```powershell
docker compose up -d postgres redis
```

Copy `.env.example` to `.env` (points `STORAGE_BACKEND=postgres` and `REDIS_URL=redis://localhost:6379/0`), install dependencies, and apply Alembic migrations:
```powershell
Copy-Item .env.example .env
uv sync --extra dev
uv run alembic upgrade head
uv run uvicorn cloudhealth_pipe.main:app --reload
```

Interactive OpenAPI docs are available at `http://localhost:8000/docs` (check `GET /health/ready` to verify Postgres and Redis status).

### 2. Batch-Ingest Synthea FHIR R4 Bundles
With the API server running, ingest a directory of Synthea FHIR R4 JSON bundles (automatically skipping `hospitalInformation*` and `practitionerInformation*` metadata files):
```powershell
uv run cloudhealth-ingest --input-dir synthea_output/fhir --url http://127.0.0.1:8000
```
Or benchmark parsing/normalization directly in-process without starting the HTTP server:
```powershell
uv run cloudhealth-ingest --input-dir synthea_output/fhir --local
```

Then explore the live endpoints:
* `GET /v1/stats` — aggregate counts (watch `X-Cache: MISS` → `HIT`)
* `GET /v1/patients?search=smith&state=CA&limit=20&offset=0` — paginated search & filtering
* `GET /v1/patients/{patient_id}/summary` — longitudinal clinical summary (Redis cached)
* `GET /v1/audit/runs` — immutable ingestion provenance (`run_id`, `payload_sha256`, partner ID)

### 3. Inspect Query Plans (`EXPLAIN ANALYZE`)
```powershell
docker compose exec postgres psql -U cloudhealth -d cloudhealth -c "EXPLAIN ANALYZE SELECT * FROM patients WHERE state = 'CA' ORDER BY last_name, first_name LIMIT 20;"
```

### 4. Run Quality Checks & Tests
```powershell
uv run ruff check .
uv run mypy src tests
uv run pytest -v
```
To run the real PostgreSQL + Redis integration test suite locally (with Docker services up):
```powershell
$env:TEST_DATABASE_URL="postgresql+asyncpg://cloudhealth:cloudhealth@localhost:5432/cloudhealth"
$env:TEST_REDIS_URL="redis://localhost:6379/0"
uv run pytest -v
```

### 5. Run Full Stack in Docker Compose
```powershell
docker compose up --build
```

---

## Project Roadmap
* [x] **Week 1:** FastAPI ingestion API, strict Pydantic v2 multi-resource FHIR R4 validation, `cloudhealth-ingest` CLI (114 Synthea bundles), `pytest` suite, and GitHub Actions CI
* [x] **Week 2:** Async PostgreSQL 16 (`pgvector`) + SQLAlchemy 2.0, Alembic migrations & rollback verification, atomic `ON CONFLICT` idempotency, immutable audit provenance (`ingestion_runs`, `audit_events`), paginated search, and Redis 7 read-through caching
* [ ] **Week 3:** Async worker queue, Dead-Letter Queue (DLQ) inspection/replay, JWT/RBAC permitted-use security
* [ ] **Weeks 4–6:** Multi-tenant Clinical AI + Rules engine (Bedrock), Hybrid RAG (`pgvector` + BM25), Safe Text-to-SQL, MCP Server, automated evals, clinical red-teaming, C4/DFD/STRIDE & FinOps
* [ ] **Weeks 7–8:** Strict TypeScript + React UI (OpenAPI contracts, Patient Explorer, HITL review, AI Copilot, Eval/FinOps dashboard)
* [ ] **Weeks 9–10:** Modular AWS Terraform IaC, OpenTelemetry cross-stack observability, `locust` load tests, and on-call debugging drills
