# CloudHealth Pipe

[![CI](https://github.com/MUFAN2013/cloudhealth-pipe/actions/workflows/ci.yml/badge.svg)](https://github.com/MUFAN2013/cloudhealth-pipe/actions/workflows/ci.yml)
![Python 3.12+](https://img.shields.io/badge/python-3.12+-blue.svg)
![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)

Event-driven cloud ingestion, schema validation, and analytics pipeline for **synthetic FHIR R4** healthcare data—built with **Python, FastAPI, Pydantic v2, PostgreSQL, Docker, Terraform, and GitHub Actions CI**.

> **Data Privacy Notice:** This repository uses **100% synthetic healthcare data** (generated via [Synthea](https://github.com/synthetichealth/synthea) or unit-test fixtures). Zero real Protected Health Information (PHI) is stored or processed.

---

## Architecture Overview

```mermaid
flowchart LR
    Client["FHIR R4 Producer / Synthea"] --> API["FastAPI Ingestion Service (Pydantic v2 Validation)"]
    API --> Queue["Event Queue (SQS / LocalStack)"]
    Queue --> Worker["Async Normalization Worker"]
    Worker -->|Valid Records| DB["PostgreSQL (Normalized Clinical Tables)"]
    Worker -->|Failed / Poison Pill| DLQ["Dead-Letter Queue (DLQ)"]
    DB --> Marts["Analytics & Quality Marts (dbt / SQL)"]
```

### Architecture Decision Records (ADRs)
* [ADR-001: API, Schema Validation & Normalization Strategy](docs/adr/001-api-and-validation-strategy.md)

---

## Local Quickstart

### 1. Run Locally with `uv` (Recommended)
```bash
uv sync --extra dev
uv run uvicorn cloudhealth_pipe.main:app --reload
```

Or with standard `pip`:
```bash
python -m venv .venv
pip install -e ".[dev]"
uvicorn cloudhealth_pipe.main:app --reload
```

Interactive OpenAPI docs are available at `http://localhost:8000/docs`.

### 2. Batch-Ingest Synthea FHIR R4 Bundles
With the API server running, ingest a directory of Synthea FHIR R4 JSON bundles (automatically skipping `hospitalInformation*` and `practitionerInformation*` metadata files):
```bash
uv run cloudhealth-ingest --input-dir synthea_output/fhir --url http://127.0.0.1:8000
```
Or benchmark parsing/normalization directly in-process without starting the HTTP server:
```bash
uv run cloudhealth-ingest --input-dir synthea_output/fhir --local
```

Then inspect aggregate counts at `GET http://localhost:8000/v1/stats` or a patient's full longitudinal record (demographics, encounters, conditions, and observations) at `GET http://localhost:8000/v1/patients/{patient_id}/summary`.

### 3. Run Quality Checks & Tests
```bash
uv run ruff check .
uv run mypy src tests
uv run pytest -v
```

### 4. Run with Docker Compose
```bash
docker compose up --build
```

---

## Project Roadmap
* [x] **Week 1:** FastAPI ingestion API, strict Pydantic v2 FHIR R4 validation, idempotent normalization service, `pytest` suite, and GitHub Actions CI
* [ ] **Week 2:** PostgreSQL + SQLAlchemy 2.0 async persistence, Alembic migrations, queue + Dead-Letter Queue (DLQ) worker, and dbt analytics marts
* [ ] **Week 3:** AWS Cloud-Native Terraform modules (S3, SQS/DLQ, ECS Fargate / Lambda, RDS, Secrets Manager) and HIPAA security ADR
* [ ] **Week 4:** Structured JSON observability, correlation IDs, and ingestion throughput benchmarks
