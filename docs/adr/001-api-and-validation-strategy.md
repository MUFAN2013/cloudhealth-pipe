# ADR-001: API, Schema Validation & Normalization Strategy

* **Status:** Accepted
* **Date:** 2026-12-28

## Context
Enterprise healthcare integration platforms traditionally rely on monolithic vendor integration engines (e.g., InterSystems IRIS/HealthShare, Rhapsody) to parse, validate, and route clinical payloads. Modern cloud-native healthcare data platforms need decoupled, testable, and observable services that can validate FHIR R4 resources at the edge, enforce strict data contracts, and handle retries idempotently.

## Decision
1. **FastAPI + Pydantic v2** for the HTTP ingestion boundary: provides native OpenAPI documentation, high throughput, and strict schema validation before malformed clinical payloads enter downstream queues or storage.
2. **Explicit Normalization Layer** (`services/normalizer.py`): separates raw FHIR R4 wire schemas from internal canonical/relational models so downstream analytics and quality workflows (e.g., HEDIS) are insulated from FHIR structural quirks.
3. **Idempotent Upserts by Canonical Patient ID**: ensures duplicate deliveries—common in healthcare HIE and payer feeds—do not create duplicate patient records.
4. **Synthetic Data Only**: all fixtures and load tests use synthetic FHIR R4 bundles (Synthea) to eliminate PHI exposure risk in development environments.

## Consequences
* **Positive:** High testability (`pytest`, `mypy --strict`, `ruff`), clear separation of concerns, and a straightforward path to swap the in-memory store for async PostgreSQL + SQS/DLQ workers in Phase 2.
* **Trade-offs:** Custom Pydantic models cover a focused subset of FHIR R4 fields initially rather than full HL7 FHIR profile validation; profile-level validation can be added behind the same service boundary later.
