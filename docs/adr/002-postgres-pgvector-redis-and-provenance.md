# ADR-002: Unified PostgreSQL (`pgvector`), Redis Read-Through Caching & Audit Provenance

* **Status:** Accepted
* **Date:** 2026-12-29

## Context
Phase 1 of `cloudhealth-pipe` validated and normalized synthetic Synthea FHIR R4 bundles into an in-memory `ClinicalStore`. To support persistent longitudinal queries, paginated search for a future React/TypeScript frontend, regulated audit reproducibility (HIPAA / NCQA HEDIS), and upcoming Phase 2 Hybrid RAG (`pgvector` + BM25), the platform needs durable storage, low-latency read caching, and verifiable schema migrations.

## Decision
1. **Single Unified Database — PostgreSQL 16 with `pgvector` (`pgvector/pgvector:pg16`):**
   * Stores normalized relational clinical tables (`patients`, `encounters`, `conditions`, `observations`), staged `clinical_documents` for unstructured CCDAs, and future vector embeddings inside one ACID-compliant database.
   * **Buy/Simplify Trade-off:** Avoids introducing a separate dedicated vector database (e.g., Pinecone/Qdrant) during Phase 1–2, eliminating cross-system synchronization bugs, extra infrastructure cost, and tenant-isolation drift between relational RBAC and vector retrieval.
2. **Database-Level Atomic Idempotency (`INSERT ... ON CONFLICT DO UPDATE`):**
   * Uses PostgreSQL `ON CONFLICT DO UPDATE ... RETURNING (xmax = 0) AS was_inserted` inside a single async SQLAlchemy 2.0 transaction to guarantee duplicate FHIR bundle deliveries never create duplicate clinical records and accurately report `created_count` vs. `updated_count` without read-before-write race conditions.
   * Processes resources in topological order (`Patient → Encounter → Condition → Observation`) and isolates child resources referencing unknown patients as structured validation errors rather than aborting the entire transaction.
3. **Immutable Audit Provenance (`ingestion_runs` & `audit_events`):**
   * Every `POST /v1/ingest/fhir` request computes a deterministic `payload_sha256` and writes an immutable `ingestion_runs` record (`run_id`, `source_partner_id`, `schema_version`, counts, timestamps) plus an append-only `audit_events` entry.
   * Patient read endpoints (`GET /v1/patients/{id}` and `/summary`) record access events to support HIPAA permitted-use governance and platform usage visibility.
4. **Redis 7 Read-Through Cache with Fail-Open Degradation:**
   * Caches high-read aggregate endpoints (`GET /v1/stats`, TTL 60s) and longitudinal summaries (`GET /v1/patients/{id}/summary`, TTL 120s), exposing `X-Cache: HIT | MISS | BYPASS`.
   * Automatically invalidates `stats` and affected `patient_summary` keys after every ingestion. If Redis is unavailable, the cache service fails open to PostgreSQL rather than returning `5xx` errors.
5. **Versioned Migrations & Rollback Verification (Alembic):**
   * All DDL changes live in Alembic revisions (`alembic/versions/`). GitHub Actions CI explicitly runs `alembic upgrade head → alembic downgrade base → alembic upgrade head` on every pull request to verify safe rollback paths before merge.

## Consequences
* **Positive:** Zero race conditions on duplicate HIE/payer deliveries, reproducible audit trail per ingestion run, fast paginated search backed by composite indexes (`ix_patients_state_last`, `ix_observations_patient_effective`), and a direct upgrade path to Hybrid RAG in Week 5 without adding another database.
* **Trade-offs:** `ILIKE '%term%'` search scales cleanly to tens of thousands of rows; at multi-million patient scale, we should add PostgreSQL `pg_trgm` GIN trigram indexes (`CREATE EXTENSION pg_trgm`) to avoid sequential scans on leading-wildcard search terms.
