"""Async clinical repositories supporting PostgreSQL 16 (pgvector) and in-memory fallback."""

import json
from collections import Counter
from datetime import UTC, datetime
from hashlib import sha256
from typing import Any, Protocol
from uuid import UUID, uuid4

from sqlalchemy import delete, func, or_, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from cloudhealth_pipe.db.models import (
    AuditEventRecord,
    ClinicalDocumentRecord,
    ConditionRecord,
    DeadLetterRecord,
    EncounterRecord,
    IngestionJobRecord,
    IngestionRunRecord,
    ObservationRecord,
    PatientRecord,
)
from cloudhealth_pipe.models.fhir import (
    DeadLetterItem,
    DeadLetterListResponse,
    FhirBundle,
    IngestionJobSummary,
    IngestionRunSummary,
    IngestResponse,
    NormalizedCondition,
    NormalizedEncounter,
    NormalizedObservation,
    NormalizedPatient,
    PatientClinicalSummary,
    PatientListResponse,
    PipelineStats,
)
from cloudhealth_pipe.services.normalizer import ClinicalStore, parse_bundle_resources

SCHEMA_VERSION = "fhir-r4-v1"


def compute_bundle_sha256(bundle: FhirBundle) -> str:
    """Compute a deterministic SHA-256 digest of a validated FHIR Bundle payload."""
    canonical_json = bundle.model_dump_json(by_alias=True)
    return sha256(canonical_json.encode("utf-8")).hexdigest()


def compute_raw_payload_sha256(payload: dict[str, Any]) -> str:
    """Compute a deterministic SHA-256 digest of an arbitrary JSON payload."""
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return sha256(canonical.encode("utf-8")).hexdigest()


class ClinicalRepository(Protocol):
    """Async repository contract implemented by Postgres and in-memory backends."""

    @property
    def backend_name(self) -> str:
        ...

    async def ping(self) -> bool:
        ...

    async def ingest_bundle(
        self,
        bundle: FhirBundle,
        *,
        site_id: str = "default-site",
        source_partner_id: str = "synthea",
        payload_sha256: str | None = None,
    ) -> IngestResponse:
        ...

    async def get_patient(self, patient_id: str) -> NormalizedPatient | None:
        ...

    async def list_patients(
        self,
        *,
        search: str | None = None,
        state: str | None = None,
        allowed_sites: tuple[str, ...] | None = None,
        limit: int = 20,
        offset: int = 0,
    ) -> PatientListResponse:
        ...

    async def get_patient_summary(self, patient_id: str) -> PatientClinicalSummary | None:
        ...

    async def get_stats(
        self, *, allowed_sites: tuple[str, ...] | None = None
    ) -> PipelineStats:
        ...

    async def list_ingestion_runs(
        self, *, limit: int = 20, offset: int = 0
    ) -> list[IngestionRunSummary]:
        ...

    async def create_ingestion_job(
        self,
        *,
        job_id: str,
        site_id: str,
        source_partner_id: str,
        payload_sha256: str,
    ) -> IngestionJobSummary:
        ...

    async def update_ingestion_job(
        self,
        job_id: str,
        *,
        status: str,
        attempt_count: int,
        run_id: str | None = None,
        dlq_id: str | None = None,
        last_error: str | None = None,
    ) -> None:
        ...

    async def get_ingestion_job(self, job_id: str) -> IngestionJobSummary | None:
        ...

    async def record_dead_letter(
        self,
        *,
        job_id: str,
        site_id: str,
        source_partner_id: str,
        payload_sha256: str,
        raw_payload: dict[str, Any],
        error_message: str,
        attempt_count: int,
    ) -> DeadLetterItem:
        ...

    async def list_dead_letters(
        self,
        *,
        status_filter: str | None = None,
        limit: int = 20,
        offset: int = 0,
    ) -> DeadLetterListResponse:
        ...

    async def get_dead_letter(self, dlq_id: str) -> DeadLetterItem | None:
        ...

    async def mark_dead_letter_replayed(self, dlq_id: str, *, run_id: str) -> None:
        ...

    async def record_audit_event(
        self,
        *,
        event_type: str,
        action: str,
        resource_type: str,
        resource_id: str | None = None,
        actor_id: str = "system",
        outcome: str = "success",
        metadata: dict[str, Any] | None = None,
    ) -> None:
        ...

    async def clear(self) -> None:
        ...


class InMemoryClinicalRepository:
    """Async in-memory repository used for fast unit/API tests without Docker."""

    def __init__(self, store: ClinicalStore | None = None) -> None:
        self._store = store or ClinicalStore()
        self._runs: list[IngestionRunSummary] = []
        self._jobs: dict[str, IngestionJobSummary] = {}
        self._dlq: dict[str, DeadLetterItem] = {}
        self.audit_events: list[dict[str, Any]] = []

    @property
    def backend_name(self) -> str:
        return "memory"

    async def ping(self) -> bool:
        return True

    async def ingest_bundle(
        self,
        bundle: FhirBundle,
        *,
        site_id: str = "default-site",
        source_partner_id: str = "synthea",
        payload_sha256: str | None = None,
    ) -> IngestResponse:
        started_at = datetime.now(UTC)
        digest = payload_sha256 or compute_bundle_sha256(bundle)
        run_id = str(uuid4())
        parsed = parse_bundle_resources(bundle)
        created_count = 0
        updated_count = 0
        resource_counts: Counter[str] = Counter()
        patient_ids: list[str] = []

        for patient in parsed.patients:
            scoped_patient = patient.model_copy(update={"site_id": site_id})
            if self._store.upsert_patient(scoped_patient):
                created_count += 1
            else:
                updated_count += 1
            resource_counts["Patient"] += 1
            patient_ids.append(scoped_patient.patient_id)

        for encounter in parsed.encounters:
            if self._store.upsert_encounter(encounter):
                created_count += 1
            else:
                updated_count += 1
            resource_counts["Encounter"] += 1

        for condition in parsed.conditions:
            if self._store.upsert_condition(condition):
                created_count += 1
            else:
                updated_count += 1
            resource_counts["Condition"] += 1

        for observation in parsed.observations:
            if self._store.upsert_observation(observation):
                created_count += 1
            else:
                updated_count += 1
            resource_counts["Observation"] += 1

        processed_count = sum(resource_counts.values())
        skipped_count = sum(parsed.skipped_types.values())
        completed_at = datetime.now(UTC)

        run_summary = IngestionRunSummary(
            run_id=run_id,
            bundle_id=bundle.id,
            site_id=site_id,
            source_partner_id=source_partner_id,
            payload_sha256=digest,
            schema_version=SCHEMA_VERSION,
            status="completed_with_errors" if parsed.errors else "completed",
            processed_count=processed_count,
            created_count=created_count,
            updated_count=updated_count,
            skipped_count=skipped_count,
            error_count=len(parsed.errors),
            started_at=started_at,
            completed_at=completed_at,
        )
        self._runs.insert(0, run_summary)

        await self.record_audit_event(
            event_type="fhir_ingest",
            action="ingest_bundle",
            resource_type="Bundle",
            resource_id=bundle.id or run_id,
            actor_id=source_partner_id,
            outcome="partial" if parsed.errors else "success",
            metadata={
                "run_id": run_id,
                "site_id": site_id,
                "payload_sha256": digest,
                "processed_count": processed_count,
            },
        )

        return IngestResponse(
            run_id=run_id,
            payload_sha256=digest,
            processed_count=processed_count,
            created_count=created_count,
            updated_count=updated_count,
            skipped_count=skipped_count,
            error_count=len(parsed.errors),
            resource_counts=dict(resource_counts),
            skipped_resource_types=dict(parsed.skipped_types),
            patient_ids=patient_ids,
            errors=parsed.errors,
        )

    async def get_patient(self, patient_id: str) -> NormalizedPatient | None:
        return self._store.get_patient(patient_id)

    async def list_patients(
        self,
        *,
        search: str | None = None,
        state: str | None = None,
        allowed_sites: tuple[str, ...] | None = None,
        limit: int = 20,
        offset: int = 0,
    ) -> PatientListResponse:
        patients = list(self._store._patients.values())
        if allowed_sites is not None and "*" not in allowed_sites:
            allowed_set = set(allowed_sites)
            patients = [p for p in patients if p.site_id in allowed_set]
        if state:
            state_norm = state.strip().lower()
            patients = [p for p in patients if (p.state or "").lower() == state_norm]
        if search:
            q = search.strip().lower()
            patients = [
                p
                for p in patients
                if q in (p.first_name or "").lower()
                or q in (p.last_name or "").lower()
                or q in (p.mrn or "").lower()
                or q in p.patient_id.lower()
            ]

        patients.sort(
            key=lambda p: ((p.last_name or "").lower(), (p.first_name or "").lower(), p.patient_id)
        )
        total = len(patients)
        page = patients[offset : offset + limit]
        return PatientListResponse(
            items=page,
            total=total,
            limit=limit,
            offset=offset,
            has_more=(offset + len(page)) < total,
        )

    async def get_patient_summary(self, patient_id: str) -> PatientClinicalSummary | None:
        return self._store.get_patient_summary(patient_id)

    async def get_stats(
        self, *, allowed_sites: tuple[str, ...] | None = None
    ) -> PipelineStats:
        if allowed_sites is None or "*" in allowed_sites:
            return self._store.get_stats()

        allowed_set = set(allowed_sites)
        patient_ids = {
            pid for pid, p in self._store._patients.items() if p.site_id in allowed_set
        }
        p_count = len(patient_ids)
        e_count = sum(
            1 for e in self._store._encounters.values() if e.patient_id in patient_ids
        )
        c_count = sum(
            1 for c in self._store._conditions.values() if c.patient_id in patient_ids
        )
        o_count = sum(
            1 for o in self._store._observations.values() if o.patient_id in patient_ids
        )
        return PipelineStats(
            patients=p_count,
            encounters=e_count,
            conditions=c_count,
            observations=o_count,
            total_resources=p_count + e_count + c_count + o_count,
        )

    async def list_ingestion_runs(
        self, *, limit: int = 20, offset: int = 0
    ) -> list[IngestionRunSummary]:
        return self._runs[offset : offset + limit]

    async def create_ingestion_job(
        self,
        *,
        job_id: str,
        site_id: str,
        source_partner_id: str,
        payload_sha256: str,
    ) -> IngestionJobSummary:
        now = datetime.now(UTC)
        summary = IngestionJobSummary(
            job_id=job_id,
            site_id=site_id,
            source_partner_id=source_partner_id,
            payload_sha256=payload_sha256,
            status="queued",
            attempt_count=0,
            created_at=now,
            updated_at=now,
        )
        self._jobs[job_id] = summary
        return summary

    async def update_ingestion_job(
        self,
        job_id: str,
        *,
        status: str,
        attempt_count: int,
        run_id: str | None = None,
        dlq_id: str | None = None,
        last_error: str | None = None,
    ) -> None:
        existing = self._jobs.get(job_id)
        if existing is None:
            return
        self._jobs[job_id] = existing.model_copy(
            update={
                "status": status,
                "attempt_count": attempt_count,
                "run_id": run_id if run_id is not None else existing.run_id,
                "dlq_id": dlq_id if dlq_id is not None else existing.dlq_id,
                "last_error": last_error,
                "updated_at": datetime.now(UTC),
            }
        )

    async def get_ingestion_job(self, job_id: str) -> IngestionJobSummary | None:
        return self._jobs.get(job_id)

    async def record_dead_letter(
        self,
        *,
        job_id: str,
        site_id: str,
        source_partner_id: str,
        payload_sha256: str,
        raw_payload: dict[str, Any],
        error_message: str,
        attempt_count: int,
    ) -> DeadLetterItem:
        dlq_id = str(uuid4())
        item = DeadLetterItem(
            dlq_id=dlq_id,
            job_id=job_id,
            site_id=site_id,
            source_partner_id=source_partner_id,
            payload_sha256=payload_sha256,
            raw_payload=raw_payload,
            error_message=error_message,
            attempt_count=attempt_count,
            status="pending",
            created_at=datetime.now(UTC),
        )
        self._dlq[dlq_id] = item
        return item

    async def list_dead_letters(
        self,
        *,
        status_filter: str | None = None,
        limit: int = 20,
        offset: int = 0,
    ) -> DeadLetterListResponse:
        items = list(self._dlq.values())
        if status_filter:
            items = [item for item in items if item.status == status_filter]
        items.sort(key=lambda item: item.created_at, reverse=True)
        total = len(items)
        return DeadLetterListResponse(
            items=items[offset : offset + limit],
            total=total,
            limit=limit,
            offset=offset,
        )

    async def get_dead_letter(self, dlq_id: str) -> DeadLetterItem | None:
        return self._dlq.get(dlq_id)

    async def mark_dead_letter_replayed(self, dlq_id: str, *, run_id: str) -> None:
        existing = self._dlq.get(dlq_id)
        if existing is None:
            return
        self._dlq[dlq_id] = existing.model_copy(
            update={
                "status": "replayed",
                "replayed_run_id": run_id,
                "replayed_at": datetime.now(UTC),
            }
        )

    async def record_audit_event(
        self,
        *,
        event_type: str,
        action: str,
        resource_type: str,
        resource_id: str | None = None,
        actor_id: str = "system",
        outcome: str = "success",
        metadata: dict[str, Any] | None = None,
    ) -> None:
        self.audit_events.append(
            {
                "event_id": str(uuid4()),
                "event_type": event_type,
                "actor_id": actor_id,
                "resource_type": resource_type,
                "resource_id": resource_id,
                "action": action,
                "outcome": outcome,
                "metadata": metadata or {},
                "occurred_at": datetime.now(UTC),
            }
        )

    async def clear(self) -> None:
        self._store.clear()
        self._runs.clear()
        self._jobs.clear()
        self._dlq.clear()
        self.audit_events.clear()


def _to_patient_model(row: PatientRecord) -> NormalizedPatient:
    return NormalizedPatient(
        patient_id=row.patient_id,
        site_id=row.site_id,
        mrn=row.mrn,
        first_name=row.first_name,
        last_name=row.last_name,
        gender=row.gender,
        birth_date=row.birth_date,
        deceased=row.deceased,
        city=row.city,
        state=row.state,
        postal_code=row.postal_code,
        active=row.active,
    )


def _to_encounter_model(row: EncounterRecord) -> NormalizedEncounter:
    return NormalizedEncounter(
        encounter_id=row.encounter_id,
        patient_id=row.patient_id,
        status=row.status,
        encounter_class=row.encounter_class,
        type_code=row.type_code,
        type_display=row.type_display,
        start_time=row.start_time,
        end_time=row.end_time,
        provider_name=row.provider_name,
    )


def _to_condition_model(row: ConditionRecord) -> NormalizedCondition:
    return NormalizedCondition(
        condition_id=row.condition_id,
        patient_id=row.patient_id,
        encounter_id=row.encounter_id,
        clinical_status=row.clinical_status,
        verification_status=row.verification_status,
        code_system=row.code_system,
        code=row.code,
        display=row.display,
        onset_time=row.onset_time,
        abatement_time=row.abatement_time,
        recorded_date=row.recorded_date,
    )


def _to_observation_model(row: ObservationRecord) -> NormalizedObservation:
    return NormalizedObservation(
        observation_id=row.observation_id,
        patient_id=row.patient_id,
        encounter_id=row.encounter_id,
        status=row.status,
        category=row.category,
        code_system=row.code_system,
        code=row.code,
        display=row.display,
        effective_time=row.effective_time,
        value_numeric=row.value_numeric,
        value_unit=row.value_unit,
        value_text=row.value_text,
    )


def _to_job_model(row: IngestionJobRecord) -> IngestionJobSummary:
    return IngestionJobSummary(
        job_id=str(row.job_id),
        site_id=row.site_id,
        source_partner_id=row.source_partner_id,
        payload_sha256=row.payload_sha256,
        status=row.status,
        attempt_count=row.attempt_count,
        run_id=row.run_id,
        dlq_id=row.dlq_id,
        last_error=row.last_error,
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


def _to_dlq_model(row: DeadLetterRecord) -> DeadLetterItem:
    return DeadLetterItem(
        dlq_id=str(row.dlq_id),
        job_id=row.job_id,
        site_id=row.site_id,
        source_partner_id=row.source_partner_id,
        payload_sha256=row.payload_sha256,
        raw_payload=row.raw_payload,
        error_message=row.error_message,
        attempt_count=row.attempt_count,
        status=row.status,
        replayed_run_id=row.replayed_run_id,
        created_at=row.created_at,
        replayed_at=row.replayed_at,
    )


def _parse_uuid(value: str) -> UUID | None:
    try:
        return UUID(value)
    except ValueError:
        return None


class PostgresClinicalRepository:
    """Async SQLAlchemy 2.0 PostgreSQL repository with atomic ON CONFLICT idempotency."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    @property
    def backend_name(self) -> str:
        return "postgres"

    async def ping(self) -> bool:
        try:
            async with self._session_factory() as session:
                await session.execute(text("SELECT 1"))
            return True
        except Exception:
            return False

    async def ingest_bundle(
        self,
        bundle: FhirBundle,
        *,
        site_id: str = "default-site",
        source_partner_id: str = "synthea",
        payload_sha256: str | None = None,
    ) -> IngestResponse:
        started_at = datetime.now(UTC)
        digest = payload_sha256 or compute_bundle_sha256(bundle)
        parsed = parse_bundle_resources(bundle)
        errors = list(parsed.errors)
        created_count = 0
        updated_count = 0
        resource_counts: Counter[str] = Counter()
        patient_ids: list[str] = []
        run_uuid = uuid4()

        async with self._session_factory() as session:
            async with session.begin():
                known_patient_ids: set[str] = set()

                for patient in parsed.patients:
                    scoped_patient = patient.model_copy(update={"site_id": site_id})
                    was_inserted = await self._upsert_patient(session, scoped_patient)
                    if was_inserted:
                        created_count += 1
                    else:
                        updated_count += 1
                    resource_counts["Patient"] += 1
                    patient_ids.append(scoped_patient.patient_id)
                    known_patient_ids.add(scoped_patient.patient_id)

                referenced_ids = {
                    pid
                    for pid in (
                        *(e.patient_id for e in parsed.encounters),
                        *(c.patient_id for c in parsed.conditions),
                        *(o.patient_id for o in parsed.observations),
                    )
                    if pid is not None and pid not in known_patient_ids
                }
                if referenced_ids:
                    existing_rows = await session.execute(
                        select(PatientRecord.patient_id).where(
                            PatientRecord.patient_id.in_(referenced_ids)
                        )
                    )
                    known_patient_ids.update(existing_rows.scalars().all())

                for encounter in parsed.encounters:
                    if encounter.patient_id and encounter.patient_id not in known_patient_ids:
                        errors.append(
                            f"Encounter/{encounter.encounter_id}: unknown patient "
                            f"'{encounter.patient_id}'"
                        )
                        continue
                    was_inserted = await self._upsert_encounter(session, encounter)
                    if was_inserted:
                        created_count += 1
                    else:
                        updated_count += 1
                    resource_counts["Encounter"] += 1

                for condition in parsed.conditions:
                    if condition.patient_id and condition.patient_id not in known_patient_ids:
                        errors.append(
                            f"Condition/{condition.condition_id}: unknown patient "
                            f"'{condition.patient_id}'"
                        )
                        continue
                    was_inserted = await self._upsert_condition(session, condition)
                    if was_inserted:
                        created_count += 1
                    else:
                        updated_count += 1
                    resource_counts["Condition"] += 1

                for observation in parsed.observations:
                    if observation.patient_id and observation.patient_id not in known_patient_ids:
                        errors.append(
                            f"Observation/{observation.observation_id}: unknown patient "
                            f"'{observation.patient_id}'"
                        )
                        continue
                    was_inserted = await self._upsert_observation(session, observation)
                    if was_inserted:
                        created_count += 1
                    else:
                        updated_count += 1
                    resource_counts["Observation"] += 1

                processed_count = sum(resource_counts.values())
                skipped_count = sum(parsed.skipped_types.values())
                completed_at = datetime.now(UTC)

                session.add(
                    IngestionRunRecord(
                        run_id=run_uuid,
                        bundle_id=bundle.id,
                        site_id=site_id,
                        source_partner_id=source_partner_id,
                        payload_sha256=digest,
                        schema_version=SCHEMA_VERSION,
                        status="completed_with_errors" if errors else "completed",
                        processed_count=processed_count,
                        created_count=created_count,
                        updated_count=updated_count,
                        skipped_count=skipped_count,
                        error_count=len(errors),
                        errors_json=errors,
                        started_at=started_at,
                        completed_at=completed_at,
                    )
                )
                session.add(
                    AuditEventRecord(
                        event_id=uuid4(),
                        event_type="fhir_ingest",
                        actor_id=source_partner_id,
                        resource_type="Bundle",
                        resource_id=bundle.id or str(run_uuid),
                        action="ingest_bundle",
                        outcome="partial" if errors else "success",
                        metadata_json={
                            "run_id": str(run_uuid),
                            "site_id": site_id,
                            "payload_sha256": digest,
                            "processed_count": processed_count,
                            "created_count": created_count,
                            "updated_count": updated_count,
                            "error_count": len(errors),
                        },
                        occurred_at=completed_at,
                    )
                )

        return IngestResponse(
            run_id=str(run_uuid),
            payload_sha256=digest,
            processed_count=processed_count,
            created_count=created_count,
            updated_count=updated_count,
            skipped_count=skipped_count,
            error_count=len(errors),
            resource_counts=dict(resource_counts),
            skipped_resource_types=dict(parsed.skipped_types),
            patient_ids=patient_ids,
            errors=errors,
        )

    async def _upsert_patient(
        self, session: AsyncSession, record: NormalizedPatient
    ) -> bool:
        values = record.model_dump()
        stmt = pg_insert(PatientRecord).values(**values)
        update_cols = {k: getattr(stmt.excluded, k) for k in values if k != "patient_id"}
        update_cols["updated_at"] = func.now()
        upsert_stmt = stmt.on_conflict_do_update(
            index_elements=[PatientRecord.patient_id],
            set_=update_cols,
        ).returning(text("(xmax = 0) AS was_inserted"))
        result = await session.execute(upsert_stmt)
        return bool(result.scalar_one())

    async def _upsert_encounter(
        self, session: AsyncSession, record: NormalizedEncounter
    ) -> bool:
        values = record.model_dump()
        stmt = pg_insert(EncounterRecord).values(**values)
        update_cols = {k: getattr(stmt.excluded, k) for k in values if k != "encounter_id"}
        update_cols["updated_at"] = func.now()
        upsert_stmt = stmt.on_conflict_do_update(
            index_elements=[EncounterRecord.encounter_id],
            set_=update_cols,
        ).returning(text("(xmax = 0) AS was_inserted"))
        result = await session.execute(upsert_stmt)
        return bool(result.scalar_one())

    async def _upsert_condition(
        self, session: AsyncSession, record: NormalizedCondition
    ) -> bool:
        values = record.model_dump()
        stmt = pg_insert(ConditionRecord).values(**values)
        update_cols = {k: getattr(stmt.excluded, k) for k in values if k != "condition_id"}
        update_cols["updated_at"] = func.now()
        upsert_stmt = stmt.on_conflict_do_update(
            index_elements=[ConditionRecord.condition_id],
            set_=update_cols,
        ).returning(text("(xmax = 0) AS was_inserted"))
        result = await session.execute(upsert_stmt)
        return bool(result.scalar_one())

    async def _upsert_observation(
        self, session: AsyncSession, record: NormalizedObservation
    ) -> bool:
        values = record.model_dump()
        stmt = pg_insert(ObservationRecord).values(**values)
        update_cols = {k: getattr(stmt.excluded, k) for k in values if k != "observation_id"}
        update_cols["updated_at"] = func.now()
        upsert_stmt = stmt.on_conflict_do_update(
            index_elements=[ObservationRecord.observation_id],
            set_=update_cols,
        ).returning(text("(xmax = 0) AS was_inserted"))
        result = await session.execute(upsert_stmt)
        return bool(result.scalar_one())

    async def get_patient(self, patient_id: str) -> NormalizedPatient | None:
        async with self._session_factory() as session:
            row = await session.get(PatientRecord, patient_id)
            return _to_patient_model(row) if row is not None else None

    async def list_patients(
        self,
        *,
        search: str | None = None,
        state: str | None = None,
        allowed_sites: tuple[str, ...] | None = None,
        limit: int = 20,
        offset: int = 0,
    ) -> PatientListResponse:
        async with self._session_factory() as session:
            filters: list[Any] = []
            if allowed_sites is not None and "*" not in allowed_sites:
                filters.append(PatientRecord.site_id.in_(allowed_sites))
            if state:
                filters.append(func.lower(PatientRecord.state) == state.strip().lower())
            if search:
                pattern = f"%{search.strip()}%"
                filters.append(
                    or_(
                        PatientRecord.first_name.ilike(pattern),
                        PatientRecord.last_name.ilike(pattern),
                        PatientRecord.mrn.ilike(pattern),
                        PatientRecord.patient_id.ilike(pattern),
                    )
                )

            count_stmt = select(func.count()).select_from(PatientRecord)
            data_stmt = (
                select(PatientRecord)
                .order_by(
                    PatientRecord.last_name.asc().nulls_last(),
                    PatientRecord.first_name.asc().nulls_last(),
                    PatientRecord.patient_id.asc(),
                )
                .limit(limit)
                .offset(offset)
            )
            if filters:
                count_stmt = count_stmt.where(*filters)
                data_stmt = data_stmt.where(*filters)

            total = int((await session.execute(count_stmt)).scalar_one())
            rows = (await session.execute(data_stmt)).scalars().all()
            items = [_to_patient_model(r) for r in rows]

            return PatientListResponse(
                items=items,
                total=total,
                limit=limit,
                offset=offset,
                has_more=(offset + len(items)) < total,
            )

    async def get_patient_summary(self, patient_id: str) -> PatientClinicalSummary | None:
        async with self._session_factory() as session:
            patient_row = await session.get(PatientRecord, patient_id)
            if patient_row is None:
                return None

            enc_rows = (
                (
                    await session.execute(
                        select(EncounterRecord)
                        .where(EncounterRecord.patient_id == patient_id)
                        .order_by(EncounterRecord.start_time.desc().nulls_last())
                    )
                )
                .scalars()
                .all()
            )
            cond_rows = (
                (
                    await session.execute(
                        select(ConditionRecord)
                        .where(ConditionRecord.patient_id == patient_id)
                        .order_by(ConditionRecord.recorded_date.desc().nulls_last())
                    )
                )
                .scalars()
                .all()
            )
            obs_rows = (
                (
                    await session.execute(
                        select(ObservationRecord)
                        .where(ObservationRecord.patient_id == patient_id)
                        .order_by(ObservationRecord.effective_time.desc().nulls_last())
                    )
                )
                .scalars()
                .all()
            )

            return PatientClinicalSummary(
                patient=_to_patient_model(patient_row),
                encounter_count=len(enc_rows),
                condition_count=len(cond_rows),
                observation_count=len(obs_rows),
                encounters=[_to_encounter_model(r) for r in enc_rows],
                conditions=[_to_condition_model(r) for r in cond_rows],
                observations=[_to_observation_model(r) for r in obs_rows],
            )

    async def get_stats(
        self, *, allowed_sites: tuple[str, ...] | None = None
    ) -> PipelineStats:
        async with self._session_factory() as session:
            scoped = allowed_sites is not None and "*" not in allowed_sites
            if not scoped:
                p_count = int(
                    (
                        await session.execute(select(func.count()).select_from(PatientRecord))
                    ).scalar_one()
                )
                e_count = int(
                    (
                        await session.execute(select(func.count()).select_from(EncounterRecord))
                    ).scalar_one()
                )
                c_count = int(
                    (
                        await session.execute(select(func.count()).select_from(ConditionRecord))
                    ).scalar_one()
                )
                o_count = int(
                    (
                        await session.execute(select(func.count()).select_from(ObservationRecord))
                    ).scalar_one()
                )
            else:
                assert allowed_sites is not None
                site_patients = select(PatientRecord.patient_id).where(
                    PatientRecord.site_id.in_(allowed_sites)
                )
                p_count = int(
                    (
                        await session.execute(
                            select(func.count())
                            .select_from(PatientRecord)
                            .where(PatientRecord.site_id.in_(allowed_sites))
                        )
                    ).scalar_one()
                )
                e_count = int(
                    (
                        await session.execute(
                            select(func.count())
                            .select_from(EncounterRecord)
                            .where(EncounterRecord.patient_id.in_(site_patients))
                        )
                    ).scalar_one()
                )
                c_count = int(
                    (
                        await session.execute(
                            select(func.count())
                            .select_from(ConditionRecord)
                            .where(ConditionRecord.patient_id.in_(site_patients))
                        )
                    ).scalar_one()
                )
                o_count = int(
                    (
                        await session.execute(
                            select(func.count())
                            .select_from(ObservationRecord)
                            .where(ObservationRecord.patient_id.in_(site_patients))
                        )
                    ).scalar_one()
                )

            return PipelineStats(
                patients=p_count,
                encounters=e_count,
                conditions=c_count,
                observations=o_count,
                total_resources=p_count + e_count + c_count + o_count,
            )

    async def list_ingestion_runs(
        self, *, limit: int = 20, offset: int = 0
    ) -> list[IngestionRunSummary]:
        async with self._session_factory() as session:
            rows = (
                (
                    await session.execute(
                        select(IngestionRunRecord)
                        .order_by(IngestionRunRecord.started_at.desc())
                        .limit(limit)
                        .offset(offset)
                    )
                )
                .scalars()
                .all()
            )
            return [
                IngestionRunSummary(
                    run_id=str(r.run_id),
                    bundle_id=r.bundle_id,
                    site_id=r.site_id,
                    source_partner_id=r.source_partner_id,
                    payload_sha256=r.payload_sha256,
                    schema_version=r.schema_version,
                    status=r.status,
                    processed_count=r.processed_count,
                    created_count=r.created_count,
                    updated_count=r.updated_count,
                    skipped_count=r.skipped_count,
                    error_count=r.error_count,
                    started_at=r.started_at,
                    completed_at=r.completed_at,
                )
                for r in rows
            ]

    async def create_ingestion_job(
        self,
        *,
        job_id: str,
        site_id: str,
        source_partner_id: str,
        payload_sha256: str,
    ) -> IngestionJobSummary:
        now = datetime.now(UTC)
        job_uuid = _parse_uuid(job_id) or uuid4()
        row = IngestionJobRecord(
            job_id=job_uuid,
            site_id=site_id,
            source_partner_id=source_partner_id,
            payload_sha256=payload_sha256,
            status="queued",
            attempt_count=0,
            created_at=now,
            updated_at=now,
        )
        async with self._session_factory() as session:
            async with session.begin():
                session.add(row)
        return _to_job_model(row)

    async def update_ingestion_job(
        self,
        job_id: str,
        *,
        status: str,
        attempt_count: int,
        run_id: str | None = None,
        dlq_id: str | None = None,
        last_error: str | None = None,
    ) -> None:
        job_uuid = _parse_uuid(job_id)
        if job_uuid is None:
            return
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.get(IngestionJobRecord, job_uuid)
                if row is None:
                    return
                row.status = status
                row.attempt_count = attempt_count
                if run_id is not None:
                    row.run_id = run_id
                if dlq_id is not None:
                    row.dlq_id = dlq_id
                row.last_error = last_error
                row.updated_at = datetime.now(UTC)

    async def get_ingestion_job(self, job_id: str) -> IngestionJobSummary | None:
        job_uuid = _parse_uuid(job_id)
        if job_uuid is None:
            return None
        async with self._session_factory() as session:
            row = await session.get(IngestionJobRecord, job_uuid)
            return _to_job_model(row) if row is not None else None

    async def record_dead_letter(
        self,
        *,
        job_id: str,
        site_id: str,
        source_partner_id: str,
        payload_sha256: str,
        raw_payload: dict[str, Any],
        error_message: str,
        attempt_count: int,
    ) -> DeadLetterItem:
        now = datetime.now(UTC)
        row = DeadLetterRecord(
            dlq_id=uuid4(),
            job_id=job_id,
            site_id=site_id,
            source_partner_id=source_partner_id,
            payload_sha256=payload_sha256,
            raw_payload=raw_payload,
            error_message=error_message,
            attempt_count=attempt_count,
            status="pending",
            created_at=now,
        )
        async with self._session_factory() as session:
            async with session.begin():
                session.add(row)
        return _to_dlq_model(row)

    async def list_dead_letters(
        self,
        *,
        status_filter: str | None = None,
        limit: int = 20,
        offset: int = 0,
    ) -> DeadLetterListResponse:
        async with self._session_factory() as session:
            count_stmt = select(func.count()).select_from(DeadLetterRecord)
            data_stmt = (
                select(DeadLetterRecord)
                .order_by(DeadLetterRecord.created_at.desc())
                .limit(limit)
                .offset(offset)
            )
            if status_filter:
                count_stmt = count_stmt.where(DeadLetterRecord.status == status_filter)
                data_stmt = data_stmt.where(DeadLetterRecord.status == status_filter)

            total = int((await session.execute(count_stmt)).scalar_one())
            rows = (await session.execute(data_stmt)).scalars().all()
            return DeadLetterListResponse(
                items=[_to_dlq_model(r) for r in rows],
                total=total,
                limit=limit,
                offset=offset,
            )

    async def get_dead_letter(self, dlq_id: str) -> DeadLetterItem | None:
        dlq_uuid = _parse_uuid(dlq_id)
        if dlq_uuid is None:
            return None
        async with self._session_factory() as session:
            row = await session.get(DeadLetterRecord, dlq_uuid)
            return _to_dlq_model(row) if row is not None else None

    async def mark_dead_letter_replayed(self, dlq_id: str, *, run_id: str) -> None:
        dlq_uuid = _parse_uuid(dlq_id)
        if dlq_uuid is None:
            return
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.get(DeadLetterRecord, dlq_uuid)
                if row is None:
                    return
                row.status = "replayed"
                row.replayed_run_id = run_id
                row.replayed_at = datetime.now(UTC)

    async def record_audit_event(
        self,
        *,
        event_type: str,
        action: str,
        resource_type: str,
        resource_id: str | None = None,
        actor_id: str = "system",
        outcome: str = "success",
        metadata: dict[str, Any] | None = None,
    ) -> None:
        async with self._session_factory() as session:
            async with session.begin():
                session.add(
                    AuditEventRecord(
                        event_id=uuid4(),
                        event_type=event_type,
                        actor_id=actor_id,
                        resource_type=resource_type,
                        resource_id=resource_id,
                        action=action,
                        outcome=outcome,
                        metadata_json=metadata or {},
                        occurred_at=datetime.now(UTC),
                    )
                )

    async def clear(self) -> None:
        async with self._session_factory() as session:
            async with session.begin():
                await session.execute(delete(DeadLetterRecord))
                await session.execute(delete(IngestionJobRecord))
                await session.execute(delete(AuditEventRecord))
                await session.execute(delete(IngestionRunRecord))
                await session.execute(delete(ClinicalDocumentRecord))
                await session.execute(delete(ObservationRecord))
                await session.execute(delete(ConditionRecord))
                await session.execute(delete(EncounterRecord))
                await session.execute(delete(PatientRecord))
