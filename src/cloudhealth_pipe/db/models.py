"""Normalized SQLAlchemy 2.0 ORM tables for clinical records and audit provenance."""

from datetime import date, datetime
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import (
    Boolean,
    Date,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column

from cloudhealth_pipe.db.base import Base


class PatientRecord(Base):
    """Normalized FHIR R4 Patient demographics."""

    __tablename__ = "patients"
    __table_args__ = (
        Index("ix_patients_last_first", "last_name", "first_name"),
        Index("ix_patients_state_last", "state", "last_name"),
        Index("ix_patients_site_state_last", "site_id", "state", "last_name"),
    )

    patient_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    site_id: Mapped[str] = mapped_column(String(128), default="default-site", index=True)
    mrn: Mapped[str | None] = mapped_column(String(128), index=True)
    first_name: Mapped[str | None] = mapped_column(String(128))
    last_name: Mapped[str | None] = mapped_column(String(128))
    gender: Mapped[str] = mapped_column(String(32), default="unknown")
    birth_date: Mapped[date | None] = mapped_column(Date)
    deceased: Mapped[bool] = mapped_column(Boolean, default=False)
    city: Mapped[str | None] = mapped_column(String(128))
    state: Mapped[str | None] = mapped_column(String(64), index=True)
    postal_code: Mapped[str | None] = mapped_column(String(32))
    active: Mapped[bool] = mapped_column(Boolean, default=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class EncounterRecord(Base):
    """Normalized FHIR R4 Encounter visits linked to a patient."""

    __tablename__ = "encounters"
    __table_args__ = (Index("ix_encounters_patient_start", "patient_id", "start_time"),)

    encounter_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    patient_id: Mapped[str | None] = mapped_column(
        String(128),
        ForeignKey("patients.patient_id", ondelete="CASCADE"),
        index=True,
    )
    status: Mapped[str] = mapped_column(String(64), default="unknown")
    encounter_class: Mapped[str | None] = mapped_column(String(64))
    type_code: Mapped[str | None] = mapped_column(String(64))
    type_display: Mapped[str | None] = mapped_column(String(256))
    start_time: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    end_time: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    provider_name: Mapped[str | None] = mapped_column(String(256))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class ConditionRecord(Base):
    """Normalized FHIR R4 Condition / Diagnosis records."""

    __tablename__ = "conditions"
    __table_args__ = (
        Index("ix_conditions_patient_status", "patient_id", "clinical_status"),
        Index("ix_conditions_patient_code", "patient_id", "code"),
    )

    condition_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    patient_id: Mapped[str | None] = mapped_column(
        String(128),
        ForeignKey("patients.patient_id", ondelete="CASCADE"),
        index=True,
    )
    encounter_id: Mapped[str | None] = mapped_column(String(128), index=True)
    clinical_status: Mapped[str | None] = mapped_column(String(64))
    verification_status: Mapped[str | None] = mapped_column(String(64))
    code_system: Mapped[str | None] = mapped_column(String(256))
    code: Mapped[str | None] = mapped_column(String(64), index=True)
    display: Mapped[str | None] = mapped_column(String(512))
    onset_time: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    abatement_time: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    recorded_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class ObservationRecord(Base):
    """Normalized FHIR R4 Observation (vitals, labs, surveys)."""

    __tablename__ = "observations"
    __table_args__ = (
        Index("ix_observations_patient_effective", "patient_id", "effective_time"),
        Index("ix_observations_patient_code", "patient_id", "code"),
    )

    observation_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    patient_id: Mapped[str | None] = mapped_column(
        String(128),
        ForeignKey("patients.patient_id", ondelete="CASCADE"),
        index=True,
    )
    encounter_id: Mapped[str | None] = mapped_column(String(128), index=True)
    status: Mapped[str] = mapped_column(String(64), default="unknown")
    category: Mapped[str | None] = mapped_column(String(128), index=True)
    code_system: Mapped[str | None] = mapped_column(String(256))
    code: Mapped[str | None] = mapped_column(String(64), index=True)
    display: Mapped[str | None] = mapped_column(String(512))
    effective_time: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), index=True
    )
    value_numeric: Mapped[float | None] = mapped_column(Float)
    value_unit: Mapped[str | None] = mapped_column(String(64))
    value_text: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class ClinicalDocumentRecord(Base):
    """Unstructured clinical documents (e.g., synthetic CCDAs) staged for AI extraction & RAG."""

    __tablename__ = "clinical_documents"
    __table_args__ = (Index("ix_clinical_docs_patient_type", "patient_id", "doc_type"),)

    document_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    patient_id: Mapped[str | None] = mapped_column(
        String(128),
        ForeignKey("patients.patient_id", ondelete="CASCADE"),
        index=True,
    )
    doc_type: Mapped[str] = mapped_column(String(64), default="ccda")
    source_file: Mapped[str | None] = mapped_column(String(512))
    content_sha256: Mapped[str] = mapped_column(String(64), index=True)
    raw_text: Mapped[str] = mapped_column(Text)
    metadata_json: Mapped[dict[str, Any]] = mapped_column(JSONB, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class IngestionRunRecord(Base):
    """Immutable provenance record for every FHIR bundle ingestion run."""

    __tablename__ = "ingestion_runs"

    run_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    bundle_id: Mapped[str | None] = mapped_column(String(128))
    site_id: Mapped[str] = mapped_column(String(128), default="default-site", index=True)
    source_partner_id: Mapped[str] = mapped_column(String(128), default="synthea", index=True)
    payload_sha256: Mapped[str] = mapped_column(String(64), index=True)
    schema_version: Mapped[str] = mapped_column(String(32), default="fhir-r4-v1")
    status: Mapped[str] = mapped_column(String(32), default="completed")
    processed_count: Mapped[int] = mapped_column(Integer, default=0)
    created_count: Mapped[int] = mapped_column(Integer, default=0)
    updated_count: Mapped[int] = mapped_column(Integer, default=0)
    skipped_count: Mapped[int] = mapped_column(Integer, default=0)
    error_count: Mapped[int] = mapped_column(Integer, default=0)
    errors_json: Mapped[list[str]] = mapped_column(JSONB, default=list)
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), index=True
    )
    completed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class AuditEventRecord(Base):
    """Append-only HIPAA/NCQA audit log of ingestion and patient-data access events."""

    __tablename__ = "audit_events"

    event_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    event_type: Mapped[str] = mapped_column(String(64), index=True)
    actor_id: Mapped[str] = mapped_column(String(128), default="system")
    resource_type: Mapped[str] = mapped_column(String(64))
    resource_id: Mapped[str | None] = mapped_column(String(128), index=True)
    action: Mapped[str] = mapped_column(String(64))
    outcome: Mapped[str] = mapped_column(String(32), default="success")
    metadata_json: Mapped[dict[str, Any]] = mapped_column(JSONB, default=dict)
    occurred_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), index=True
    )


class IngestionJobRecord(Base):
    """Status tracker for asynchronously queued FHIR ingestion jobs."""

    __tablename__ = "ingestion_jobs"

    job_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    site_id: Mapped[str] = mapped_column(String(128), default="default-site", index=True)
    source_partner_id: Mapped[str] = mapped_column(String(128), default="synthea")
    payload_sha256: Mapped[str] = mapped_column(String(64), index=True)
    status: Mapped[str] = mapped_column(String(32), default="queued", index=True)
    attempt_count: Mapped[int] = mapped_column(Integer, default=0)
    run_id: Mapped[str | None] = mapped_column(String(64))
    dlq_id: Mapped[str | None] = mapped_column(String(64))
    last_error: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class DeadLetterRecord(Base):
    """Durable Dead-Letter Queue (DLQ) entry for poison-pill or exhausted-retry payloads."""

    __tablename__ = "dead_letter_messages"

    dlq_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    job_id: Mapped[str] = mapped_column(String(64), index=True)
    site_id: Mapped[str] = mapped_column(String(128), default="default-site", index=True)
    source_partner_id: Mapped[str] = mapped_column(String(128), default="synthea")
    payload_sha256: Mapped[str] = mapped_column(String(64), index=True)
    raw_payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    error_message: Mapped[str] = mapped_column(Text)
    attempt_count: Mapped[int] = mapped_column(Integer, default=1)
    status: Mapped[str] = mapped_column(String(32), default="pending", index=True)
    replayed_run_id: Mapped[str | None] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), index=True
    )
    replayed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
