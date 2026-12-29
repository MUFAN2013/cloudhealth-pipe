"""FHIR R4 input schemas and internal normalized clinical domain models."""

from datetime import date
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class FhirIdentifier(BaseModel):
    """Minimal FHIR R4 Identifier representation."""

    model_config = ConfigDict(extra="ignore")

    system: str | None = None
    value: str | None = None


class FhirHumanName(BaseModel):
    """Minimal FHIR R4 HumanName representation."""

    model_config = ConfigDict(extra="ignore")

    use: str | None = None
    family: str | None = None
    given: list[str] = Field(default_factory=list)


class FhirPatient(BaseModel):
    """Strict Pydantic v2 schema for inbound FHIR R4 Patient resources."""

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    resource_type: Literal["Patient"] = Field(alias="resourceType")
    id: str = Field(min_length=1)
    active: bool = True
    identifier: list[FhirIdentifier] = Field(default_factory=list)
    name: list[FhirHumanName] = Field(default_factory=list)
    gender: Literal["male", "female", "other", "unknown"] = "unknown"
    birth_date: date | None = Field(default=None, alias="birthDate")


class FhirBundleEntry(BaseModel):
    """Single entry inside a FHIR R4 Bundle."""

    model_config = ConfigDict(extra="ignore")

    resource: FhirPatient


class FhirBundle(BaseModel):
    """Strict Pydantic v2 schema for inbound FHIR R4 Bundle payloads."""

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    resource_type: Literal["Bundle"] = Field(alias="resourceType")
    id: str | None = None
    type: str = "collection"
    entry: list[FhirBundleEntry] = Field(default_factory=list)


class NormalizedPatient(BaseModel):
    """Canonical internal representation stored for downstream analytics."""

    patient_id: str
    mrn: str | None = None
    first_name: str | None = None
    last_name: str | None = None
    gender: str
    birth_date: date | None = None
    active: bool = True


class IngestResponse(BaseModel):
    """Summary returned after ingesting a FHIR R4 Bundle."""

    status: Literal["accepted"] = "accepted"
    processed_count: int
    created_count: int
    updated_count: int
    patient_ids: list[str]
