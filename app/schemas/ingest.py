import math
from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field, field_validator


class RecordIn(BaseModel):
    external_id: str = Field(min_length=1, max_length=128)
    event_type: str = Field(min_length=1, max_length=64)
    occurred_at: datetime
    value: float | None = None
    attributes: dict[str, str | int | float | bool | None] | None = None

    @field_validator("external_id")
    @classmethod
    def external_id_not_blank(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("external_id must not be blank")
        return v

    @field_validator("event_type")
    @classmethod
    def normalize_event_type(cls, v: str) -> str:
        v = v.strip().lower()
        if not v:
            raise ValueError("event_type must not be blank")
        return v

    @field_validator("occurred_at")
    @classmethod
    def must_be_tz_aware(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            raise ValueError("occurred_at must include a timezone")
        return v

    @field_validator("value")
    @classmethod
    def value_must_be_finite(cls, v: float | None) -> float | None:
        if v is not None and not math.isfinite(v):
            raise ValueError("value must be finite")
        return v

    @field_validator("attributes")
    @classmethod
    def at_most_20_attributes(cls, v: dict[str, Any] | None) -> dict[str, Any] | None:
        if v is not None and len(v) > 20:
            raise ValueError("at most 20 attribute keys allowed")
        return v


class BatchIngestRequest(BaseModel):
    records: list[RecordIn] = Field(min_length=1)


class JobAccepted(BaseModel):
    job_id: str
    status: str
    total_records: int | None = None
