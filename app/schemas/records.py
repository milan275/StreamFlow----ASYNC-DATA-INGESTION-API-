from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel


class RecordOut(BaseModel):
    id: int
    job_id: UUID
    external_id: str
    event_type: str
    occurred_at: datetime
    value: float | None
    attributes: dict[str, Any]
    created_at: datetime | None = None
