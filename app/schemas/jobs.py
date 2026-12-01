from datetime import datetime

from pydantic import BaseModel

MAX_ERRORS_RETURNED = 100


class RowError(BaseModel):
    row: int
    field: str
    message: str


class JobOut(BaseModel):
    job_id: str
    type: str
    status: str
    total_records: int | None = None
    processed_records: int
    failed_records: int
    attempts: int
    errors: list[RowError] = []
    errors_truncated: bool = False
    created_at: datetime | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None


class JobStatusFilter(BaseModel):
    status: str | None = None
    type: str | None = None
