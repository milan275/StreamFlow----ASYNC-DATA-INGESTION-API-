import uuid
from datetime import datetime

from fastapi import APIRouter, Query

from app.deps import DbSession, Pagination
from app.schemas.common import Page
from app.schemas.records import RecordOut
from app.services.records import list_records

router = APIRouter(prefix="/records", tags=["records"])


@router.get("")
async def list_records_endpoint(
    session: DbSession,
    paging: Pagination,
    job_id: uuid.UUID | None = Query(default=None),
    event_type: str | None = Query(default=None),
    occurred_from: datetime | None = Query(default=None),
    occurred_to: datetime | None = Query(default=None),
) -> Page[RecordOut]:
    rows, total = await list_records(
        session,
        job_id=job_id,
        event_type=event_type,
        occurred_from=occurred_from,
        occurred_to=occurred_to,
        offset=paging.offset,
        limit=paging.page_size,
    )
    items = [
        RecordOut(
            id=r.id,
            job_id=r.job_id,
            external_id=r.external_id,
            event_type=r.event_type,
            occurred_at=r.occurred_at,
            value=r.value,
            attributes=r.attributes or {},
            created_at=r.created_at,
        )
        for r in rows
    ]
    return Page.build(items, total, paging.page, paging.page_size)
