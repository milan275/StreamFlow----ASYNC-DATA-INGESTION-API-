import uuid
from datetime import datetime
from typing import Any, cast

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.record import Record


def record_dict(
    job_id: uuid.UUID,
    external_id: str,
    event_type: str,
    occurred_at: datetime,
    value: float | None,
    attributes: dict[str, Any] | None,
) -> dict[str, Any]:
    return {
        "job_id": job_id,
        "external_id": external_id,
        "event_type": event_type,
        "occurred_at": occurred_at,
        "value": value,
        "attributes": attributes or {},
    }


async def bulk_insert(session: AsyncSession, rows: list[dict[str, Any]]) -> int:
    """Insert rows, skipping any that already exist (external_id + event_type)."""
    if not rows:
        return 0
    dialect = session.bind.dialect.name if session.bind is not None else ""
    stmt: Any
    if dialect == "postgresql":
        stmt = pg_insert(Record).values(rows)
        stmt = stmt.on_conflict_do_nothing(index_elements=["external_id", "event_type"])
    else:
        stmt = sqlite_insert(Record).values(rows)
        stmt = stmt.on_conflict_do_nothing(index_elements=["external_id", "event_type"])
    result = await session.execute(stmt)
    return cast(int, getattr(result, "rowcount", 0) or 0)


async def list_records(
    session: AsyncSession,
    *,
    job_id: uuid.UUID | None = None,
    event_type: str | None = None,
    occurred_from: datetime | None = None,
    occurred_to: datetime | None = None,
    offset: int = 0,
    limit: int = 20,
) -> tuple[list[Record], int]:
    q = select(Record).order_by(Record.occurred_at.desc(), Record.id)
    count_q = select(func.count()).select_from(Record)
    if job_id is not None:
        q = q.where(Record.job_id == job_id)
        count_q = count_q.where(Record.job_id == job_id)
    if event_type:
        q = q.where(Record.event_type == event_type)
        count_q = count_q.where(Record.event_type == event_type)
    if occurred_from is not None:
        q = q.where(Record.occurred_at >= occurred_from)
        count_q = count_q.where(Record.occurred_at >= occurred_from)
    if occurred_to is not None:
        q = q.where(Record.occurred_at <= occurred_to)
        count_q = count_q.where(Record.occurred_at <= occurred_to)
    total = (await session.execute(count_q)).scalar_one()
    rows = (await session.execute(q.offset(offset).limit(limit))).scalars().all()
    return list(rows), total
