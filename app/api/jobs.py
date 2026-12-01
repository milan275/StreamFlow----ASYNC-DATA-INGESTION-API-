import uuid
from datetime import datetime
from typing import Any

from fastapi import APIRouter, Query
from sqlalchemy import func, select

from app.core.errors import NotFoundError
from app.deps import DbSession, Pagination, RedisDep
from app.models.job import Job
from app.schemas.common import Page
from app.schemas.jobs import JobOut, RowError
from app.services import job_store

router = APIRouter(prefix="/jobs", tags=["jobs"])

MAX_ERRORS = 100


def job_out(job: Job) -> JobOut:
    raw_errors = job.errors or []
    truncated = len(raw_errors) > MAX_ERRORS
    return JobOut(
        job_id=str(job.id),
        type=job.type,
        status=job.status,
        total_records=job.total_records,
        processed_records=job.processed_records,
        failed_records=job.failed_records,
        attempts=job.attempts,
        errors=[RowError(**e) for e in raw_errors[:MAX_ERRORS]],
        errors_truncated=truncated,
        created_at=job.created_at,
        started_at=job.started_at,
        finished_at=job.finished_at,
    )


def hash_to_out(data: dict[str, Any]) -> JobOut:
    raw_errors = data.get("errors") or []
    truncated = len(raw_errors) > MAX_ERRORS
    return JobOut(
        job_id=data["job_id"],
        type=data["type"],
        status=data["status"],
        total_records=data.get("total_records"),
        processed_records=data.get("processed_records", 0),
        failed_records=data.get("failed_records", 0),
        attempts=data.get("attempts", 0),
        errors=[RowError(**e) for e in raw_errors[:MAX_ERRORS]],
        errors_truncated=truncated,
        created_at=_parse_dt(data.get("created_at")),
        started_at=_parse_dt(data.get("started_at")),
        finished_at=_parse_dt(data.get("finished_at")),
    )


def _parse_dt(v: str | None) -> datetime | None:
    if v is None:
        return None
    return datetime.fromisoformat(v)


@router.get("/{job_id}")
async def get_job(job_id: uuid.UUID, session: DbSession, redis: RedisDep) -> JobOut:
    state = await job_store.get(redis, job_id)
    if state is not None:
        return hash_to_out(state)
    job = await session.get(Job, job_id)
    if job is None:
        raise NotFoundError("job not found")
    return job_out(job)


@router.get("")
async def list_jobs(
    session: DbSession,
    paging: Pagination,
    status: str | None = Query(default=None),
    type: str | None = Query(default=None),
) -> Page[JobOut]:
    q = select(Job).order_by(Job.created_at.desc())
    count_q = select(func.count()).select_from(Job)
    if status:
        q = q.where(Job.status == status)
        count_q = count_q.where(Job.status == status)
    if type:
        q = q.where(Job.type == type)
        count_q = count_q.where(Job.type == type)
    total = (await session.execute(count_q)).scalar_one()
    rows = (await session.execute(q.offset(paging.offset).limit(paging.page_size))).scalars().all()
    return Page.build([job_out(j) for j in rows], total, paging.page, paging.page_size)
