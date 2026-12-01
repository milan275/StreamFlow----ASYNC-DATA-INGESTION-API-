import contextlib
import os
import uuid
from collections.abc import AsyncIterator
from datetime import timedelta
from typing import Any

import structlog
from redis.asyncio import Redis
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import Settings
from app.models.base import utcnow
from app.models.job import TERMINAL_STATUSES, Job
from app.services import job_store
from app.services.csv_parser import iter_rows, validate_row
from app.services.records import bulk_insert, record_dict
from app.worker import retry
from app.worker.queue import QUEUE, push_dead, schedule_retry

log = structlog.get_logger()

Row = tuple[int, dict[str, Any] | None, list[dict[str, Any]]]


async def _stream_batch_rows(job: Job) -> AsyncIterator[Row]:
    # payload is stored as json, so re-validate to get datetimes back
    for i, row in enumerate(job.payload or [], start=2):
        valid, errors = validate_row(i, row)
        yield i, valid, errors


async def _stream_csv_rows(job: Job) -> AsyncIterator[Row]:
    if not job.file_path:
        raise FileNotFoundError(job.file_path or "")
    async for item in iter_rows(job.file_path):
        yield item


def _delete_file(path: str) -> None:
    with contextlib.suppress(OSError):
        os.remove(path)


async def _fail(
    session: AsyncSession,
    redis: Redis,
    settings: Settings,
    job: Job,
    message: str,
    dead: bool,
) -> None:
    job.status = "failed"
    job.finished_at = utcnow()
    job.last_error = message
    await session.commit()
    await job_store.save(redis, job, ttl=settings.job_state_ttl_seconds)
    if dead:
        await push_dead(redis, str(job.id))
    log.error("job.failed", job_id=str(job.id), error=message, dead_letter=dead)


async def _run_attempt(session: AsyncSession, redis: Redis, settings: Settings, job: Job) -> None:
    job.status = "processing"
    job.attempts += 1
    if job.started_at is None:
        job.started_at = utcnow()
    await session.commit()
    await job_store.save(redis, job)
    log.info("job.started", job_id=str(job.id), attempt=job.attempts)

    errors: list[dict[str, Any]] = []
    processed = 0
    failed = 0
    total = 0
    chunk: list[dict[str, Any]] = []

    async def flush() -> None:
        nonlocal processed
        inserted = await bulk_insert(session, chunk)
        processed += max(inserted, 0)
        job.processed_records = processed
        await session.commit()
        await job_store.save(redis, job)
        chunk.clear()

    rows = _stream_batch_rows(job) if job.type == "batch" else _stream_csv_rows(job)
    async for _row_num, row, row_errors in rows:
        total += 1
        if row_errors:
            failed += 1
            errors.extend(row_errors)
        elif row is not None:
            chunk.append(
                record_dict(
                    job.id,
                    row["external_id"],
                    row["event_type"],
                    row["occurred_at"],
                    row.get("value"),
                    row.get("attributes"),
                )
            )
            if len(chunk) >= settings.worker_chunk_size:
                await flush()
    if chunk:
        await flush()

    job.total_records = total
    job.processed_records = processed
    job.failed_records = failed
    job.errors = errors[:200]
    job.status = "completed" if failed == 0 else "completed_with_errors"
    job.finished_at = utcnow()
    await session.commit()
    await job_store.save(redis, job, ttl=settings.job_state_ttl_seconds)
    if job.file_path:
        _delete_file(job.file_path)
    log.info(
        "job.completed",
        job_id=str(job.id),
        status=job.status,
        total=total,
        processed=processed,
        failed=failed,
    )


async def process_job(
    session: AsyncSession, redis: Redis, settings: Settings, job_id: str | uuid.UUID
) -> None:
    job = await session.get(Job, uuid.UUID(str(job_id)))
    if job is None:
        log.warning("job.missing", job_id=str(job_id))
        return
    if job.status in TERMINAL_STATUSES:
        return

    try:
        await _run_attempt(session, redis, settings, job)
    except Exception as exc:
        await session.rollback()
        fresh = await session.get(Job, uuid.UUID(str(job_id)))
        if fresh is None:
            return
        message = f"{type(exc).__name__}: {exc}"
        if retry.is_fatal(exc):
            await _fail(session, redis, settings, fresh, message, dead=False)
        elif fresh.attempts >= settings.max_attempts:
            await _fail(session, redis, settings, fresh, message, dead=True)
        else:
            fresh.status = "retrying"
            fresh.last_error = message
            await session.commit()
            await job_store.save(redis, fresh)
            delay = retry.backoff(
                fresh.attempts, settings.retry_base_seconds, settings.retry_max_seconds
            )
            await schedule_retry(redis, str(fresh.id), delay)
            log.warning(
                "job.retry_scheduled",
                job_id=str(fresh.id),
                attempt=fresh.attempts,
                delay=round(delay, 2),
                error=message,
            )


async def recover_stuck(session: AsyncSession, redis: Redis, settings: Settings) -> int:
    cutoff = utcnow() - timedelta(seconds=settings.stuck_job_seconds)
    result = await session.execute(
        select(Job.id).where(Job.status == "processing", Job.updated_at < cutoff)
    )
    ids = [row[0] for row in result.all()]
    for job_id in ids:
        await session.execute(
            update(Job).where(Job.id == job_id).values(status="queued", updated_at=utcnow())
        )
        await redis.lpush(QUEUE, str(job_id))
    if ids:
        await session.commit()
        log.info("worker.recovered", count=len(ids))
    return len(ids)
