import asyncio
import os
import uuid
from collections.abc import Callable
from pathlib import Path

from redis.asyncio import Redis
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import Settings
from app.core.errors import InvalidInputError
from app.models.job import Job
from app.schemas.ingest import RecordIn
from app.services import idempotency, job_store
from app.worker.queue import enqueue


async def _create_job(
    session: AsyncSession,
    redis: Redis,
    settings: Settings,
    key: str,
    payload_hash: str,
    build_job: Callable[[uuid.UUID], Job],
) -> tuple[Job, bool]:
    job_id = uuid.uuid4()
    claim_val = idempotency.claim_value(str(job_id), payload_hash)
    claimed = await idempotency.claim(redis, key, claim_val, settings.idempotency_ttl_seconds)

    if not claimed:
        return await idempotency.resolve_replay(session, key, payload_hash), True

    job = build_job(job_id)
    session.add(job)
    try:
        await session.flush()
    except IntegrityError:
        # redis lost the key earlier; the unique constraint is the backstop
        await session.rollback()
        await idempotency.release(redis, key, claim_val)
        return await idempotency.resolve_replay(session, key, payload_hash), True

    await job_store.save(redis, job, ttl=settings.job_state_ttl_seconds)
    await enqueue(redis, str(job.id))
    return job, False


async def create_batch_job(
    session: AsyncSession,
    redis: Redis,
    settings: Settings,
    key: str,
    records: list[RecordIn],
) -> tuple[Job, bool]:
    if len(records) > settings.max_batch_size:
        raise InvalidInputError("batch too large", {"max_batch_size": settings.max_batch_size})
    payload_hash = idempotency.canonical_hash(records)
    payload = [r.model_dump(mode="json") for r in records]

    def build(job_id: uuid.UUID) -> Job:
        return Job(
            id=job_id,
            idempotency_key=key,
            payload_hash=payload_hash,
            type="batch",
            status="queued",
            total_records=len(records),
            payload=payload,
        )

    return await _create_job(session, redis, settings, key, payload_hash, build)


async def create_csv_job(
    session: AsyncSession,
    redis: Redis,
    settings: Settings,
    key: str,
    file_bytes: bytes,
) -> tuple[Job, bool]:
    payload_hash = idempotency.file_hash(file_bytes)
    upload_dir = Path(settings.upload_dir)

    def build(job_id: uuid.UUID) -> Job:
        file_path = upload_dir / f"{job_id}.csv"
        return Job(
            id=job_id,
            idempotency_key=key,
            payload_hash=payload_hash,
            type="csv",
            status="queued",
            file_path=str(file_path),
        )

    job, replay = await _create_job(session, redis, settings, key, payload_hash, build)
    if not replay and job.file_path is not None:
        os.makedirs(upload_dir, exist_ok=True)
        await asyncio.to_thread(Path(job.file_path).write_bytes, file_bytes)
    return job, replay
