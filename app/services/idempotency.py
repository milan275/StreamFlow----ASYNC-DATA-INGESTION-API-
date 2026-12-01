import asyncio
import hashlib
import json

from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import ConflictError
from app.models.job import Job
from app.schemas.ingest import RecordIn


def canonical_hash(records: list[RecordIn]) -> str:
    data = [r.model_dump(mode="json") for r in records]
    return hashlib.sha256(
        json.dumps(data, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def file_hash(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def claim_value(job_id: str, payload_hash: str) -> str:
    return f"{job_id}:{payload_hash}"


async def claim(redis: Redis, key: str, value: str, ttl: int) -> bool:
    return bool(await redis.set(f"idem:{key}", value, nx=True, ex=ttl))


async def read_claim(redis: Redis, key: str) -> str | None:
    val = await redis.get(f"idem:{key}")
    return val if isinstance(val, str) else val.decode() if val else None


async def release(redis: Redis, key: str, value: str) -> None:
    current = await redis.get(f"idem:{key}")
    if current == value:
        await redis.delete(f"idem:{key}")


async def find_job(session: AsyncSession, key: str) -> Job | None:
    result = await session.execute(select(Job).where(Job.idempotency_key == key))
    return result.scalar_one_or_none()


async def resolve_replay(session: AsyncSession, key: str, payload_hash: str) -> Job:
    """Return the existing job for this key; raise 409 if the payload differs."""
    job = await find_job(session, key)
    if job is None:
        # concurrent request claimed the key but has not committed yet
        for _ in range(40):
            await asyncio.sleep(0.05)
            job = await find_job(session, key)
            if job is not None:
                break
    if job is None:
        raise ConflictError("idempotency key claimed but job missing")
    if job.payload_hash != payload_hash:
        raise ConflictError("idempotency key already used with a different payload")
    return job
