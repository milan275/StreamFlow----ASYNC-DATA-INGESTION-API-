import json
import uuid
from typing import Any

from redis.asyncio import Redis

from app.models.job import Job

TERMINAL = ("completed", "completed_with_errors", "failed")


def key(job_id: uuid.UUID | str) -> str:
    return f"job:{job_id}"


def snapshot(job: Job) -> dict[str, Any]:
    return {
        "job_id": str(job.id),
        "type": job.type,
        "status": job.status,
        "total_records": job.total_records,
        "processed_records": job.processed_records,
        "failed_records": job.failed_records,
        "attempts": job.attempts,
        "errors": job.errors or [],
        "created_at": job.created_at.isoformat() if job.created_at else None,
        "started_at": job.started_at.isoformat() if job.started_at else None,
        "finished_at": job.finished_at.isoformat() if job.finished_at else None,
    }


async def save(redis: Redis, job: Job, ttl: int | None = None) -> None:
    k = key(job.id)
    mapping = {"data": json.dumps(snapshot(job))}
    await redis.hset(k, mapping=mapping)  # type: ignore[arg-type]
    if job.status in TERMINAL:
        await redis.expire(k, ttl or 86400)


async def get(redis: Redis, job_id: uuid.UUID | str) -> dict[str, Any] | None:
    raw = await redis.hget(key(job_id), "data")
    if raw is None:
        return None
    return json.loads(raw)  # type: ignore[no-any-return]


async def delete(redis: Redis, job_id: uuid.UUID | str) -> None:
    await redis.delete(key(job_id))
