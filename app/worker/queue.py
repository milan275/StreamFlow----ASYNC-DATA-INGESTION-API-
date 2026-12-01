import time
from typing import cast

from redis.asyncio import Redis

QUEUE = "sf:queue"
DELAYED = "sf:delayed"
DEAD = "sf:dead"


async def enqueue(redis: Redis, job_id: str) -> None:
    await redis.lpush(QUEUE, job_id)


async def dequeue(redis: Redis, timeout: int = 2) -> str | None:
    item = await redis.brpop(QUEUE, timeout=timeout)
    if item is None:
        return None
    return item[1] if isinstance(item[1], str) else item[1].decode()


async def schedule_retry(redis: Redis, job_id: str, delay: float) -> None:
    await redis.zadd(DELAYED, {job_id: time.time() + delay})


async def promote_due(redis: Redis) -> int:
    now = time.time()
    due = await redis.zrangebyscore(DELAYED, "-inf", now, start=0, num=10)
    promoted = 0
    for member in due:
        job_id = member.decode() if isinstance(member, bytes) else member
        if await redis.zrem(DELAYED, cast(str, job_id)):
            await redis.lpush(QUEUE, cast(str, job_id))
            promoted += 1
    return promoted


async def push_dead(redis: Redis, job_id: str) -> None:
    await redis.lpush(DEAD, job_id)
