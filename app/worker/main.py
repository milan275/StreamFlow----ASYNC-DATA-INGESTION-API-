import asyncio
import signal

import structlog
from redis.asyncio import Redis

from app.config import get_settings
from app.db.session import make_engine, make_sessionmaker
from app.logging import setup_logging
from app.worker.processor import process_job, recover_stuck
from app.worker.queue import dequeue, promote_due

log = structlog.get_logger()


async def run(stop: asyncio.Event) -> None:
    settings = get_settings()
    engine = make_engine(settings.database_url)
    sessionmaker = make_sessionmaker(engine)
    redis = Redis.from_url(settings.redis_url, decode_responses=True)

    async with sessionmaker() as session:
        await recover_stuck(session, redis, settings)

    log.info("worker.started")
    while not stop.is_set():
        try:
            await promote_due(redis)
            job_id = await dequeue(redis, timeout=2)
            if job_id is None:
                continue
            async with sessionmaker() as session:
                await process_job(session, redis, settings, job_id)
        except Exception as exc:
            log.error("worker.loop_error", error=f"{type(exc).__name__}: {exc}")

    await redis.aclose()
    await engine.dispose()
    log.info("worker.stopped")


def main() -> None:
    setup_logging()
    stop = asyncio.Event()
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    def request_stop(*_args: object) -> None:
        stop.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, request_stop, sig, None)
        except NotImplementedError:
            signal.signal(sig, request_stop)

    loop.run_until_complete(run(stop))


if __name__ == "__main__":
    main()
