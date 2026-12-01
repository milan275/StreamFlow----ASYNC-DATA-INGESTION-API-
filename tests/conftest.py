import os
import tempfile
from pathlib import Path
from typing import Any

import pytest
from fakeredis import FakeAsyncRedis
from httpx import ASGITransport, AsyncClient
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

TMP = Path(tempfile.mkdtemp(prefix="sf-test-"))
DB_PATH = TMP / "test.db"
UPLOAD_DIR = TMP / "uploads"
UPLOAD_DIR.mkdir(exist_ok=True)

os.environ["DATABASE_URL"] = f"sqlite+aiosqlite:///{DB_PATH}"
os.environ["REDIS_URL"] = "redis://localhost:6379/0"
os.environ["UPLOAD_DIR"] = str(UPLOAD_DIR)
os.environ["MAX_CSV_BYTES"] = "65536"
os.environ["WORKER_CHUNK_SIZE"] = "3"
os.environ["LOG_JSON"] = "false"

from app.config import get_settings  # noqa: E402
from app.models import Base  # noqa: E402


@pytest.fixture(scope="session")
async def engine():
    eng = create_async_engine(
        f"sqlite+aiosqlite:///{DB_PATH}",
        connect_args={"timeout": 30},
    )

    @event.listens_for(eng.sync_engine, "connect")
    def set_pragma(dbapi_conn, _record):
        cursor = dbapi_conn.cursor()
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.execute("PRAGMA busy_timeout=30000")
        cursor.close()

    if DB_PATH.exists():
        DB_PATH.unlink()
    async with eng.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield eng
    await eng.dispose()


@pytest.fixture(scope="session")
def sessionmaker(engine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)


@pytest.fixture
async def db(sessionmaker) -> AsyncSession:
    async with sessionmaker() as session:
        yield session
        await session.rollback()
        for table in ("records", "jobs"):
            await session.execute(text(f"DELETE FROM {table}"))
        await session.commit()


@pytest.fixture
async def redis() -> FakeAsyncRedis:
    r = FakeAsyncRedis(decode_responses=True)
    await r.flushall()
    yield r
    await r.flushall()
    await r.aclose()


@pytest.fixture
def settings():
    get_settings.cache_clear()
    s = get_settings()
    yield s
    get_settings.cache_clear()


@pytest.fixture
async def app(redis, sessionmaker, settings):
    from app.main import create_app

    application = create_app()
    application.state.sessionmaker = sessionmaker
    application.state.redis = redis
    return application


@pytest.fixture
async def client(app) -> AsyncClient:
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


def make_record(i: int = 0, **overrides: Any) -> dict:
    rec = {
        "external_id": f"evt-{i:04d}",
        "event_type": "PAGE_VIEW ",
        "occurred_at": "2026-01-15T10:30:00Z",
        "value": float(i),
        "attributes": {"user": f"u{i}"},
    }
    rec.update(overrides)
    return rec


def make_batch(n: int, invalid_at: int | None = None) -> list[dict]:
    records = []
    for i in range(n):
        if i == invalid_at:
            records.append(make_record(i, occurred_at="2026-01-15T10:30:00"))
        else:
            records.append(make_record(i))
    return records


def make_csv(rows: list[dict], header: list[str] | None = None) -> bytes:
    cols = header or ["external_id", "event_type", "occurred_at", "value", "country"]
    lines = [",".join(cols)]
    for r in rows:
        lines.append(",".join(str(r.get(c, "")) for c in cols))
    return ("\n".join(lines) + "\n").encode()


async def run_worker_once(redis, sessionmaker, settings) -> str | None:
    from app.worker.processor import process_job
    from app.worker.queue import dequeue, promote_due

    await promote_due(redis)
    job_id = await dequeue(redis, timeout=0)
    if job_id is None:
        return None
    async with sessionmaker() as session:
        await process_job(session, redis, settings, job_id)
    return job_id


TERMINAL = ("completed", "completed_with_errors", "failed")


async def run_to_terminal(redis, sessionmaker, settings, job_id: str, tries: int = 8) -> str | None:
    # retries are scheduled with real delays, so force them due each round
    import json

    from app.worker.processor import process_job
    from app.worker.queue import DELAYED, promote_due

    status = None
    for _ in range(tries):
        async with sessionmaker() as session:
            await process_job(session, redis, settings, job_id)
        raw = await redis.hget(f"job:{job_id}", "data")
        status = json.loads(raw)["status"] if raw else None
        if status in TERMINAL:
            return status
        await redis.zadd(DELAYED, {job_id: 0})
        await promote_due(redis)
    return status
