import time
import uuid

from sqlalchemy import func, select
from sqlalchemy.exc import OperationalError

import app.worker.processor as processor_mod
from app.models.job import Job
from app.models.record import Record
from tests.conftest import make_batch, run_to_terminal

KEY = "retry-key-00001"


def op_error():
    return OperationalError("insert", {}, Exception("connection reset"))


async def submit(client, n=5, key=KEY):
    r = await client.post(
        "/v1/ingest/batch",
        json={"records": make_batch(n)},
        headers={"Idempotency-Key": key},
    )
    assert r.status_code == 202
    return r.json()["job_id"]


async def test_transient_failure_then_success(
    client, db, redis, sessionmaker, settings, monkeypatch
):
    job_id = await submit(client)
    real_bulk = processor_mod.bulk_insert
    calls = {"n": 0}

    async def flaky(session, rows):
        calls["n"] += 1
        if calls["n"] <= 2:
            raise op_error()
        return await real_bulk(session, rows)

    monkeypatch.setattr(processor_mod, "bulk_insert", flaky)

    status = await run_to_terminal(redis, sessionmaker, settings, job_id)
    assert status == "completed"

    r = await client.get(f"/v1/jobs/{job_id}")
    body = r.json()
    assert body["attempts"] == 3
    assert body["status"] == "completed"

    count = (await db.execute(select(func.count()).select_from(Record))).scalar_one()
    assert count == 5


async def test_permanent_failure_dead_letters(
    client, db, redis, sessionmaker, settings, monkeypatch
):
    job_id = await submit(client, key="retry-key-00002")

    async def always_fails(session, rows):
        raise op_error()

    monkeypatch.setattr(processor_mod, "bulk_insert", always_fails)

    status = await run_to_terminal(redis, sessionmaker, settings, job_id, tries=8)
    assert status == "failed"

    r = await client.get(f"/v1/jobs/{job_id}")
    body = r.json()
    assert body["status"] == "failed"
    assert body["attempts"] == settings.max_attempts

    dead = await redis.lrange("sf:dead", 0, -1)
    assert job_id in dead


async def test_fatal_error_fails_immediately(client, db, redis, sessionmaker, settings):
    job_id = await submit(client, key="retry-key-00003")

    async with sessionmaker() as session:
        job = await session.get(Job, uuid.UUID(job_id))
        job.file_path = "/nonexistent/path.csv"
        job.type = "csv"
        job.payload = None
        await session.commit()

    status = await run_to_terminal(redis, sessionmaker, settings, job_id, tries=1)
    assert status == "failed"

    r = await client.get(f"/v1/jobs/{job_id}")
    body = r.json()
    assert body["attempts"] == 1
    assert body["status"] == "failed"

    dead = await redis.lrange("sf:dead", 0, -1)
    assert job_id not in dead


async def test_retry_scheduled_with_backoff(client, db, redis, sessionmaker, settings, monkeypatch):
    job_id = await submit(client, key="retry-key-00004")

    async def fails_once(session, rows):
        raise op_error()

    monkeypatch.setattr(processor_mod, "bulk_insert", fails_once)

    async with sessionmaker() as session:
        await processor_mod.process_job(session, redis, settings, job_id)

    score = await redis.zscore("sf:delayed", job_id)
    assert score is not None
    # delay is 2s base + jitter, so due between 1 and 3 seconds from now
    assert time.time() < score <= time.time() + 3.5

    r = await client.get(f"/v1/jobs/{job_id}")
    assert r.json()["status"] == "retrying"
