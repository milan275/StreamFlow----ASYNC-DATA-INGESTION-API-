import json
import uuid
from pathlib import Path

from sqlalchemy import func, select

from app.models.job import Job
from app.models.record import Record
from tests.conftest import make_batch, make_csv, make_record, run_to_terminal, run_worker_once

BATCH_KEY = "worker-key-0001"
CSV_KEY = "csv-worker-key1"


async def test_batch_job_completes(client, db, redis, sessionmaker, settings):
    r = await client.post(
        "/v1/ingest/batch",
        json={"records": make_batch(10)},
        headers={"Idempotency-Key": BATCH_KEY},
    )
    job_id = r.json()["job_id"]

    processed = await run_worker_once(redis, sessionmaker, settings)
    assert processed == job_id

    r = await client.get(f"/v1/jobs/{job_id}")
    body = r.json()
    assert body["status"] == "completed"
    assert body["total_records"] == 10
    assert body["processed_records"] == 10
    assert body["failed_records"] == 0
    assert body["attempts"] == 1
    assert body["finished_at"] is not None

    count = (await db.execute(select(func.count()).select_from(Record))).scalar_one()
    assert count == 10

    state = json.loads(await redis.hget(f"job:{job_id}", "data"))
    assert state["status"] == "completed"
    assert state["processed_records"] == 10


async def test_reprocessing_completed_job_is_noop(client, db, redis, sessionmaker, settings):
    r = await client.post(
        "/v1/ingest/batch",
        json={"records": make_batch(5)},
        headers={"Idempotency-Key": "worker-key-0002"},
    )
    job_id = r.json()["job_id"]
    await run_worker_once(redis, sessionmaker, settings)

    # simulate a duplicate queue entry
    await redis.lpush("sf:queue", job_id)
    await run_worker_once(redis, sessionmaker, settings)

    count = (await db.execute(select(func.count()).select_from(Record))).scalar_one()
    assert count == 5

    r = await client.get(f"/v1/jobs/{job_id}")
    assert r.json()["status"] == "completed"
    assert r.json()["attempts"] == 1


async def test_csv_job_with_bad_rows(client, db, redis, sessionmaker, settings):
    rows = [make_record(i) for i in range(100)]
    for i in (10, 40, 90):
        rows[i]["occurred_at"] = "not-a-date"
    data = make_csv(rows)

    r = await client.post(
        "/v1/ingest/csv",
        files={"file": ("data.csv", data, "text/csv")},
        headers={"Idempotency-Key": CSV_KEY},
    )
    assert r.status_code == 202
    job_id = r.json()["job_id"]

    await run_worker_once(redis, sessionmaker, settings)

    r = await client.get(f"/v1/jobs/{job_id}")
    body = r.json()
    assert body["status"] == "completed_with_errors"
    assert body["failed_records"] == 3
    assert body["processed_records"] == 97
    error_rows = {e["row"] for e in body["errors"]}
    assert error_rows == {12, 42, 92}

    count = (await db.execute(select(func.count()).select_from(Record))).scalar_one()
    assert count == 97

    # csv file removed after completion
    assert not (Path(settings.upload_dir) / f"{job_id}.csv").exists()


async def test_extra_columns_become_attributes(client, db, redis, sessionmaker, settings):
    data = make_csv(
        [make_record(0)], header=["external_id", "event_type", "occurred_at", "country"]
    )
    # rebuild with a country value
    lines = data.decode().splitlines()
    lines[1] = lines[1].rsplit(",", 1)[0] + ",IN"
    data = ("\n".join(lines) + "\n").encode()

    r = await client.post(
        "/v1/ingest/csv",
        files={"file": ("data.csv", data, "text/csv")},
        headers={"Idempotency-Key": "csv-attrs-0001"},
    )
    job_id = r.json()["job_id"]
    await run_worker_once(redis, sessionmaker, settings)

    r = await client.get("/v1/records")
    item = r.json()["items"][0]
    assert item["attributes"] == {"country": "IN"}


async def test_stuck_processing_job_requeued_on_startup(client, db, redis, sessionmaker, settings):
    from datetime import timedelta

    from app.models.base import utcnow
    from app.worker.processor import recover_stuck

    r = await client.post(
        "/v1/ingest/batch",
        json={"records": make_batch(5)},
        headers={"Idempotency-Key": "stuck-key-0001"},
    )
    job_id = r.json()["job_id"]

    async with sessionmaker() as session:
        from sqlalchemy import update

        await session.execute(
            update(Job)
            .where(Job.id == uuid.UUID(job_id))
            .values(status="processing", updated_at=utcnow() - timedelta(seconds=600))
        )
        await session.commit()

    async with sessionmaker() as session:
        recovered = await recover_stuck(session, redis, settings)
    assert recovered == 1

    queued = await redis.lrange("sf:queue", 0, -1)
    assert job_id in queued

    # and it can be processed to completion
    status = await run_to_terminal(redis, sessionmaker, settings, job_id)
    assert status == "completed"


async def test_recent_processing_job_not_requeued(client, db, redis, sessionmaker, settings):
    from app.worker.processor import recover_stuck

    r = await client.post(
        "/v1/ingest/batch",
        json={"records": make_batch(5)},
        headers={"Idempotency-Key": "fresh-key-0001"},
    )
    job_id = r.json()["job_id"]

    async with sessionmaker() as session:
        from sqlalchemy import update

        await session.execute(
            update(Job).where(Job.id == uuid.UUID(job_id)).values(status="processing")
        )
        await session.commit()

    async with sessionmaker() as session:
        recovered = await recover_stuck(session, redis, settings)
    assert recovered == 0
