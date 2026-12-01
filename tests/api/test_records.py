from tests.conftest import make_batch, run_to_terminal

KEY = "rec-key-000001"


async def ingest_and_process(client, redis, sessionmaker, settings, n=5):
    r = await client.post(
        "/v1/ingest/batch",
        json={"records": make_batch(n)},
        headers={"Idempotency-Key": KEY},
    )
    job_id = r.json()["job_id"]
    status = await run_to_terminal(redis, sessionmaker, settings, job_id)
    assert status == "completed"
    return job_id


async def test_list_records_after_processing(client, db, redis, sessionmaker, settings):
    await ingest_and_process(client, redis, sessionmaker, settings, n=5)
    r = await client.get("/v1/records")
    assert r.status_code == 200
    body = r.json()
    assert body["total"] == 5
    assert len(body["items"]) == 5
    item = body["items"][0]
    assert item["external_id"].startswith("evt-")
    assert item["event_type"] == "page_view"
    idx = int(item["external_id"].split("-")[1])
    assert item["attributes"] == {"user": f"u{idx}"}


async def test_filter_by_event_type(client, db, redis, sessionmaker, settings):
    await ingest_and_process(client, redis, sessionmaker, settings, n=5)
    r = await client.get("/v1/records?event_type=page_view")
    assert r.json()["total"] == 5
    r = await client.get("/v1/records?event_type=click")
    assert r.json()["total"] == 0


async def test_filter_by_job_id(client, db, redis, sessionmaker, settings):
    job_id = await ingest_and_process(client, redis, sessionmaker, settings, n=5)
    r = await client.get(f"/v1/records?job_id={job_id}")
    assert r.json()["total"] == 5


async def test_filter_by_occurred_range(client, db, redis, sessionmaker, settings):
    await ingest_and_process(client, redis, sessionmaker, settings, n=5)
    r = await client.get(
        "/v1/records?occurred_from=2026-01-15T00:00:00Z&occurred_to=2026-01-16T00:00:00Z"
    )
    assert r.json()["total"] == 5
    r = await client.get("/v1/records?occurred_from=2026-02-01T00:00:00Z")
    assert r.json()["total"] == 0


async def test_records_pagination(client, db, redis, sessionmaker, settings):
    await ingest_and_process(client, redis, sessionmaker, settings, n=5)
    r = await client.get("/v1/records?page=1&page_size=2")
    body = r.json()
    assert body["total"] == 5
    assert body["pages"] == 3
    assert len(body["items"]) == 2

    r = await client.get("/v1/records?page_size=0")
    assert r.status_code == 422
    r = await client.get("/v1/records?page_size=101")
    assert r.status_code == 422


async def test_records_sorted_by_occurred_desc(client, db, redis, sessionmaker, settings):
    await ingest_and_process(client, redis, sessionmaker, settings, n=5)
    items = (await client.get("/v1/records")).json()["items"]
    times = [i["occurred_at"] for i in items]
    assert times == sorted(times, reverse=True)
