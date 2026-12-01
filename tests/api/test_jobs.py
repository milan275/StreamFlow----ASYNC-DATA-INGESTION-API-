import uuid

from tests.conftest import make_batch

KEY = "jobs-key-00001"


async def create_job(client, n=3, key=KEY):
    r = await client.post(
        "/v1/ingest/batch",
        json={"records": make_batch(n)},
        headers={"Idempotency-Key": key},
    )
    assert r.status_code == 202
    return r.json()["job_id"]


async def test_get_job_redis_hit(client, db):
    job_id = await create_job(client)
    r = await client.get(f"/v1/jobs/{job_id}")
    assert r.status_code == 200
    body = r.json()
    assert body["job_id"] == job_id
    assert body["type"] == "batch"
    assert body["status"] == "queued"
    assert body["total_records"] == 3


async def test_get_job_falls_back_to_postgres(client, db, redis):
    job_id = await create_job(client)
    await redis.delete(f"job:{job_id}")
    r = await client.get(f"/v1/jobs/{job_id}")
    assert r.status_code == 200
    assert r.json()["job_id"] == job_id


async def test_get_unknown_job_404(client, db):
    r = await client.get(f"/v1/jobs/{uuid.uuid4()}")
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "job_not_found"


async def test_get_invalid_uuid_422(client, db):
    r = await client.get("/v1/jobs/not-a-uuid")
    assert r.status_code == 422
    assert r.json()["error"]["code"] == "validation_error"


async def test_list_jobs_pagination(client, db):
    for i in range(5):
        await create_job(client, key=f"jobs-key-{i:08d}")
    r = await client.get("/v1/jobs?page=2&page_size=2")
    assert r.status_code == 200
    body = r.json()
    assert body["page"] == 2
    assert body["page_size"] == 2
    assert body["total"] == 5
    assert body["pages"] == 3
    assert len(body["items"]) == 2


async def test_list_jobs_sorted_desc(client, db):
    first = await create_job(client, key="jobs-aaaaaaaa")
    second = await create_job(client, key="jobs-bbbbbbbb")
    r = await client.get("/v1/jobs")
    items = r.json()["items"]
    assert items[0]["job_id"] == second
    assert items[-1]["job_id"] == first


async def test_list_jobs_filter_status(client, db):
    await create_job(client, key="jobs-filter1")
    await create_job(client, key="jobs-filter2")
    r = await client.get("/v1/jobs?status=queued")
    assert all(j["status"] == "queued" for j in r.json()["items"])
    r = await client.get("/v1/jobs?status=completed")
    assert r.json()["items"] == []


async def test_list_jobs_filter_type(client, db):
    await create_job(client, key="jobs-type1")
    r = await client.get("/v1/jobs?type=batch")
    assert r.json()["total"] == 1
    r = await client.get("/v1/jobs?type=csv")
    assert r.json()["total"] == 0


async def test_pagination_bounds_422(client, db):
    for q in ("page=0", "page=-1", "page_size=0", "page_size=101", "page_size=500"):
        r = await client.get(f"/v1/jobs?{q}")
        assert r.status_code == 422, q


async def test_page_past_end_returns_empty(client, db):
    await create_job(client, key="jobs-pageend")
    r = await client.get("/v1/jobs?page=10")
    assert r.status_code == 200
    assert r.json()["items"] == []
