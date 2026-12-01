import asyncio

from tests.conftest import make_batch

KEY = "race-key-000001"


async def test_redis_key_lost_resolves_from_postgres(client, db, redis):
    r1 = await client.post(
        "/v1/ingest/batch",
        json={"records": make_batch(3)},
        headers={"Idempotency-Key": "lost-key-00001"},
    )
    job_id = r1.json()["job_id"]
    await redis.delete("idem:lost-key-00001")

    r2 = await client.post(
        "/v1/ingest/batch",
        json={"records": make_batch(3)},
        headers={"Idempotency-Key": "lost-key-00001"},
    )
    # fresh claim succeeds, but the unique constraint redirects to the old job
    assert r2.status_code == 200
    assert r2.json()["job_id"] == job_id
    assert r2.headers["Idempotent-Replay"] == "true"


async def test_claim_failure_after_redis_loss_conflicts_on_different_payload(client, db, redis):
    await client.post(
        "/v1/ingest/batch",
        json={"records": make_batch(3)},
        headers={"Idempotency-Key": "lost-key-00002"},
    )
    await redis.delete("idem:lost-key-00002")
    r = await client.post(
        "/v1/ingest/batch",
        json={"records": make_batch(4)},
        headers={"Idempotency-Key": "lost-key-00002"},
    )
    assert r.status_code == 409


async def test_20_concurrent_identical_requests_create_one_job(client, db):
    async def submit(i):
        return await client.post(
            "/v1/ingest/batch",
            json={"records": make_batch(5)},
            headers={"Idempotency-Key": KEY},
        )

    results = await asyncio.gather(*[submit(i) for i in range(20)])
    accepted = [r for r in results if r.status_code == 202]
    replayed = [r for r in results if r.status_code == 200]
    assert len(accepted) == 1
    assert len(replayed) == 19
    job_ids = {r.json()["job_id"] for r in results}
    assert len(job_ids) == 1
    assert all(r.headers.get("Idempotent-Replay") == "true" for r in replayed)
