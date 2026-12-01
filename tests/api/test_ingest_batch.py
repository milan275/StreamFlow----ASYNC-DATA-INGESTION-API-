from tests.conftest import make_batch

KEY = "idem-key-0001"


def post(client, records, key=KEY):
    return client.post(
        "/v1/ingest/batch", json={"records": records}, headers={"Idempotency-Key": key}
    )


async def test_happy_path_returns_202(client, db):
    r = await post(client, make_batch(3))
    assert r.status_code == 202
    body = r.json()
    assert body["status"] == "queued"
    assert body["total_records"] == 3
    assert "job_id" in body


async def test_replay_returns_same_job_200(client, db):
    r1 = await post(client, make_batch(3))
    r2 = await post(client, make_batch(3))
    assert r2.status_code == 200
    assert r2.headers.get("Idempotent-Replay") == "true"
    assert r1.json()["job_id"] == r2.json()["job_id"]


async def test_same_key_different_payload_409(client, db):
    await post(client, make_batch(3))
    r = await post(client, make_batch(4))
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "idempotency_key_conflict"


async def test_missing_key_422(client, db):
    r = await client.post("/v1/ingest/batch", json={"records": make_batch(1)})
    assert r.status_code == 422
    assert r.json()["error"]["code"] == "validation_error"


async def test_short_key_422(client, db):
    r = await post(client, make_batch(1), key="short")
    assert r.status_code == 422


async def test_invalid_record_rejects_whole_batch(client, db):
    records = make_batch(3)
    records[1]["occurred_at"] = "2026-01-15T10:30:00"  # naive
    r = await post(client, records)
    assert r.status_code == 422
    details = r.json()["error"]["details"]["errors"]
    assert any(e["field"].endswith("occurred_at") for e in details)


async def test_empty_batch_422(client, db):
    r = await post(client, [])
    assert r.status_code == 422


async def test_batch_too_large_422(client, db, settings):
    r = await post(client, make_batch(settings.max_batch_size + 1))
    assert r.status_code == 422
    assert r.json()["error"]["code"] == "validation_error"


async def test_max_batch_size_accepted(client, db, settings):
    r = await post(client, make_batch(settings.max_batch_size))
    assert r.status_code == 202
