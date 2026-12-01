from pathlib import Path

from tests.conftest import make_csv, make_record

KEY = "csv-key-00001"


def csv_rows(n, bad=0):
    rows = [make_record(i) for i in range(n)]
    for i in range(bad):
        rows[i]["occurred_at"] = "not-a-date"
    return rows


async def upload(client, content, key=KEY, filename="data.csv", content_type="text/csv"):
    return await client.post(
        "/v1/ingest/csv",
        files={"file": (filename, content, content_type)},
        headers={"Idempotency-Key": key},
    )


async def test_valid_csv_returns_202(client, db, settings):
    data = make_csv(csv_rows(5))
    r = await upload(client, data)
    assert r.status_code == 202
    job_id = r.json()["job_id"]
    assert (Path(settings.upload_dir) / f"{job_id}.csv").exists()


async def test_csv_replay(client, db):
    data = make_csv(csv_rows(5))
    r1 = await upload(client, data)
    r2 = await upload(client, data)
    assert r2.status_code == 200
    assert r2.headers["Idempotent-Replay"] == "true"
    assert r1.json()["job_id"] == r2.json()["job_id"]


async def test_csv_conflict(client, db):
    await upload(client, make_csv(csv_rows(5)))
    r = await upload(client, make_csv(csv_rows(6)))
    assert r.status_code == 409


async def test_wrong_content_type_415(client, db):
    r = await upload(
        client, b"external_id\nx", filename="data.json", content_type="application/json"
    )
    assert r.status_code == 415
    assert r.json()["error"]["code"] == "unsupported_media_type"


async def test_oversize_413(client, db, settings):
    row = b"e,pv,2026-01-15T10:30:00Z\n"
    big = b"external_id,event_type,occurred_at\n" + row * (settings.max_csv_bytes // len(row) + 1)
    assert len(big) > settings.max_csv_bytes
    r = await upload(client, big)
    assert r.status_code == 413
    assert r.json()["error"]["code"] == "csv_too_large"


async def test_missing_required_column_422(client, db):
    r = await upload(client, b"external_id,value\ne1,1.5\n", filename="bad.csv")
    assert r.status_code == 422
    assert r.json()["error"]["code"] == "bad_csv_header"


async def test_empty_file_422(client, db):
    r = await upload(client, b"")
    assert r.status_code == 422
