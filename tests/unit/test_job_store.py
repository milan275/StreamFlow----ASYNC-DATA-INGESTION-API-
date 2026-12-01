import uuid

from app.models.job import Job
from app.services import job_store


def make_job(status="processing", ttl_terminal=False):
    job = Job(
        id=uuid.uuid4(),
        idempotency_key="key-12345",
        payload_hash="h" * 64,
        type="batch",
        status=status,
        total_records=10,
        processed_records=5,
        failed_records=0,
        attempts=1,
    )
    return job


async def test_save_and_get_roundtrip(redis):
    job = make_job()
    await job_store.save(redis, job)
    state = await job_store.get(redis, job.id)
    assert state is not None
    assert state["status"] == "processing"
    assert state["total_records"] == 10
    assert state["processed_records"] == 5
    assert state["attempts"] == 1
    assert state["job_id"] == str(job.id)


async def test_get_missing_returns_none(redis):
    assert await job_store.get(redis, uuid.uuid4()) is None


async def test_terminal_state_sets_ttl(redis):
    job = make_job(status="completed")
    await job_store.save(redis, job, ttl=3600)
    ttl = await redis.ttl(f"job:{job.id}")
    assert 0 < ttl <= 3600


async def test_non_terminal_state_no_expiry(redis):
    job = make_job(status="queued")
    await job_store.save(redis, job, ttl=3600)
    ttl = await redis.ttl(f"job:{job.id}")
    assert ttl == -1


async def test_delete(redis):
    job = make_job()
    await job_store.save(redis, job)
    await job_store.delete(redis, job.id)
    assert await job_store.get(redis, job.id) is None
