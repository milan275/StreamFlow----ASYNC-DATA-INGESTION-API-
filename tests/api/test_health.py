from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine


async def test_healthz(client):
    r = await client.get("/healthz")
    assert r.status_code == 200
    assert r.json() == {"status": "ok"}


async def test_readyz_ok(client):
    r = await client.get("/readyz")
    assert r.status_code == 200
    assert r.json()["status"] == "ready"


async def test_readyz_redis_down(client, app):
    class BrokenRedis:
        async def ping(self):
            raise ConnectionError("down")

    app.state.redis = BrokenRedis()
    r = await client.get("/readyz")
    assert r.status_code == 503
    assert r.json()["failed"]["redis"] == "ConnectionError"


async def test_readyz_postgres_down(client, app, tmp_path):
    bad_engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path}")
    app.state.sessionmaker = async_sessionmaker(bad_engine)
    r = await client.get("/readyz")
    assert r.status_code == 503
    assert "postgres" in r.json()["failed"]
    await bad_engine.dispose()
