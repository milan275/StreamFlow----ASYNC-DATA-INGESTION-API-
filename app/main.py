from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from redis.asyncio import Redis

from app.api.router import api_router, root_router
from app.config import get_settings
from app.core.errors import register_handlers
from app.core.middleware import RequestContextMiddleware
from app.db.session import make_engine, make_sessionmaker
from app.logging import setup_logging


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    engine = make_engine(settings.database_url)
    app.state.engine = engine
    app.state.sessionmaker = make_sessionmaker(engine)
    app.state.redis = Redis.from_url(settings.redis_url, decode_responses=True)
    yield
    await app.state.redis.aclose()
    await engine.dispose()


def create_app() -> FastAPI:
    setup_logging()
    app = FastAPI(title="StreamFlow", version="0.1.0", lifespan=lifespan)
    register_handlers(app)
    app.add_middleware(RequestContextMiddleware)
    app.include_router(root_router)
    app.include_router(api_router)
    return app


app = create_app()
