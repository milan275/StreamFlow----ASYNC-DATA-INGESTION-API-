from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from sqlalchemy import text

router = APIRouter()


@router.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/readyz")
async def readyz(request: Request) -> JSONResponse:
    failures: dict[str, str] = {}

    try:
        session = request.app.state.sessionmaker()
        try:
            await session.execute(text("SELECT 1"))
        finally:
            await session.close()
    except Exception as exc:
        failures["postgres"] = str(type(exc).__name__)

    try:
        await request.app.state.redis.ping()
    except Exception as exc:
        failures["redis"] = str(type(exc).__name__)

    if failures:
        return JSONResponse(status_code=503, content={"status": "unavailable", "failed": failures})
    return JSONResponse(status_code=200, content={"status": "ready"})
