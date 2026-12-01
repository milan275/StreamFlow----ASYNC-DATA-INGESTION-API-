from typing import Annotated

from fastapi import APIRouter, Header, UploadFile
from fastapi.responses import JSONResponse

from app.config import get_settings
from app.core.errors import (
    BadHeaderError,
    InvalidInputError,
    PayloadTooLargeError,
    UnsupportedMediaTypeError,
)
from app.deps import DbSession, RedisDep
from app.models.job import Job
from app.schemas.ingest import BatchIngestRequest, JobAccepted
from app.services import ingestion
from app.services.csv_parser import parse_header

router = APIRouter(prefix="/ingest", tags=["ingest"])


def accepted_response(job: Job, replay: bool) -> JSONResponse:
    body = JobAccepted(
        job_id=str(job.id),
        status=job.status,
        total_records=job.total_records,
    ).model_dump(mode="json")
    headers = {}
    if replay:
        headers["Idempotent-Replay"] = "true"
    return JSONResponse(status_code=200 if replay else 202, content=body, headers=headers)


@router.post("/batch")
async def ingest_batch(
    body: BatchIngestRequest,
    session: DbSession,
    redis: RedisDep,
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key")],
) -> JSONResponse:
    settings = get_settings()
    if len(idempotency_key) < 8 or len(idempotency_key) > 128:
        raise InvalidInputError(
            "idempotency key must be 8-128 chars",
            {"field": "Idempotency-Key"},
        )
    job, replay = await ingestion.create_batch_job(
        session, redis, settings, idempotency_key, body.records
    )
    return accepted_response(job, replay)


@router.post("/csv")
async def ingest_csv(
    session: DbSession,
    redis: RedisDep,
    file: UploadFile,
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key")],
) -> JSONResponse:
    settings = get_settings()
    if len(idempotency_key) < 8 or len(idempotency_key) > 128:
        raise InvalidInputError(
            "idempotency key must be 8-128 chars",
            {"field": "Idempotency-Key"},
        )

    ctype = file.content_type or ""
    name = (file.filename or "").lower()
    if not ctype.startswith("text/csv") and not name.endswith(".csv"):
        raise UnsupportedMediaTypeError(f"expected csv, got {ctype or name or 'unknown'}")

    data = await file.read(settings.max_csv_bytes + 1)
    if len(data) > settings.max_csv_bytes:
        raise PayloadTooLargeError(
            "csv exceeds size limit", {"max_csv_bytes": settings.max_csv_bytes}
        )
    if not data:
        raise InvalidInputError("empty file", {})

    try:
        first_line = data.split(b"\n", 1)[0].decode("utf-8")
    except UnicodeDecodeError as exc:
        raise BadHeaderError("csv is not valid utf-8", {}) from exc
    parse_header(first_line)

    job, replay = await ingestion.create_csv_job(session, redis, settings, idempotency_key, data)
    return accepted_response(job, replay)
