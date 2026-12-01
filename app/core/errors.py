from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException

ERROR_SHAPE_CODE = "internal_error"


class DomainError(Exception):
    code = ERROR_SHAPE_CODE
    status = 500

    def __init__(self, message: str = "", details: dict[str, Any] | None = None) -> None:
        self.message = message or self.code
        self.details = details or {}


class NotFoundError(DomainError):
    code = "job_not_found"
    status = 404


class ConflictError(DomainError):
    code = "idempotency_key_conflict"
    status = 409


class InvalidInputError(DomainError):
    code = "validation_error"
    status = 422


class PayloadTooLargeError(DomainError):
    code = "csv_too_large"
    status = 413


class UnsupportedMediaTypeError(DomainError):
    code = "unsupported_media_type"
    status = 415


class BadHeaderError(DomainError):
    code = "bad_csv_header"
    status = 422


def error_body(code: str, message: str, details: dict[str, Any]) -> dict[str, Any]:
    return {"error": {"code": code, "message": message, "details": details}}


def register_handlers(app: FastAPI) -> None:
    @app.exception_handler(DomainError)
    async def domain_handler(_request: Request, exc: DomainError) -> object:
        from fastapi.responses import JSONResponse

        return JSONResponse(
            status_code=exc.status,
            content=error_body(exc.code, exc.message, exc.details),
        )

    @app.exception_handler(RequestValidationError)
    async def validation_handler(_request: Request, exc: RequestValidationError) -> object:
        from fastapi.responses import JSONResponse

        errors = []
        for err in exc.errors():
            loc = [str(p) for p in err.get("loc", []) if p != "body"]
            field = ".".join(loc)
            errors.append({"field": field, "message": err.get("msg", "invalid")})
        return JSONResponse(
            status_code=422,
            content=error_body("validation_error", "request validation failed", {"errors": errors}),
        )

    @app.exception_handler(StarletteHTTPException)
    async def http_handler(_request: Request, exc: StarletteHTTPException) -> object:
        from fastapi.responses import JSONResponse

        return JSONResponse(
            status_code=exc.status_code,
            content=error_body("http_error", str(exc.detail) if exc.detail else "error", {}),
        )
