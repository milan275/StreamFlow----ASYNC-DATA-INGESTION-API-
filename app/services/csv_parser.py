import asyncio
import csv
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

from pydantic import ValidationError as PydanticValidationError

from app.core.errors import BadHeaderError
from app.schemas.ingest import RecordIn

REQUIRED_COLUMNS = ("external_id", "event_type", "occurred_at")
OPTIONAL_COLUMNS = ("value",)


def parse_header(cols: list[str] | str) -> list[str]:
    if isinstance(cols, str):
        cols = cols.split(",")
    cols = [c.strip() for c in cols]
    missing = [c for c in REQUIRED_COLUMNS if c not in cols]
    if missing:
        raise BadHeaderError("missing required columns", {"missing": missing, "columns": cols})
    return cols


def row_to_input(cols: list[str], row: list[str]) -> dict[str, Any]:
    data: dict[str, Any] = {}
    attributes: dict[str, Any] = {}
    for col, val in zip(cols, row, strict=False):
        if col in REQUIRED_COLUMNS or col in OPTIONAL_COLUMNS:
            if col in REQUIRED_COLUMNS or val != "":
                data[col] = val
        else:
            attributes[col] = val
    if attributes:
        data["attributes"] = attributes
    return data


def validate_row(
    row_num: int, data: dict[str, Any]
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    try:
        rec = RecordIn.model_validate(data)
    except PydanticValidationError as exc:
        errors = [
            {
                "row": row_num,
                "field": ".".join(str(p) for p in err["loc"]),
                "message": err["msg"],
            }
            for err in exc.errors()
        ]
        return None, errors
    return rec.model_dump(mode="python"), []


async def iter_rows(
    path: str | Path,
) -> AsyncIterator[tuple[int, dict[str, Any] | None, list[dict[str, Any]]]]:
    def load_rows() -> list[tuple[int, dict[str, Any] | None, list[dict[str, Any]]]]:
        rows = []
        with open(path, encoding="utf-8", newline="") as f:
            reader = csv.reader(f)
            header = parse_header(next(reader))
            for i, row in enumerate(reader, start=2):
                if not row or all(not c.strip() for c in row):
                    continue
                data = row_to_input(header, row)
                valid, errors = validate_row(i, data)
                rows.append((i, valid, errors))
        return rows

    rows = await asyncio.to_thread(load_rows)
    for item in rows:
        yield item
