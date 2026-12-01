import pytest

from app.core.errors import BadHeaderError
from app.services.csv_parser import parse_header, row_to_input, validate_row


def test_parse_header_ok():
    assert parse_header("external_id,event_type,occurred_at,value\n") == [
        "external_id",
        "event_type",
        "occurred_at",
        "value",
    ]


def test_parse_header_extra_columns_allowed():
    cols = parse_header("external_id,event_type,occurred_at,country,lang")
    assert "country" in cols


@pytest.mark.parametrize(
    "line",
    [
        "event_type,occurred_at\n",
        "external_id,occurred_at\n",
        "external_id,event_type\n",
        "id,type,ts\n",
    ],
)
def test_parse_header_missing_required(line):
    with pytest.raises(BadHeaderError) as exc_info:
        parse_header(line)
    assert exc_info.value.status == 422


def test_row_to_input_extra_columns_become_attributes():
    cols = ["external_id", "event_type", "occurred_at", "value", "country"]
    row = ["e1", "page_view", "2026-01-15T10:30:00Z", "1.5", "IN"]
    data = row_to_input(cols, row)
    assert data["attributes"] == {"country": "IN"}
    assert data["value"] == "1.5"


def test_validate_row_ok():
    valid, errors = validate_row(
        2, {"external_id": "e1", "event_type": "pv", "occurred_at": "2026-01-15T10:30:00Z"}
    )
    assert not errors
    assert valid["external_id"] == "e1"


def test_validate_row_bad_datetime():
    valid, errors = validate_row(
        5, {"external_id": "e1", "event_type": "pv", "occurred_at": "not-a-date"}
    )
    assert valid is None
    assert errors[0]["row"] == 5
    assert errors[0]["field"] == "occurred_at"


def test_validate_row_naive_datetime():
    valid, errors = validate_row(
        6, {"external_id": "e1", "event_type": "pv", "occurred_at": "2026-01-15T10:30:00"}
    )
    assert valid is None
    assert "timezone" in errors[0]["message"]
