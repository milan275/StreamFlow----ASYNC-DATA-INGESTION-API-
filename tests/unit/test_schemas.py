import math

import pytest
from pydantic import ValidationError

from app.schemas.ingest import BatchIngestRequest, RecordIn


def rec(**overrides):
    base = {
        "external_id": "evt-1001",
        "event_type": "page_view",
        "occurred_at": "2026-01-15T10:30:00Z",
    }
    base.update(overrides)
    return base


def test_tz_aware_datetime_accepted():
    r = RecordIn.model_validate(rec())
    assert r.occurred_at.tzinfo is not None


def test_naive_datetime_rejected():
    with pytest.raises(ValidationError):
        RecordIn.model_validate(rec(occurred_at="2026-01-15T10:30:00"))


def test_event_type_normalized():
    r = RecordIn.model_validate(rec(event_type="  Page_View "))
    assert r.event_type == "page_view"


def test_blank_event_type_rejected():
    with pytest.raises(ValidationError):
        RecordIn.model_validate(rec(event_type="   "))


def test_nan_value_rejected():
    with pytest.raises(ValidationError):
        RecordIn.model_validate(rec(value=math.nan))


def test_inf_value_rejected():
    with pytest.raises(ValidationError):
        RecordIn.model_validate(rec(value=math.inf))


def test_more_than_20_attributes_rejected():
    attrs = {f"k{i}": i for i in range(21)}
    with pytest.raises(ValidationError):
        RecordIn.model_validate(rec(attributes=attrs))


def test_20_attributes_accepted():
    attrs = {f"k{i}": i for i in range(20)}
    assert len(RecordIn.model_validate(rec(attributes=attrs)).attributes) == 20


def test_empty_external_id_rejected():
    with pytest.raises(ValidationError):
        RecordIn.model_validate(rec(external_id=""))
    with pytest.raises(ValidationError):
        RecordIn.model_validate(rec(external_id="   "))


def test_external_id_length_limits():
    with pytest.raises(ValidationError):
        RecordIn.model_validate(rec(external_id="x" * 129))
    r = RecordIn.model_validate(rec(external_id="x" * 128))
    assert len(r.external_id) == 128


def test_empty_batch_rejected():
    with pytest.raises(ValidationError):
        BatchIngestRequest.model_validate({"records": []})


def test_attribute_value_types():
    r = RecordIn.model_validate(rec(attributes={"a": 1, "b": "x", "c": 1.5, "d": True, "e": None}))
    assert r.attributes == {"a": 1, "b": "x", "c": 1.5, "d": True, "e": None}
