from datetime import UTC, datetime

from app.schemas.ingest import RecordIn
from app.services.idempotency import canonical_hash, file_hash


def make(i):
    return RecordIn.model_validate(
        {
            "external_id": f"evt-{i}",
            "event_type": "page_view",
            "occurred_at": datetime(2026, 1, 15, 10, 30, tzinfo=UTC),
            "value": float(i),
        }
    )


def test_hash_stable_regardless_of_key_order():
    a = make(0)
    b = make(1)
    h1 = canonical_hash([a, b])
    a2 = make(0)
    b2 = make(1)
    h2 = canonical_hash([a2, b2])
    assert h1 == h2


def test_hash_changes_with_payload():
    assert canonical_hash([make(0)]) != canonical_hash([make(1)])
    assert canonical_hash([make(0), make(1)]) != canonical_hash([make(1), make(0)])


def test_file_hash():
    assert file_hash(b"abc") == file_hash(b"abc")
    assert file_hash(b"abc") != file_hash(b"abd")
    assert len(file_hash(b"abc")) == 64
