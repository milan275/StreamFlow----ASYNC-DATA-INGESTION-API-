import pytest
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy.exc import InterfaceError, OperationalError

from app.worker.retry import backoff, is_fatal, is_retryable


def op_error():
    return OperationalError("stmt", {}, Exception("boom"))


def test_operational_error_is_retryable():
    assert is_retryable(op_error())


def test_interface_and_timeout_and_connection_retryable():
    assert is_retryable(InterfaceError("stmt", {}, Exception()))
    assert is_retryable(TimeoutError())
    assert is_retryable(ConnectionError("refused"))
    assert is_retryable(RedisConnectionError("down"))


def test_missing_file_is_fatal():
    assert is_fatal(FileNotFoundError("/nope.csv"))
    assert is_fatal(UnicodeDecodeError("utf-8", b"\xff", 0, 1, "bad"))


def test_missing_file_not_retryable():
    assert not is_retryable(FileNotFoundError("/nope.csv"))


def test_value_error_not_retryable():
    assert not is_retryable(ValueError("nope"))


def test_backoff_sequence_with_jitter():
    for attempt, expected in [(1, 2), (2, 4), (3, 8), (4, 16), (5, 32), (6, 60), (10, 60)]:
        delay = backoff(attempt, base=2, cap=60)
        assert expected <= delay < expected + 1, f"attempt {attempt}: {delay}"


@pytest.mark.parametrize("delay", [backoff(3, 2, 60) for _ in range(50)])
def test_backoff_jitter_bounds(delay):
    assert 8 <= delay < 9
