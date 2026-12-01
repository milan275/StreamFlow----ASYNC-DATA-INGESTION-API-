import random

from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy.exc import InterfaceError, OperationalError

FATAL_ERRORS = (FileNotFoundError, UnicodeDecodeError, IsADirectoryError)


def is_retryable(exc: BaseException) -> bool:
    retryable = (
        OperationalError,
        InterfaceError,
        ConnectionError,
        TimeoutError,
        RedisConnectionError,
    )
    return isinstance(exc, retryable)


def is_fatal(exc: BaseException) -> bool:
    return isinstance(exc, FATAL_ERRORS)


def backoff(attempts: int, base: int, cap: int) -> float:
    delay: float = min(cap, base * 2 ** (attempts - 1))
    return delay + random.random()
