"""Platform errors, the retry policy and the one-line failure summary used in alerts."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterable, Mapping
from typing import TypeVar

log = logging.getLogger(__name__)
T = TypeVar("T")

# Statuses a second attempt can fix. A 403 (access lost), a 400 or a deleted
# report fails the same way however many times it is retried, and retrying it
# only delays the alert.
TRANSIENT_STATUSES = {429, 500, 502, 503, 504}


class PlatformError(Exception):
    """An API error carrying the platform's own status or error code."""

    def __init__(self, platform: str, status: int | str, message: str = "", *, transient: bool | None = None):
        super().__init__(f"{platform} {status}: {message}" if message else f"{platform} {status}")
        self.platform = platform
        self.status = status
        self.message = message
        self._transient = transient

    @property
    def transient(self) -> bool:
        if self._transient is not None:
            return self._transient
        return self.status in TRANSIENT_STATUSES


def is_transient(exc: BaseException) -> bool:
    if isinstance(exc, PlatformError):
        return exc.transient
    return isinstance(exc, (ConnectionError, TimeoutError))


def error_code(exc: BaseException) -> str:
    """The short cause of a failure: the platform status if the error has one, else its type."""
    status = getattr(exc, "status", None)
    return str(status) if status is not None else type(exc).__name__


def describe_failures(failed: Mapping[str, BaseException]) -> str:
    """`1234: 403, 5678: 429` - fits one chat alert and still tells lost access from a rate limit."""
    return ", ".join(f"{key}: {error_code(exc)}" for key, exc in sorted(failed.items()))


def call_with_retries(
    call: Callable[[], T],
    *,
    delays: Iterable[float] = (5.0, 30.0),
    retryable: Callable[[BaseException], bool] = is_transient,
    sleep: Callable[[float], None] = time.sleep,
    label: str = "call",
) -> T:
    """Run `call`; after a transient error wait and run it again, once per delay."""
    delays = list(delays)
    for attempt in range(len(delays) + 1):
        try:
            return call()
        except Exception as exc:
            if attempt == len(delays) or not retryable(exc):
                raise
            log.warning("%s failed (%s), retrying in %.0f s", label, error_code(exc), delays[attempt])
            sleep(delays[attempt])
    raise AssertionError("unreachable")
