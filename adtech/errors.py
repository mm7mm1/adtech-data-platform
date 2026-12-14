"""Platform errors, their classification, the retry policy and the one-line failure summary used in alerts."""

from __future__ import annotations

import logging
import random
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from decimal import InvalidOperation
from enum import StrEnum
from typing import TypeVar

log = logging.getLogger(__name__)
T = TypeVar("T")


class FailureClass(StrEnum):
    """Why an account or a run failed. Each class has its own runbook in docs/operations.md."""

    AUTH = "auth"  # lost access or expired credentials: a person has to act
    RATE_LIMIT = "rate_limit"  # quota or throttling: back off, then the retry run
    TRANSIENT = "transient"  # 5xx, timeouts, failed async jobs: retried in the run
    CONTRACT = "contract"  # the response no longer has the shape the parser was written for
    SUSPICIOUS_EMPTY = "suspicious_empty"  # no rows where the warehouse already holds rows
    CONFIG = "config"  # the registry or the request is wrong (missing report id, a 400)
    UNKNOWN = "unknown"


# Statuses a second attempt can fix. A 403 (access lost), a 400 or a deleted
# report fails the same way however many times it is retried, and retrying it
# only delays the alert.
TRANSIENT_STATUSES = {429, 500, 502, 503, 504}
AUTH_STATUSES = {401, 403}
RATE_LIMIT_STATUSES = {429}


class PlatformError(Exception):
    """An API error carrying the platform's own status or error code.

    `kind` lets a collector classify the platform's private codes (TikTok's
    40100, Meta's 190) instead of guessing from HTTP statuses. `retry_after` is
    the server's own hint, in seconds, when it sends one.
    """

    def __init__(
        self,
        platform: str,
        status: int | str,
        message: str = "",
        *,
        transient: bool | None = None,
        kind: FailureClass | None = None,
        retry_after: float | None = None,
    ):
        super().__init__(f"{platform} {status}: {message}" if message else f"{platform} {status}")
        self.platform = platform
        self.status = status
        self.message = message
        self.retry_after = retry_after
        self._transient = transient
        self._kind = kind

    @property
    def transient(self) -> bool:
        if self._transient is not None:
            return self._transient
        if self._kind is not None:
            return self._kind in (FailureClass.TRANSIENT, FailureClass.RATE_LIMIT)
        return self.status in TRANSIENT_STATUSES

    @property
    def kind(self) -> FailureClass:
        if self._kind is not None:
            return self._kind
        if self.status in AUTH_STATUSES:
            return FailureClass.AUTH
        if self.status in RATE_LIMIT_STATUSES:
            return FailureClass.RATE_LIMIT
        if self.transient:
            return FailureClass.TRANSIENT
        return FailureClass.CONFIG if self.status == 400 else FailureClass.UNKNOWN


class ContractError(ValueError):
    """The source answered, but not in the shape the parser was written for: a renamed or
    missing field, an unknown metric, a repeated page cursor, conflicting duplicate rows.

    Never retried: the same request gets the same answer. The account keeps its previous rows.
    """

    def __init__(self, platform: str, message: str):
        super().__init__(f"{platform}: {message}")
        self.platform = platform
        self.status = "contract"


class EmptyResponseError(RuntimeError):
    """The source answered with no rows for dates the warehouse already holds rows for.

    A platform does not retract delivery it has reported, so this is treated as
    an outage that looks like success, not as a quiet account.
    """

    def __init__(self, platform: str, message: str):
        super().__init__(f"{platform}: {message}")
        self.platform = platform
        self.status = "empty"


class ConfigError(ValueError):
    """The registry or the run's configuration cannot work, e.g. an account without its report id."""

    status = "config"


def classify(exc: BaseException) -> FailureClass:
    if isinstance(exc, PlatformError):
        return exc.kind
    if isinstance(exc, ContractError):
        return FailureClass.CONTRACT
    if isinstance(exc, EmptyResponseError):
        return FailureClass.SUSPICIOUS_EMPTY
    if isinstance(exc, ConfigError):
        return FailureClass.CONFIG
    if isinstance(exc, (ConnectionError, TimeoutError)):
        return FailureClass.TRANSIENT
    if isinstance(exc, (KeyError, TypeError, ValueError, InvalidOperation)):
        # Raised while parsing a response: a field is gone or holds something else. A bug in our
        # own code raises the same types; the traceback in the log tells the two apart.
        return FailureClass.CONTRACT
    return FailureClass.UNKNOWN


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


@dataclass(frozen=True)
class RetryPolicy:
    """Exponential backoff with jitter, capped per wait and bounded by a total time budget.

    The n-th wait is `base_delay * multiplier**n`, capped at `max_delay`, then scaled by a random
    factor in [1 - jitter, 1]: accounts that failed together on a rate limit do not come back in
    the same second. A server's `retry_after` is a floor for the wait. A wait that would run past
    `budget` is not taken: the call fails now, and the retry run picks the account up later.
    The budget is per call, waits included, but not the time a call itself takes (polling a
    report counts as one call); the job timeout bounds the run as a whole.
    """

    attempts: int = 3
    base_delay: float = 5.0
    multiplier: float = 4.0
    max_delay: float = 60.0
    jitter: float = 0.5
    budget: float | None = 300.0

    def delay(self, retry: int, rng: random.Random, retry_after: float | None = None) -> float:
        wait = min(self.max_delay, self.base_delay * self.multiplier**retry)
        wait *= 1 - self.jitter * rng.random()
        return max(wait, retry_after or 0.0)


NO_JITTER = RetryPolicy(jitter=0.0)


@dataclass
class RetryStats:
    """What the retries of one call cost, for the run log: attempts made and seconds waited."""

    attempts: int = 0
    waits: list[float] = field(default_factory=list)


def call_with_retries(
    call: Callable[[], T],
    *,
    policy: RetryPolicy = RetryPolicy(),
    retryable: Callable[[BaseException], bool] = is_transient,
    sleep: Callable[[float], None] = time.sleep,
    rng: random.Random | None = None,
    clock: Callable[[], float] = time.monotonic,
    stats: RetryStats | None = None,
    label: str = "call",
) -> T:
    """Run `call`; after a transient error wait and run it again, up to `policy.attempts` calls in all."""
    rng = rng or random.Random()
    stats = stats if stats is not None else RetryStats()
    started = clock()
    for attempt in range(1, policy.attempts + 1):
        stats.attempts = attempt
        try:
            return call()
        except Exception as exc:
            if attempt == policy.attempts or not retryable(exc):
                raise
            wait = policy.delay(attempt - 1, rng, getattr(exc, "retry_after", None))
            if policy.budget is not None and clock() - started + wait > policy.budget:
                log.warning("%s failed (%s); a %.0f s wait would exceed the retry budget", label, error_code(exc), wait)
                raise
            log.warning(
                "%s failed (%s, %s), retrying in %.1f s (attempt %d of %d)",
                label,
                error_code(exc),
                classify(exc),
                wait,
                attempt + 1,
                policy.attempts,
                extra={"event": "retry", "failure_class": str(classify(exc)), "attempt": attempt},
            )
            stats.waits.append(wait)
            sleep(wait)
    raise AssertionError("unreachable")
