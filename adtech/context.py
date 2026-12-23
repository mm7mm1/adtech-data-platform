"""What a run knows about "now": the day it runs for, its mode and its load timestamp."""

from __future__ import annotations

import secrets
from collections.abc import Callable
from dataclasses import InitVar, dataclass, field
from datetime import date, datetime, time, timedelta

NORMAL = "normal"
RETRY = "retry"
BACKFILL = "backfill"

# When the scheduler fires each mode. Simulated days are stamped with these hours, so a
# replayed history carries the `_loaded_at` a real one would. A real run is stamped by its
# clock: one started by hand after the build must not look as if it had finished before it.
SCHEDULE = {NORMAL: time(7, 0), RETRY: time(10, 30), BACKFILL: time(14, 0)}
# Silver and gold are built after the morning run and again after the retry run.
BUILD_TIMES = (time(8, 25), time(11, 25))


@dataclass(frozen=True)
class RunContext:
    today: date
    mode: str = NORMAL
    # Init-only, so `loaded_at` is typed as always set; None means the
    # clock, or without one the scheduled slot of `mode` on `today`.
    at: InitVar[datetime | None] = None
    # Accounts for which an operator has confirmed that the rows they no longer return were wrong
    # (docs/operations.md, "Unexpected empty responses"); every other empty answer over existing rows is held.
    accept_empty: frozenset[str] = frozenset()
    run_id: str = ""
    # The clock of a real run; None replays the schedule.
    clock: Callable[[], datetime] | None = None
    loaded_at: datetime = field(init=False)

    def __post_init__(self, at: datetime | None) -> None:
        if self.mode not in SCHEDULE:
            raise ValueError(f"unknown run mode {self.mode!r}")
        stamp = at if at is not None else self._read_clock() or datetime.combine(self.today, SCHEDULE[self.mode])
        object.__setattr__(self, "loaded_at", stamp)
        if not self.run_id:
            # Readable in a log line, unique across reruns of the same slot.
            object.__setattr__(self, "run_id", f"{stamp:%Y%m%dT%H%M}-{self.mode}-{secrets.token_hex(3)}")

    def _read_clock(self) -> datetime | None:
        return self.clock() if self.clock is not None else None

    @property
    def logged_at(self) -> datetime:
        """The stamp of the run's log row, written after its data.

        Read again when the row is written: a build that starts while the run is still loading does
        not see its rows, and finds them next time only if the run is stamped later than the build.
        """
        return self._read_clock() or self.loaded_at

    def window(self, days: int) -> tuple[date, date]:
        """The last `days` complete days. Today is never complete, so it is never in the window."""
        end = self.today - timedelta(days=1)
        return end - timedelta(days=days - 1), end


def days_between(start: date, end: date):
    day = start
    while day <= end:
        yield day
        day += timedelta(days=1)
