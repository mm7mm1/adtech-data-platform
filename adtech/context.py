"""What a run knows about "now": the day it runs for, its mode and its load timestamp."""

from __future__ import annotations

import secrets
from dataclasses import InitVar, dataclass, field
from datetime import date, datetime, time, timedelta

NORMAL = "normal"
RETRY = "retry"
BACKFILL = "backfill"

# When the scheduler fires each mode. Simulated days use these hours, so a
# replayed history carries the same `_loaded_at` a real one would. A backfill
# is started by hand; its hour only matters in simulated history.
SCHEDULE = {NORMAL: time(7, 0), RETRY: time(10, 30), BACKFILL: time(14, 0)}


@dataclass(frozen=True)
class RunContext:
    today: date
    mode: str = NORMAL
    # Init-only, so `loaded_at` is typed as always set; None means the
    # scheduled slot of `mode` on `today`.
    at: InitVar[datetime | None] = None
    # Accounts whose empty answer an operator has confirmed as real (docs/operations.md,
    # "Unexpected empty responses"); every other empty answer over existing rows is held.
    accept_empty: frozenset[str] = frozenset()
    run_id: str = ""
    loaded_at: datetime = field(init=False)

    def __post_init__(self, at: datetime | None) -> None:
        if self.mode not in SCHEDULE:
            raise ValueError(f"unknown run mode {self.mode!r}")
        stamp = at if at is not None else datetime.combine(self.today, SCHEDULE[self.mode])
        object.__setattr__(self, "loaded_at", stamp)
        if not self.run_id:
            # Readable in a log line, unique across reruns of the same slot.
            object.__setattr__(self, "run_id", f"{stamp:%Y%m%dT%H%M}-{self.mode}-{secrets.token_hex(3)}")

    @classmethod
    def now(cls, mode: str = NORMAL) -> RunContext:
        current = datetime.now()
        return cls(today=current.date(), mode=mode, at=current)

    def window(self, days: int) -> tuple[date, date]:
        """The last `days` complete days. Today is never complete, so it is never in the window."""
        end = self.today - timedelta(days=1)
        return end - timedelta(days=days - 1), end


def days_between(start: date, end: date):
    day = start
    while day <= end:
        yield day
        day += timedelta(days=1)
