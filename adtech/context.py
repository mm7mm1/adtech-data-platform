"""What a run knows about "now": the day it runs for, its mode and its load timestamp."""

from __future__ import annotations

from dataclasses import InitVar, dataclass, field
from datetime import date, datetime, time, timedelta

NORMAL = "normal"
RETRY = "retry"

# When the scheduler fires each mode. Simulated days use these hours, so a
# replayed history carries the same `_loaded_at` a real one would.
SCHEDULE = {NORMAL: time(7, 0), RETRY: time(10, 30)}


@dataclass(frozen=True)
class RunContext:
    today: date
    mode: str = NORMAL
    # Init-only, so `loaded_at` is typed as always set; None means the
    # scheduled slot of `mode` on `today`.
    at: InitVar[datetime | None] = None
    loaded_at: datetime = field(init=False)

    def __post_init__(self, at: datetime | None) -> None:
        if self.mode not in SCHEDULE:
            raise ValueError(f"unknown run mode {self.mode!r}")
        stamp = at if at is not None else datetime.combine(self.today, SCHEDULE[self.mode])
        object.__setattr__(self, "loaded_at", stamp)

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
