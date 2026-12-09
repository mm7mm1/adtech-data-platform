"""What a run knows about "now": the day it runs for, its mode and its load timestamp."""

from __future__ import annotations

from dataclasses import dataclass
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
    loaded_at: datetime | None = None

    def __post_init__(self) -> None:
        if self.mode not in SCHEDULE:
            raise ValueError(f"unknown run mode {self.mode!r}")
        if self.loaded_at is None:
            object.__setattr__(self, "loaded_at", datetime.combine(self.today, SCHEDULE[self.mode]))

    @classmethod
    def now(cls, mode: str = NORMAL) -> RunContext:
        current = datetime.now()
        return cls(today=current.date(), mode=mode, loaded_at=current)

    def window(self, days: int) -> tuple[date, date]:
        """The last `days` complete days. Today is never complete, so it is never in the window."""
        end = self.today - timedelta(days=1)
        return end - timedelta(days=days - 1), end


def days_between(start: date, end: date):
    day = start
    while day <= end:
        yield day
        day += timedelta(days=1)
