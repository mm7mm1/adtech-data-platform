"""Daily reference FX rates from a public API."""

from __future__ import annotations

import logging
from datetime import date, timedelta
from decimal import Decimal
from functools import partial

from adtech.collectors.base import Collector, RunSummary
from adtech.context import RunContext, days_between
from adtech.errors import EmptyResponseError
from adtech.monitoring.runlog import last_run

log = logging.getLogger(__name__)

SCHEMA = {"date": "DATE", "currency": "VARCHAR", "units_per_usd": "DECIMAL(18,8)"}


class FxCollector(Collector):
    name = "fx_rates"
    table = "bronze_fx_rates_daily"
    schema = SCHEMA
    # A week back, so a Monday run still covers Friday's fixing after a long weekend.
    window_days = 7

    def run(self, ctx: RunContext, *, window: tuple[date, date] | None = None) -> RunSummary:
        """One run over the last week, reaching back after missed runs, or over `window` for a backfill."""
        start, end = window or ctx.window(self.window_days)
        if window is None:
            last = last_run(self.wh, self.name, before=ctx.today)
            start = self.reach_back(start, [last] if last else [])
        answers = {
            day: self.retried(partial(self.api.daily, day), label=f"{self.name} {day}")
            for day in days_between(start, end)
        }
        # No fixing that day: the API answers with the previous one. Silver carries the last
        # rate forward, so nothing is stored under this date.
        fixings = {day: body["rates"] for day, body in answers.items() if body["date"] == day.isoformat()}
        found = bool(fixings)
        if window is not None:
            # Spend on a weekend at the start of the range converts at the fixing before it.
            previous = date.fromisoformat(answers[start]["date"])
            if previous < start and not self.stored(previous + timedelta(days=1), start - timedelta(days=1)):
                fixings[previous], start = answers[start]["rates"], previous
        # A rate the table holds that the answer no longer has is not a correction: the window
        # rewrite would delete it and silver would quietly fall back to an older fixing.
        lost = {d: gone for d, held in self.stored(start, end).items() if (gone := held - set(fixings.get(d, {})))}
        if lost and self.name not in ctx.accept_empty:
            day, currencies = min(lost.items())
            raise EmptyResponseError(
                self.name,
                f"{day}: the answer no longer has {sorted(currencies)}, which the table holds; "
                f"rerun with --accept-empty {self.name} once the provider confirms it",
            )
        # A backfill may cover only a weekend, where there is nothing to find; it must not empty a range.
        if not found and (window is None or lost):
            raise RuntimeError(f"{self.name}: no fixing in {start}..{end}")
        for day, currencies in sorted(lost.items()):
            log.warning(
                "%s: deleting the %s rates of %s: the answer no longer has them and an operator accepted that",
                self.name,
                ", ".join(sorted(currencies)),
                day,
                extra={"event": "accepted_empty"},
            )
        rows = [
            {"date": day, "currency": c, "units_per_usd": Decimal(str(r))}
            for day, rates in sorted(fixings.items())
            for c, r in rates.items()
        ]
        summary = RunSummary(
            self.name, ctx.mode, start, end, written=sorted({r["currency"] for r in rows}), unit="currencies"
        )
        summary.rows = self.wh.replace_window(
            self.table, self.schema, rows, start=start, end=end, loaded_at=ctx.loaded_at
        )
        log.info(summary.line())
        return summary

    def stored(self, start: date, end: date) -> dict[date, set[str]]:
        """The currencies the table holds a rate for, by date."""
        by_date: dict[date, set[str]] = {}
        for currency, days in self.wh.key_dates(self.table, "currency", start=start, end=end).items():
            for day in days:
                by_date.setdefault(day, set()).add(currency)
        return by_date
