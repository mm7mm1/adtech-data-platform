"""Daily reference FX rates from a public API."""

from __future__ import annotations

import logging
from decimal import Decimal
from functools import partial

from adtech.collectors.base import Collector, RunSummary
from adtech.context import RunContext, days_between

log = logging.getLogger(__name__)

SCHEMA = {"date": "DATE", "currency": "VARCHAR", "units_per_usd": "DECIMAL(18,8)"}


class FxCollector(Collector):
    name = "fx_rates"
    table = "bronze_fx_rates_daily"
    schema = SCHEMA
    # A week back, so a Monday run still covers Friday's fixing after a long weekend.
    window_days = 7

    def run(self, ctx: RunContext) -> RunSummary:
        start, end = ctx.window(self.window_days)
        rows = []
        for day in days_between(start, end):
            body = self.retried(partial(self.api.daily, day), label=f"{self.name} {day}")
            if body["date"] != day.isoformat():
                # No fixing that day; the API answers with the previous one. Silver
                # carries the last rate forward, so nothing is stored under this date.
                continue
            rows += [{"date": day, "currency": c, "units_per_usd": Decimal(str(r))} for c, r in body["rates"].items()]
        if not rows:
            raise RuntimeError(f"{self.name}: no fixing in {start}..{end}")
        summary = RunSummary(
            self.name, ctx.mode, start, end, written=sorted({r["currency"] for r in rows}), unit="currencies"
        )
        summary.rows = self.wh.replace_window(
            self.table, self.schema, rows, start=start, end=end, loaded_at=ctx.loaded_at
        )
        log.info(summary.line())
        return summary
