"""Freshness watchdog: tables whose data stopped arriving.

A collector that crashes raises its own alert. This check catches the quiet
failures: a platform that delays its reports, a run that loads but finds
nothing new, a schedule someone paused. It looks at the newest *date* in the
data, not at `_loaded_at`, because a run that reloads yesterday's numbers every
morning looks healthy by its load time. The silver and gold tables the dashboards
read are checked the same way: fresh bronze says nothing about them.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

from adtech.warehouse import BaseWarehouse


@dataclass(frozen=True)
class FreshnessCheck:
    table: str
    max_lag_days: int = 1
    date_column: str = "date"


@dataclass(frozen=True)
class Lag:
    table: str
    last_date: date | None
    lag_days: int | None
    max_lag_days: int

    def line(self) -> str:
        if self.last_date is None:
            return f"{self.table}: no data"
        return f"{self.table}: last data {self.last_date}, {self.lag_days} days behind (allowed {self.max_lag_days})"


CHECKS = (
    FreshnessCheck("bronze_google_ads_campaign_daily"),
    FreshnessCheck("bronze_meta_campaign_daily"),
    FreshnessCheck("bronze_tiktok_campaign_daily"),
    FreshnessCheck("bronze_dv360_io_daily"),
    FreshnessCheck("bronze_cm360_conversions_daily"),
    # No fixing on weekends: on Monday the newest rate is Friday's.
    FreshnessCheck("bronze_fx_rates_daily", max_lag_days=3),
    # One day more than bronze: until the first build of a day these end where yesterday's left them.
    # A build that did not run today is `missed_build` (health.py).
    FreshnessCheck("silver_media_daily", max_lag_days=2),
    FreshnessCheck("silver_conversions_daily", max_lag_days=2),
    FreshnessCheck("gold_plan_line_daily", max_lag_days=2),
)


def lagging_tables(wh: BaseWarehouse, today: date, checks=CHECKS) -> list[Lag]:
    lagging = []
    for check in checks:
        last = wh.max_date(check.table, check.date_column)
        lag = (today - last).days if last else None
        if lag is None or lag > check.max_lag_days:
            lagging.append(Lag(check.table, last, lag, check.max_lag_days))
    return lagging
