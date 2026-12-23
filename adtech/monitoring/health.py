"""The watchdog: checks that need no failing run to fire, and the alert interface they report through.

A collector that crashes logs its own ERROR. These checks catch the quiet
failures, the ones where nothing crashed:

- freshness: a table's newest *data date* fell behind (`freshness.py`);
- stale accounts: after the retry run, active accounts still carrying an older
  `_loaded_at` in the window, or whose latest outcome today in the run log was
  skipped or held;
- silent accounts: active accounts that delivered in the two weeks before the
  window and have no row in it, which is what an empty answer looks like once
  the held dates have left the window;
- missed runs: a scheduled run with no row in the run log at all, which is
  what a paused scheduler or a deploy that broke the entry point look like;
- missed builds: models with no build of any outcome today, for the same reasons;
- volume: a day with far fewer rows than the days before it;
- failed builds: models that kept yesterday's table today.

In production this is its own scheduled job; each alert is one structured
ERROR or WARNING line that a log-based alert policy turns into a notification
(infra/terraform/monitoring.tf). Nothing here sends messages itself.
"""

from __future__ import annotations

import logging
import statistics
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from typing import Protocol

from adtech.context import BUILD_TIMES, NORMAL, RETRY, SCHEDULE, days_between
from adtech.monitoring.freshness import CHECKS, FreshnessCheck, lagging_tables
from adtech.monitoring.runlog import BUILD_LOG, RUN_LOG, unresolved_accounts
from adtech.registry import active_accounts
from adtech.transform.runner import MODELS
from adtech.warehouse import BaseWarehouse

log = logging.getLogger(__name__)

ERROR, WARNING = "ERROR", "WARNING"

ACCOUNT_TABLES = {
    "google_ads": ("bronze_google_ads_campaign_daily", 3),
    "meta": ("bronze_meta_campaign_daily", 3),
    "tiktok": ("bronze_tiktok_campaign_daily", 3),
    "dv360": ("bronze_dv360_io_daily", 3),
    "cm360": ("bronze_cm360_conversions_daily", 7),
}
# What the scheduler starts every day: every collector at 07:00, the account collectors again at 10:30.
EXPECTED_RUNS = {
    NORMAL: ("media_plan", "fx_rates", *ACCOUNT_TABLES),
    RETRY: tuple(ACCOUNT_TABLES),
}
# A run logs itself when it ends; the jobs may take this long (infra/terraform: timeout = "1800s").
JOB_TIMEOUT = timedelta(minutes=30)


@dataclass(frozen=True)
class Alert:
    severity: str
    kind: str
    subject: str
    message: str

    def line(self) -> str:
        return f"[{self.kind}] {self.subject}: {self.message}"


class AlertSink(Protocol):
    def emit(self, alert: Alert) -> None: ...


class LogSink:
    """One structured line per alert; the log-based alert policy matches `event="alert"`."""

    def emit(self, alert: Alert) -> None:
        log.log(
            logging.ERROR if alert.severity == ERROR else logging.WARNING,
            alert.line(),
            extra={"event": "alert", "failure_class": alert.kind},
        )


class MemorySink:
    def __init__(self) -> None:
        self.alerts: list[Alert] = []

    def emit(self, alert: Alert) -> None:
        self.alerts.append(alert)


def stale_accounts(wh: BaseWarehouse, today: date) -> dict[str, set[str]]:
    """Active accounts that no run of `today` rewrote. Meaningful after the retry run.

    A deactivated account's old rows stay in the window for days and no run refetches them, so
    only active accounts count.
    """
    stale = {}
    for platform, (table, window) in ACCOUNT_TABLES.items():
        start, end = today - timedelta(days=window), today - timedelta(days=1)
        keys = wh.stale_keys(table, "account_id", start=start, end=end, today=today)
        keys |= unresolved_accounts(wh, platform, today)
        keys &= {a.account_id for a in active_accounts(wh, platform)}
        if keys:
            stale[platform] = keys
    return stale


def silent_accounts(wh: BaseWarehouse, today: date, *, lookback: int = 14) -> dict[str, dict[str, date]]:
    """Active accounts with rows in the `lookback` days before the window and none in it.

    The empty-answer hold compares a response with the rows the window holds; once an account has
    answered empty for longer than the window there is nothing left to compare, and it would go
    quiet. This is the signal that stays: a WARNING, since a paused account looks the same.
    """
    silent: dict[str, dict[str, date]] = {}
    for platform, (table, window) in ACCOUNT_TABLES.items():
        if not wh.table_exists(table):
            continue
        start = today - timedelta(days=window)
        rows = wh.query(
            f"SELECT account_id, MAX(date) AS last FROM {table} WHERE date >= ? GROUP BY 1 HAVING MAX(date) < ?",
            [start - timedelta(days=lookback), start],
        )
        active = {a.account_id for a in active_accounts(wh, platform)}
        if quiet := {r["account_id"]: r["last"] for r in rows if r["account_id"] in active}:
            silent[platform] = quiet
    return silent


def due(day: date, slot: time, now: datetime | None) -> bool:
    """Whether a run scheduled at `slot` on `day` must have logged itself by `now` (None: the day is over)."""
    return now is None or now >= datetime.combine(day, slot) + JOB_TIMEOUT


def missed_runs(wh: BaseWarehouse, start: date, end: date, now: datetime | None = None) -> list[tuple[date, str, str]]:
    """(day, collector, mode) the scheduler should have started by `now` and the run log has no trace of."""
    seen = {
        (r["run_date"], r["collector"], r["mode"])
        for r in wh.query(
            f"SELECT DISTINCT run_date, collector, mode FROM {RUN_LOG} "
            "WHERE account_id IS NULL AND run_date BETWEEN ? AND ?",
            [start, end],
        )
        if wh.table_exists(RUN_LOG)
    }
    return [
        (day, collector, mode)
        for day in days_between(start, end)
        for mode, collectors in EXPECTED_RUNS.items()
        for collector in collectors
        if (day, collector, mode) not in seen and due(day, SCHEDULE[mode], now)
    ]


def missed_builds(wh: BaseWarehouse, today: date, now: datetime | None = None) -> list[str]:
    """Models no build tried today, once the first build of the day is due.

    Only today: a build remakes what the ones before it missed, so an older gap is already closed.
    """
    if not due(today, BUILD_TIMES[0], now):
        return []
    tried: set[str] = set()
    if wh.table_exists(BUILD_LOG):
        tried = {r["model"] for r in wh.query(f"SELECT DISTINCT model FROM {BUILD_LOG} WHERE as_of = ?", [today])}
    return [m.name for m in MODELS if m.name not in tried]


@dataclass(frozen=True)
class VolumeDrop:
    table: str
    day: date
    rows: int
    baseline: float

    def line(self) -> str:
        return f"{self.table}: {self.rows} rows on {self.day}, against a median of {self.baseline:.0f}"


def volume_drops(
    wh: BaseWarehouse, today: date, tables: Iterable[str] | None = None, *, lookback: int = 14, min_ratio: float = 0.5
) -> list[VolumeDrop]:
    """Yesterday's row count against the median of the `lookback` days before it.

    Rows, not spend: a day's spend is still maturing for a week, while its rows
    (one per campaign that ran) are all there from the first report.
    """
    drops = []
    day = today - timedelta(days=1)
    for table in tables or [t for t, _ in ACCOUNT_TABLES.values()]:
        if not wh.table_exists(table):
            continue
        counts = {
            r["date"]: r["n"]
            for r in wh.query(
                f"SELECT date, COUNT(*) AS n FROM {table} WHERE date BETWEEN ? AND ? GROUP BY 1",
                [day - timedelta(days=lookback), day],
            )
        }
        history = [counts.get(d, 0) for d in days_between(day - timedelta(days=lookback), day - timedelta(days=1))]
        if sum(1 for n in history if n) < lookback // 2:
            continue  # not enough history to call anything a drop
        baseline = statistics.median(history)
        if counts.get(day, 0) < min_ratio * baseline:
            drops.append(VolumeDrop(table, day, counts.get(day, 0), baseline))
    return drops


def failed_builds(wh: BaseWarehouse, as_of: date) -> list[dict[str, str]]:
    """Models whose last build of the day failed and so kept an older table."""
    if not wh.table_exists(BUILD_LOG):
        return []
    return wh.query(
        f"SELECT model, reason FROM {BUILD_LOG} WHERE as_of = ? "
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY model ORDER BY _loaded_at DESC) = 1 AND status = 'failed' "
        "ORDER BY model",
        [as_of],
    )


def health_check(
    wh: BaseWarehouse,
    today: date,
    *,
    checks: Sequence[FreshnessCheck] = CHECKS,
    missed_days: int = 7,
    now: datetime | None = None,
) -> list[Alert]:
    """Every alert as of `today`. With `now`, only the runs and builds due by then are missed."""
    alerts = [Alert(ERROR, "freshness", lag.table, lag.line()) for lag in lagging_tables(wh, today, checks)]
    for platform, keys in sorted(stale_accounts(wh, today).items()):
        alerts.append(
            Alert(
                ERROR, "stale_accounts", platform, f"not refreshed today after the retry run: {', '.join(sorted(keys))}"
            )
        )
    since = today - timedelta(days=missed_days - 1)
    if wh.table_exists(RUN_LOG):
        # Only from the first day the run log has, so a fresh warehouse is not a week of missed runs.
        first = wh.scalar(f"SELECT MIN(run_date) FROM {RUN_LOG}")
        # An empty run log (Terraform creates ops.run_log before any run) counts from today.
        since = max(since, first if first is not None else today)
        for day, collector, mode in missed_runs(wh, since, today, now):
            alerts.append(Alert(ERROR, "missed_run", collector, f"no {mode} run on {day}"))
        if missing := missed_builds(wh, today, now):
            what = "any model" if len(missing) == len(MODELS) else ", ".join(missing)
            alerts.append(Alert(ERROR, "missed_build", "build", f"no build of {what} on {today}"))
    for platform, quiet in sorted(silent_accounts(wh, today).items()):
        listed = ", ".join(f"{account} (last data {last})" for account, last in sorted(quiet.items()))
        alerts.append(Alert(WARNING, "silent_accounts", platform, f"active, but no rows in the window: {listed}"))
    alerts += [Alert(WARNING, "volume", drop.table, drop.line()) for drop in volume_drops(wh, today)]
    alerts += [Alert(ERROR, "build_failed", r["model"], r["reason"]) for r in failed_builds(wh, today)]
    return alerts
