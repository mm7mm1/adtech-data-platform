"""What the scheduler does each day, as plain functions.

Production schedule: every collector at 07:00, silver and gold at 08:25, the
retry run of the collectors at 10:30, and silver and gold once more at 11:25.
Here the same chain runs in-process against the synthetic world, one call per
simulated day.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, timedelta

from adtech.collectors import AccountCollector, Collector, RunSummary, build_collectors
from adtech.context import RETRY, RunContext
from adtech.errors import PlatformError
from adtech.registry import ACCOUNTS_TABLE, write_accounts
from adtech.sources.fake_apis import FaultInjector, Platforms
from adtech.sources.synthetic import World
from adtech.transform.runner import BuildSummary, build
from adtech.warehouse import Warehouse

log = logging.getLogger(__name__)


def no_sleep(_: float) -> None:
    """The fake APIs answer at once; there is nothing to wait for."""


@dataclass
class CollectResult:
    summaries: list[RunSummary] = field(default_factory=list)
    failed: dict[str, BaseException] = field(default_factory=dict)

    @property
    def skipped(self) -> dict[str, dict[str, BaseException]]:
        return {s.collector: s.skipped for s in self.summaries if s.skipped}


@dataclass
class DayResult:
    day: date
    morning: CollectResult
    retry: CollectResult
    builds: list[BuildSummary]

    @property
    def ok(self) -> bool:
        return not self.morning.failed and not self.retry.failed and all(b.ok for b in self.builds)


def collect(collectors: list[Collector], ctx: RunContext) -> CollectResult:
    result = CollectResult()
    for collector in collectors:
        if ctx.mode == RETRY and not isinstance(collector, AccountCollector):
            continue  # snapshots and reference data have no retry run
        try:
            result.summaries.append(collector.run(ctx))
        except Exception as exc:
            # Each collector is its own function in production: one failing does not stop the others.
            log.error("%s failed: %s", collector.name, exc)
            result.failed[collector.name] = exc
    return result


def ensure_registry(wh: Warehouse, world: World, ctx: RunContext) -> None:
    if not wh.table_exists(ACCOUNTS_TABLE):
        write_accounts(wh, world.registry_rows(), loaded_at=ctx.loaded_at)


def incident(world: World) -> FaultInjector:
    """A bad morning: one Meta account keeps failing through both retries, TikTok rate-limits once.

    Meta recovers by the retry run at 10:30; the TikTok limit is absorbed by the
    in-run retry and never reaches the alert.
    """
    meta_account = world.advertisers[0].accounts["meta"]
    tiktok_account = world.advertisers[-1].accounts["tiktok"]
    outage = PlatformError("meta", 2, "an unexpected error has occurred, please retry", transient=True)
    return FaultInjector(
        {
            ("meta", meta_account): [outage] * 3,
            ("tiktok", tiktok_account): [PlatformError("tiktok", 40100, "too many requests", transient=True)],
        }
    )


def run_day(
    wh: Warehouse,
    world: World,
    day: date,
    *,
    faults: FaultInjector | None = None,
    build_models: bool = True,
    sleep: Callable[[float], None] = no_sleep,
) -> DayResult:
    morning_ctx, retry_ctx = RunContext(day), RunContext(day, RETRY)
    ensure_registry(wh, world, morning_ctx)
    morning = collect(build_collectors(wh, Platforms.fake(world, day, faults), sleep=sleep), morning_ctx)
    builds = [build(wh, day)] if build_models else []
    retry = collect(build_collectors(wh, Platforms.fake(world, day), sleep=sleep), retry_ctx)
    if build_models and retry.summaries and any(s.written for s in retry.summaries):
        builds.append(build(wh, day))
    return DayResult(day, morning, retry, builds)


def simulate(
    wh: Warehouse,
    world: World,
    *,
    today: date,
    days: int,
    with_incident: bool = True,
    sleep: Callable[[float], None] = no_sleep,
    on_day: Callable[[date, bool], None] | None = None,
) -> list[DayResult]:
    """Replay `days` days of scheduled runs ending on `today`.

    Silver and gold are full rebuilds, so they are built on the last day only:
    building them every day would end in the same tables.
    """
    results = []
    for offset in range(days - 1, -1, -1):
        day = today - timedelta(days=offset)
        last = offset == 0
        if on_day:
            on_day(day, last)
        faults = incident(world) if last and with_incident else None
        results.append(run_day(wh, world, day, faults=faults, build_models=last, sleep=sleep))
    return results
