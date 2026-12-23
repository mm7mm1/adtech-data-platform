"""What the scheduler does each day, as plain functions.

Production schedule: every collector at 07:00, silver and gold at 08:25, the
retry run of the collectors at 10:30, and silver and gold once more at 11:25.
Here the same chain runs in-process against the synthetic world, one call per
simulated day.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any

from adtech.collectors import AccountCollector, Collector, FxCollector, RunSummary, build_collectors
from adtech.context import BACKFILL, BUILD_TIMES, RETRY, RunContext
from adtech.errors import PlatformError, classify
from adtech.logging_setup import bound
from adtech.monitoring.runlog import record_run
from adtech.registry import ACCOUNTS_TABLE, write_accounts
from adtech.sources.fake_apis import FaultInjector, Platforms
from adtech.sources.synthetic import World
from adtech.transform.runner import BuildSummary, build
from adtech.warehouse import BaseWarehouse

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


def run_collector(
    collector: Collector, ctx: RunContext, *, strict_log: bool = False, **kwargs
) -> tuple[RunSummary | None, BaseException | None]:
    """One collector run, logged with its run id and recorded in the run log whatever happens.

    With `strict_log` a failed run-log write raises: a backfill's window reaches silver only through
    its run-log row, so losing that row would leave silver quietly short of the correction.
    """
    summary: RunSummary | None = None
    error: BaseException | None = None
    with bound(run_id=ctx.run_id, collector=collector.name), collector.wh.labelled(model=collector.name):
        try:
            summary = collector.run(ctx, **kwargs)
        except Exception as exc:
            # Each collector is its own job in production: one failing does not stop the others.
            error = exc
            summary = getattr(exc, "summary", None)
            log.error(
                "%s failed: %s",
                collector.name,
                exc,
                extra={"event": "collector_failed", "failure_class": str(classify(exc))},
            )
        try:
            record_run(collector.wh, ctx, collector.name, summary, error)
        except Exception as exc:
            # The data write is already committed or rolled back; a lost log line must not stop the other collectors.
            log.exception("%s: writing the run log failed", collector.name, extra={"event": "run_log_failed"})
            if strict_log:
                raise RuntimeError(
                    f"{collector.name}: the data was written but the run log was not, so an incremental build "
                    "will not reach it; rerun the backfill, or run `adtech build --full-refresh`"
                ) from exc
    return summary, error


def collect(collectors: list[Collector], ctx: RunContext) -> CollectResult:
    result = CollectResult()
    for collector in collectors:
        if ctx.mode == RETRY and not isinstance(collector, AccountCollector):
            continue  # snapshots and reference data have no retry run
        summary, error = run_collector(collector, ctx)
        if error is not None:
            result.failed[collector.name] = error
        elif summary is not None:
            result.summaries.append(summary)
    return result


def backfill(
    wh: BaseWarehouse,
    collector: AccountCollector | FxCollector,
    start: date,
    end: date,
    *,
    today: date,
    clock: Callable[[], datetime] | None = None,
    chunk_days: int = 7,
    accounts: Iterable[str] | None = None,
    accept_empty: Iterable[str] = (),
) -> CollectResult:
    """Rewrite [start, end] in chunks, oldest first.

    Each chunk is one windowed rewrite, so a backfill stopped halfway leaves
    whole chunks done and the rest untouched, and running it again is safe:
    the same chunks are rewritten with the same rows. Accounts that fail in a
    chunk keep their rows there and are listed in the result and the run log.
    Each chunk is stamped by `clock` as it runs; without one, with the simulated slot.
    """
    if not start <= end < today:
        raise ValueError(f"backfill range {start}..{end} must end before {today}")
    scope: dict[str, Any] = {}
    if accounts is not None:
        if not isinstance(collector, AccountCollector):
            raise ValueError(f"{collector.name} has no accounts to choose from")
        scope["only"] = accounts
    result = CollectResult()
    chunk_start = start
    while chunk_start <= end:
        chunk_end = min(chunk_start + timedelta(days=chunk_days - 1), end)
        ctx = RunContext(today, BACKFILL, accept_empty=frozenset(accept_empty), clock=clock)
        summary, error = run_collector(collector, ctx, strict_log=True, window=(chunk_start, chunk_end), **scope)
        if error is not None:
            result.failed[f"{collector.name} {chunk_start}..{chunk_end}"] = error
        elif summary is not None:
            result.summaries.append(summary)
        chunk_start = chunk_end + timedelta(days=1)
    return result


def ensure_registry(wh: BaseWarehouse, world: World, ctx: RunContext) -> None:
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
    wh: BaseWarehouse,
    world: World,
    day: date,
    *,
    faults: FaultInjector | None = None,
    retry_faults: FaultInjector | None = None,
    build_models: bool = True,
    sleep: Callable[[float], None] = no_sleep,
) -> DayResult:
    """One scheduled day. `faults` script the morning run; the retry run sees `retry_faults`, clean by default."""
    morning_ctx, retry_ctx = RunContext(day), RunContext(day, RETRY)
    ensure_registry(wh, world, morning_ctx)
    morning = collect(build_collectors(wh, Platforms.fake(world, day, faults), sleep=sleep), morning_ctx)
    builds = [build(wh, day, built_at=datetime.combine(day, BUILD_TIMES[0]))] if build_models else []
    retry = collect(build_collectors(wh, Platforms.fake(world, day, retry_faults), sleep=sleep), retry_ctx)
    if build_models and retry.summaries and any(s.written for s in retry.summaries):
        builds.append(build(wh, day, built_at=datetime.combine(day, BUILD_TIMES[1])))
    return DayResult(day, morning, retry, builds)


def simulate(
    wh: BaseWarehouse,
    world: World,
    *,
    today: date,
    days: int,
    with_incident: bool = True,
    sleep: Callable[[float], None] = no_sleep,
    on_day: Callable[[date, bool], None] | None = None,
    skip: Iterable[date] = (),
) -> list[DayResult]:
    """Replay `days` days of scheduled runs ending on `today`; the days in `skip` never ran.

    Silver and gold are built on the last day only. The replay builds history
    for the collectors; building the models every day would cost time and end
    in the same tables, since their first build on a warehouse is a full one.
    """
    results = []
    skipped = set(skip)
    for offset in range(days - 1, -1, -1):
        day = today - timedelta(days=offset)
        if day in skipped:
            continue
        last = offset == 0
        if on_day:
            on_day(day, last)
        faults = incident(world) if last and with_incident else None
        results.append(run_day(wh, world, day, faults=faults, build_models=last, sleep=sleep))
    return results
