"""Ten failure scenarios, each run end to end against a fresh warehouse and checked.

Every scenario states the guarantee it tests and returns the individual checks
behind it, so `adtech scenarios` can print them and tests/test_failure_scenarios.py
can fail on the one that broke. docs/failure-scenarios.md walks through each.
"""

from __future__ import annotations

import random
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from typing import Any

from adtech.collectors import build_collectors
from adtech.collectors.base import AccountCollector
from adtech.collectors.google_ads import GoogleAdsCollector
from adtech.collectors.meta import MetaCollector, api_error
from adtech.collectors.tiktok import TikTokCollector
from adtech.context import RETRY, RunContext
from adtech.errors import PlatformError, RetryPolicy, call_with_retries
from adtech.migration.demo import run_demo
from adtech.monitoring.health import health_check
from adtech.pipeline import backfill, collect, no_sleep, run_collector, run_day, simulate
from adtech.sources.fake_apis import (
    Always,
    FaultInjector,
    Platforms,
    added,
    conflicting_duplicate,
    duplicated,
    emptied,
    renamed,
    restated,
)
from adtech.sources.synthetic import World
from adtech.transform.runner import build
from adtech.warehouse import Warehouse

DAY = date(2026, 10, 20)
SEED, ADVERTISERS = 11, 3
BRONZE = (
    "bronze_sheets_media_plan",
    "bronze_fx_rates_daily",
    "bronze_google_ads_campaign_daily",
    "bronze_meta_campaign_daily",
    "bronze_tiktok_campaign_daily",
    "bronze_dv360_io_daily",
    "bronze_cm360_conversions_daily",
)


@dataclass
class Scenario:
    number: int
    title: str
    guarantee: str
    checks: list[tuple[str, bool]] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return bool(self.checks) and all(ok for _, ok in self.checks)

    def check(self, what: str, ok: bool) -> None:
        self.checks.append((what, bool(ok)))


def _world() -> World:
    return World(seed=SEED, n_advertisers=ADVERTISERS)


def _primed(days: int = 10, today: date = DAY - timedelta(days=1)) -> tuple[Warehouse, World]:
    """A warehouse with `days` of clean scheduled history up to the day before DAY, models built."""
    wh, world = Warehouse(), _world()
    simulate(wh, world, today=today, days=days, with_incident=False)
    return wh, world


def _rows(wh: Warehouse, table: str, where: str = "", params: list[Any] | None = None) -> list[dict[str, Any]]:
    return wh.query(f"SELECT * FROM {table} {where} ORDER BY ALL", params)


def _data(wh: Warehouse, table: str) -> list[dict[str, Any]]:
    """The table without its load stamps: what two runs at different times should agree on."""
    return wh.query(f"SELECT * EXCLUDE (_loaded_at) FROM {table} ORDER BY ALL")


def _log(wh: Warehouse, collector: str, account: str, day: date = DAY) -> list[dict[str, Any]]:
    """The account's run log rows of `day`, oldest first."""
    return wh.query(
        "SELECT mode, status, failure_class, attempts, rows, duplicates_dropped, drift, error FROM ops_run_log "
        "WHERE collector = ? AND account_id = ? AND run_date = ? ORDER BY _loaded_at",
        [collector, account, day],
    )


def _at(day: date, hour: int, minute: int = 0) -> datetime:
    return datetime.combine(day, time(hour, minute))


def _collector(cls: type[AccountCollector], wh: Warehouse, world: World, faults: FaultInjector | None = None, **kw):
    return cls(wh, getattr(Platforms.fake(world, DAY, faults), cls.name), sleep=no_sleep, **kw)


def one_account_fails() -> Scenario:
    s = Scenario(
        1,
        "One advertising account fails, the others succeed",
        "A failed account keeps its rows; nothing else waits for it",
    )
    wh, world = _primed()
    account = world.advertisers[0].accounts["meta"]
    where = ("WHERE account_id = ?", [account])
    before = _rows(wh, "bronze_meta_campaign_daily", *where)
    lost = Always(api_error(190, "Error validating access token: the session has expired"))
    day = run_day(
        wh,
        world,
        DAY,
        faults=FaultInjector({("meta", account): lost}),
        retry_faults=FaultInjector({("meta", account): lost}),
        build_models=False,
    )
    s.check("the failed account's rows are unchanged", _rows(wh, "bronze_meta_campaign_daily", *where) == before)
    others = wh.scalar(
        "SELECT COUNT(DISTINCT account_id) FROM bronze_meta_campaign_daily "
        "WHERE account_id <> ? AND CAST(_loaded_at AS DATE) = ?",
        [account, DAY],
    )
    s.check("every other Meta account was rewritten today", others == ADVERTISERS - 1)
    s.check("no other collector failed", not day.morning.failed)
    log = _log(wh, "meta", account)
    s.check(
        "the run log classifies it as auth, in the morning and the retry run",
        [(r["mode"], r["status"], r["failure_class"]) for r in log]
        == [("normal", "skipped", "auth"), ("retry", "skipped", "auth")],
    )
    s.check("an auth error is not retried", [r["attempts"] for r in log] == [1, 1])
    alerts = health_check(wh, DAY)
    s.check(
        "the watchdog names the stale account", any(a.kind == "stale_accounts" and account in a.message for a in alerts)
    )
    return s


def duplicated_records() -> Scenario:
    s = Scenario(
        2,
        "A source API returns duplicated records",
        "Bronze never holds a record twice; two versions of one record are refused",
    )
    wh, world = _primed()
    exact, conflicting = world.advertisers[0].accounts["google_ads"], world.advertisers[1].accounts["google_ads"]
    where = ("WHERE account_id = ?", [conflicting])
    before = _rows(wh, "bronze_google_ads_campaign_daily", *where)
    faults = FaultInjector(
        mutations={
            ("google_ads", exact): duplicated(3),
            ("google_ads", conflicting): conflicting_duplicate("metrics.impressions"),
        }
    )
    run_collector(_collector(GoogleAdsCollector, wh, world, faults), RunContext(DAY))
    dupes = wh.scalar(
        "SELECT COUNT(*) FROM (SELECT date, account_id, campaign_id FROM bronze_google_ads_campaign_daily "
        "GROUP BY ALL HAVING COUNT(*) > 1)"
    )
    s.check("no key appears twice in bronze", dupes == 0)
    exact_log = _log(wh, "google_ads", exact)[-1]
    s.check(
        "exact copies are dropped and counted", (exact_log["status"], exact_log["duplicates_dropped"]) == ("written", 3)
    )
    conflict_log = _log(wh, "google_ads", conflicting)[-1]
    s.check(
        "conflicting copies fail the account as a contract error",
        (conflict_log["status"], conflict_log["failure_class"]) == ("skipped", "contract"),
    )
    s.check("the conflicting account keeps its rows", _rows(wh, "bronze_google_ads_campaign_daily", *where) == before)
    return s


def schema_change() -> Scenario:
    s = Scenario(
        3,
        "An upstream API changes its response schema",
        "A renamed field fails loudly instead of loading zeros; an added field is reported",
    )
    wh, world = _primed()
    tiktok_account, meta_account = world.advertisers[0].accounts["tiktok"], world.advertisers[0].accounts["meta"]
    where = ("WHERE account_id = ?", [tiktok_account])
    before = _rows(wh, "bronze_tiktok_campaign_daily", *where)
    faults = FaultInjector(
        mutations={
            ("tiktok", tiktok_account): renamed("metrics.spend", "cost"),
            ("meta", meta_account): added("quality_ranking", "AVERAGE"),
        }
    )
    run_collector(_collector(TikTokCollector, wh, world, faults), RunContext(DAY))
    run_collector(_collector(MetaCollector, wh, world, faults), RunContext(DAY))
    log = _log(wh, "tiktok", tiktok_account)[-1]
    s.check(
        "the renamed field fails the account as a contract error",
        (log["status"], log["failure_class"]) == ("skipped", "contract"),
    )
    s.check("the error names the missing field", "metrics.spend" in (log["error"] or ""))
    s.check("its spend was not overwritten with zeros", _rows(wh, "bronze_tiktok_campaign_daily", *where) == before)
    meta_log = _log(wh, "meta", meta_account)[-1]
    s.check(
        "an added field loads and is recorded as drift",
        (meta_log["status"], meta_log["drift"]) == ("written", "quality_ranking"),
    )
    return s


def failed_retry() -> Scenario:
    s = Scenario(
        4,
        "An ingestion retry fails",
        "Retries back off with jitter inside a time budget; the account keeps its rows and is reported stale",
    )
    wh, world = _primed()
    account = world.advertisers[1].accounts["google_ads"]
    where = ("WHERE account_id = ?", [account])
    before = _rows(wh, "bronze_google_ads_campaign_daily", *where)
    sleeps: list[float] = []
    for ctx in (RunContext(DAY), RunContext(DAY, RETRY)):
        outage = FaultInjector({("google_ads", account): [PlatformError("google_ads", 503, "backend unavailable")] * 3})
        collector = GoogleAdsCollector(
            wh, Platforms.fake(world, DAY, outage).google_ads, sleep=sleeps.append, rng=random.Random(1)
        )
        run_collector(collector, ctx)
    log = _log(wh, "google_ads", account)
    s.check(
        "both runs tried three times and gave up as transient",
        [(r["attempts"], r["failure_class"]) for r in log] == [(3, "transient")] * 2,
    )
    s.check(
        "waits grow and stay within the jitter bounds",
        len(sleeps) == 4 and all(2.5 <= w <= 5.0 for w in sleeps[::2]) and all(10.0 <= w <= 20.0 for w in sleeps[1::2]),
    )
    s.check("the account keeps its rows", _rows(wh, "bronze_google_ads_campaign_daily", *where) == before)
    s.check(
        "the watchdog reports it stale after the retry run", any(account in a.message for a in health_check(wh, DAY))
    )
    waited: list[float] = []
    calls: list[int] = []

    def throttled() -> None:
        calls.append(1)
        raise PlatformError("google_ads", 429, "quota exhausted", retry_after=900)

    try:
        call_with_retries(throttled, policy=RetryPolicy(budget=300), sleep=waited.append)
    except PlatformError:
        pass
    s.check("a Retry-After beyond the budget fails at once instead of sleeping", (len(calls), waited) == (1, []))
    return s


def late_correction() -> Scenario:
    s = Scenario(
        5,
        "A historical correction arrives late",
        "A backfill applies it without duplicates, and incremental silver follows",
    )
    wh, world = _primed(days=16)
    account = world.advertisers[0].accounts["meta"]
    old_day, start, end = DAY - timedelta(days=8), DAY - timedelta(days=10), DAY - timedelta(days=4)
    spend = "SELECT SUM(spend) FROM bronze_meta_campaign_daily WHERE account_id = ? AND date = ?"
    before = wh.scalar(spend, [account, old_day])
    faults = FaultInjector(mutations={("meta", account): restated(old_day, "spend", 1.10)})

    run_collector(_collector(MetaCollector, wh, world, faults), RunContext(DAY))
    s.check("the daily run's window does not reach the corrected day", wh.scalar(spend, [account, old_day]) == before)

    backfilled = ("WHERE account_id = ? AND date BETWEEN ? AND ?", [account, start, end])
    others = ("WHERE NOT (account_id = ? AND date BETWEEN ? AND ?)", [account, start, end])
    rows_before = len(_rows(wh, "bronze_meta_campaign_daily", *backfilled))
    others_before = _rows(wh, "bronze_meta_campaign_daily", *others)
    backfill(wh, _collector(MetaCollector, wh, world, faults), start, end, today=DAY, accounts=[account])
    after = wh.scalar(spend, [account, old_day])
    s.check("the backfill applies the correction", abs(float(after) - float(before) * 1.10) < 0.05)
    s.check(
        "the backfilled slice has as many rows as before",
        len(_rows(wh, "bronze_meta_campaign_daily", *backfilled)) == rows_before,
    )
    s.check(
        "nothing outside the backfilled account and dates changed",
        _rows(wh, "bronze_meta_campaign_daily", *others) == others_before,
    )

    summary = build(wh, DAY, built_at=_at(DAY, 15))
    s.check(
        "the incremental build reaches back to the backfilled window", summary.since.get("silver_media_daily") == start
    )
    silver = wh.scalar(
        "SELECT SUM(cost_local) FROM silver_media_daily WHERE account_id = ? AND date = ? AND platform = 'meta'",
        [account, old_day],
    )
    s.check("silver carries the corrected spend", silver == after)
    incremental = _rows(wh, "silver_media_daily")
    build(wh, DAY, built_at=_at(DAY, 16), full_refresh=True)
    s.check("the incremental result equals a full rebuild", incremental == _rows(wh, "silver_media_daily"))
    return s


def empty_response() -> Scenario:
    s = Scenario(
        6,
        "A source returns an empty result",
        "An empty success over existing rows is held; only an operator can clear them",
    )
    wh, world = _primed()
    account = world.advertisers[0].accounts["meta"]
    where = ("WHERE account_id = ?", [account])
    before = _rows(wh, "bronze_meta_campaign_daily", *where)
    faults = FaultInjector(mutations={("meta", account): emptied()})
    run_collector(_collector(MetaCollector, wh, world, faults), RunContext(DAY))
    log = _log(wh, "meta", account)[-1]
    s.check(
        "the account is held as suspicious_empty", (log["status"], log["failure_class"]) == ("held", "suspicious_empty")
    )
    s.check("its rows are unchanged", _rows(wh, "bronze_meta_campaign_daily", *where) == before)

    confirmed = RunContext(DAY, at=_at(DAY, 9), accept_empty=frozenset({account}))
    run_collector(_collector(MetaCollector, wh, world, faults), confirmed)
    window = wh.scalar(
        "SELECT COUNT(*) FROM bronze_meta_campaign_daily WHERE account_id = ? AND date >= ?",
        [account, DAY - timedelta(days=3)],
    )
    s.check(
        "an operator-confirmed rerun clears the window and says so",
        (_log(wh, "meta", account)[-1]["status"], window) == ("accepted_empty", 0),
    )
    s.check(
        "rows before the window survive the confirmed rerun",
        _rows(wh, "bronze_meta_campaign_daily", "WHERE account_id = ? AND date < ?", [account, DAY - timedelta(days=3)])
        == [r for r in before if r["date"] < DAY - timedelta(days=3)],
    )
    everything = FaultInjector(mutations={("meta", a.accounts["meta"]): emptied() for a in world.advertisers})
    table_before = _rows(wh, "bronze_meta_campaign_daily")
    _, error = run_collector(_collector(MetaCollector, wh, world, everything), RunContext(DAY, at=_at(DAY, 9, 30)))
    s.check(
        "every account empty fails the run and leaves the table",
        error is not None and _rows(wh, "bronze_meta_campaign_daily") == table_before,
    )
    return s


def transform_validation() -> Scenario:
    s = Scenario(
        7,
        "A transformation fails validation",
        "The previous table stays published; downstream builds on it; the watchdog alerts",
    )
    wh, _ = _primed()
    yesterday = DAY - timedelta(days=1)
    before = _rows(wh, "silver_media_daily")
    wh.execute("DELETE FROM bronze_fx_rates_daily WHERE currency = 'EUR'")  # EUR spend can no longer convert
    summary = build(wh, yesterday, built_at=_at(yesterday, 12))
    s.check(
        "silver_media_daily fails its USD check",
        "spend converts to USD" in str(summary.failed.get("silver_media_daily", "")),
    )
    s.check("the published table is unchanged", _rows(wh, "silver_media_daily") == before)
    s.check("gold still builds, on the previous silver", {"gold_plan_line_daily", "gold_pacing"} <= set(summary.built))
    alerts = health_check(wh, yesterday)
    s.check(
        "the watchdog alerts on the failed model",
        any(a.kind == "build_failed" and a.subject == "silver_media_daily" for a in alerts),
    )
    return s


def reconciliation_mismatch() -> Scenario:
    s = Scenario(
        8,
        "A reconciliation mismatch during migration",
        "Every injected defect is found and blocks the cut-over; a clean pair set is ready",
    )
    broken = run_demo(Warehouse(), _world(), today=DAY, defects=True)
    by_name = {r.name: r for r in broken.reports}
    s.check("the cut-over is not ready", not broken.readiness.ready)
    s.check("a key lost by the new pipeline is found", by_name["google_ads_campaign_daily"].missing_in_target >= 1)
    s.check("legacy rows loaded twice are found", by_name["meta_campaign_daily"].duplicate_keys_legacy > 0)
    s.check("a stale legacy value beyond tolerance is found", by_name["tiktok_campaign_daily"].mismatched["spend"] > 0)
    dv360 = by_name["dv360_io_daily"]
    s.check(
        "float noise within tolerance passes, and is counted",
        dv360.status == "PASS" and dv360.within_tolerance["revenue"] > 0,
    )
    s.check(
        "a non-critical difference only warns",
        by_name["fx_rates_daily"].status == "WARN" and not any("fx_rates" in b for b in broken.readiness.blockers),
    )
    clean = run_demo(Warehouse(), _world(), today=DAY, defects=False)
    s.check("without defects every pair passes and the cut-over is ready", clean.readiness.ready)
    return s


def rerun_after_partial() -> Scenario:
    s = Scenario(
        9,
        "A pipeline rerun after partial completion",
        "Every write is atomic and idempotent: rerunning ends where one clean run ends",
    )
    reference, world = _primed()
    collect(build_collectors(reference, Platforms.fake(world, DAY), sleep=no_sleep), RunContext(DAY))
    wh, _ = _primed()
    collectors = build_collectors(wh, Platforms.fake(world, DAY), sleep=no_sleep)
    collect(collectors[:3], RunContext(DAY))  # the job dies after three collectors...
    meta_before = _rows(wh, "bronze_meta_campaign_daily")

    insert = wh._insert

    def killed(table: str, *args: Any) -> None:
        if table == "bronze_meta_campaign_daily":
            raise RuntimeError("container killed during the insert")
        insert(table, *args)

    wh._insert = killed  # type: ignore[method-assign,assignment]  # ...and the fourth dies between its DELETE and INSERT
    _, error = run_collector(collectors[3], RunContext(DAY))
    del wh._insert
    s.check(
        "the interrupted write rolled back",
        error is not None and _rows(wh, "bronze_meta_campaign_daily") == meta_before,
    )
    collect(build_collectors(wh, Platforms.fake(world, DAY), sleep=no_sleep), RunContext(DAY, at=_at(DAY, 8)))
    s.check(
        "after the rerun every bronze table equals the clean run's",
        all(_data(wh, t) == _data(reference, t) for t in BRONZE),
    )
    return s


def missed_schedule() -> Scenario:
    s = Scenario(
        10,
        "A scheduled execution is missed",
        "Two independent signals fire; the next run fills the gap; a backfill restores the restatement the gap lost",
    )
    world, missed, recovery = _world(), DAY - timedelta(days=2), DAY - timedelta(days=1)
    wh, reference = Warehouse(), Warehouse()
    simulate(wh, world, today=missed - timedelta(days=1), days=8, with_incident=False)
    simulate(reference, world, today=recovery, days=10, with_incident=False)
    alerts = health_check(wh, missed)  # the watchdog's run on the day the scheduler did not fire
    s.check("the watchdog reports every missed run", sum(a.kind == "missed_run" for a in alerts) == 12)
    s.check("freshness fires too, independently of the run log", any(a.kind == "freshness" for a in alerts))

    run_day(wh, world, recovery, build_models=False)
    tables = [t for t in BRONZE if t != "bronze_sheets_media_plan"]
    s.check("the next run fills every date of the gap", all(_dates(wh, t) == _dates(reference, t) for t in tables))
    # A date gets its final number on the last day its window covers it. For the date whose
    # last day was the missed one, that never happened: it keeps the number of the day before.
    s.check(
        "exactly the dates that aged out during the gap keep an older number",
        _differing_dates(wh, reference, "bronze_meta_campaign_daily") == {missed - timedelta(days=3)}
        and _differing_dates(wh, reference, "bronze_google_ads_campaign_daily") == {missed - timedelta(days=3)}
        # CM360's last restatement is 1% and often rounds away; when it shows, it is on this date only.
        and _differing_dates(wh, reference, "bronze_cm360_conversions_daily") <= {missed - timedelta(days=7)},
    )
    for collector in build_collectors(wh, Platforms.fake(world, recovery), sleep=no_sleep):
        if isinstance(collector, AccountCollector):
            backfill(
                wh,
                collector,
                missed - timedelta(days=collector.window_days),
                missed - timedelta(days=1),
                today=recovery,
            )
    s.check(
        "a backfill of the missed day's windows restores an uninterrupted history",
        all(_data(wh, t) == _data(reference, t) for t in tables),
    )
    return s


def _dates(wh: Warehouse, table: str) -> list[date]:
    return [r["date"] for r in wh.query(f"SELECT DISTINCT date FROM {table} ORDER BY 1")]


def _differing_dates(wh: Warehouse, reference: Warehouse, table: str) -> set[date]:
    def keys(rows: list[dict[str, Any]]) -> set[tuple[Any, ...]]:
        return {tuple(sorted(r.items())) for r in rows}

    return {dict(k)["date"] for k in keys(_data(wh, table)) ^ keys(_data(reference, table))}


SCENARIOS: tuple[Callable[[], Scenario], ...] = (
    one_account_fails,
    duplicated_records,
    schema_change,
    failed_retry,
    late_correction,
    empty_response,
    transform_validation,
    reconciliation_mismatch,
    rerun_after_partial,
    missed_schedule,
)


def run_all() -> list[Scenario]:
    return [scenario() for scenario in SCENARIOS]
