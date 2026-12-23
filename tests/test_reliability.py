"""Ingestion guarantees one at a time: retries, contracts, duplicates, empty answers, backfills, the run log."""

import json
import logging
import random
from datetime import date, datetime, timedelta

import pytest

from adtech.collectors.contract import Contract, PageGuard
from adtech.collectors.google_ads import GoogleAdsCollector
from adtech.collectors.meta import MetaCollector, api_error
from adtech.collectors.tiktok import check_response
from adtech.context import RunContext
from adtech.errors import (
    ConfigError,
    ContractError,
    EmptyResponseError,
    FailureClass,
    PlatformError,
    RetryPolicy,
    RetryStats,
    call_with_retries,
    classify,
)
from adtech.logging_setup import JsonFormatter, bound
from adtech.monitoring.runlog import RUN_LOG
from adtech.pipeline import backfill, no_sleep, run_collector
from adtech.sources.fake_apis import FaultInjector, Platforms, duplicated, emptied

DAY = date(2026, 10, 15)


def collector(cls, wh, world, faults=None, day=DAY):
    return cls(wh, getattr(Platforms.fake(world, day, faults), cls.name), sleep=no_sleep)


# -- retries ---------------------------------------------------------------------


def test_backoff_grows_and_jitter_stays_within_bounds():
    policy = RetryPolicy(base_delay=5, multiplier=4, max_delay=60, jitter=0.5)
    rng = random.Random(3)
    for retry, (low, high) in enumerate([(2.5, 5), (10, 20), (30, 60), (30, 60)]):
        waits = [policy.delay(retry, rng) for _ in range(200)]
        assert low <= min(waits) and max(waits) <= high


def test_a_server_retry_after_is_a_floor_for_the_wait():
    assert RetryPolicy(jitter=0).delay(0, random.Random(), retry_after=42) == 42


def test_a_wait_past_the_budget_is_not_taken():
    clock = iter([0.0, 299.0]).__next__  # the first failure comes after 299 s of work
    sleeps, stats = [], RetryStats()

    def failing():
        raise PlatformError("x", 503)

    with pytest.raises(PlatformError):
        call_with_retries(failing, policy=RetryPolicy(budget=300), sleep=sleeps.append, clock=clock, stats=stats)
    assert sleeps == [] and stats.attempts == 1


def test_a_permanent_error_is_raised_on_the_first_attempt():
    stats = RetryStats()
    with pytest.raises(PlatformError):
        call_with_retries(lambda: (_ for _ in ()).throw(PlatformError("x", 403)), sleep=no_sleep, stats=stats)
    assert stats.attempts == 1


@pytest.mark.parametrize(
    "exc, expected",
    [
        (PlatformError("google_ads", 403), FailureClass.AUTH),
        (PlatformError("google_ads", 429), FailureClass.RATE_LIMIT),
        (PlatformError("google_ads", 503), FailureClass.TRANSIENT),
        (PlatformError("google_ads", 400), FailureClass.CONFIG),
        (ContractError("meta", "x"), FailureClass.CONTRACT),
        (KeyError("spend"), FailureClass.CONTRACT),
        (EmptyResponseError("meta", "x"), FailureClass.SUSPICIOUS_EMPTY),
        (ConfigError("no report id"), FailureClass.CONFIG),
        (TimeoutError(), FailureClass.TRANSIENT),
    ],
)
def test_failures_are_classified(exc, expected):
    assert classify(exc) == expected


@pytest.mark.parametrize(
    "code, kind, transient",
    [(40100, FailureClass.RATE_LIMIT, True), (50000, FailureClass.TRANSIENT, True), (40001, FailureClass.AUTH, False)],
)
def test_tiktok_codes_inside_a_200_map_to_classes(code, kind, transient):
    with pytest.raises(PlatformError) as caught:
        check_response({"code": code, "message": "x"})
    assert (caught.value.kind, caught.value.transient) == (kind, transient)


# -- contracts and pagination ----------------------------------------------------

CONTRACT = Contract(
    "demo", required=frozenset({"id", "metrics.spend"}), optional=frozenset({"metrics.clicks"}), strict=frozenset()
)


def test_a_missing_required_field_breaks_the_contract():
    with pytest.raises(ContractError, match="metrics.spend"):
        CONTRACT.check([{"id": 1, "metrics": {"cost": "1.0"}}])


def test_an_unknown_field_is_additive_drift_unless_its_container_is_strict():
    item = {"id": 1, "metrics": {"spend": "1", "views": "3"}}
    assert CONTRACT.check([item]) == {"metrics.views"}
    strict = Contract("demo", CONTRACT.required, CONTRACT.optional, strict=frozenset({"metrics"}))
    with pytest.raises(ContractError, match="metrics.views"):
        strict.check([item])


def test_a_repeated_page_cursor_stops_the_loop():
    guard = PageGuard("demo")
    guard.next("25")
    with pytest.raises(ContractError, match="repeated"):
        guard.next("25")


def test_a_google_ads_cursor_that_loops_fails_the_account_not_the_run(wh, world, registry):
    looping = collector(GoogleAdsCollector, wh, world)
    account = world.advertisers[0].accounts["google_ads"]
    search = looping.api.search

    def stuck(customer_id, start, end, page_token=None):
        page = search(customer_id, start, end, page_token=page_token)
        return {**page, "nextPageToken": "25"} if customer_id == account else page

    looping.api.search = stuck
    summary = looping.run(RunContext(DAY))
    assert list(summary.skipped) == [account] and summary.outcomes[account].failure_class == "contract"


# -- duplicates, empty answers, the window -----------------------------------------


def test_exact_duplicates_are_dropped_and_counted(wh, world, registry):
    account = world.advertisers[0].accounts["meta"]
    summary = collector(MetaCollector, wh, world, FaultInjector(mutations={("meta", account): duplicated(2)})).run(
        RunContext(DAY)
    )
    assert summary.outcomes[account].duplicates_dropped == 2
    assert not wh.scalar(
        "SELECT COUNT(*) FROM (SELECT date, campaign_id FROM bronze_meta_campaign_daily "
        "GROUP BY ALL HAVING COUNT(*) > 1)"
    )


def test_an_empty_answer_is_fine_where_the_table_has_nothing(wh, world, registry):
    account = world.advertisers[0].accounts["meta"]
    summary = collector(MetaCollector, wh, world, FaultInjector(mutations={("meta", account): emptied()})).run(
        RunContext(DAY)
    )
    assert summary.outcomes[account].status == "written" and summary.outcomes[account].rows == 0


def test_an_empty_answer_over_existing_rows_is_held(wh, world, registry):
    collector(MetaCollector, wh, world).run(RunContext(DAY))
    account = world.advertisers[0].accounts["meta"]
    nxt = date(2026, 10, 16)
    summary = collector(MetaCollector, wh, world, FaultInjector(mutations={("meta", account): emptied()}), day=nxt).run(
        RunContext(nxt)
    )
    assert summary.outcomes[account].status == "held"
    assert wh.scalar(
        "SELECT COUNT(*) FROM bronze_meta_campaign_daily WHERE account_id = ? AND date = ?",
        [account, date(2026, 10, 14)],
    )


def test_rows_outside_the_requested_window_fail_only_that_account(wh, world, registry):
    meta = collector(MetaCollector, wh, world)
    account = world.advertisers[0].accounts["meta"]
    fetch = meta.fetch_account

    def late(acc, start, end):
        rows = fetch(acc, start, end)
        return [{**r, "date": date(2026, 9, 1)} for r in rows] if acc.account_id == account else rows

    meta.fetch_account = late
    summary = meta.run(RunContext(DAY))
    assert list(summary.skipped) == [account] and len(summary.written) == len(world.advertisers) - 1


# -- backfill and the run log ------------------------------------------------------


def test_a_backfill_runs_in_chunks_and_is_idempotent(wh, world, registry):
    meta = collector(MetaCollector, wh, world)
    first = backfill(wh, meta, date(2026, 9, 20), date(2026, 10, 10), today=DAY, chunk_days=7)
    assert [(s.start, s.end) for s in first.summaries] == [
        (date(2026, 9, 20), date(2026, 9, 26)),
        (date(2026, 9, 27), date(2026, 10, 3)),
        (date(2026, 10, 4), date(2026, 10, 10)),
    ]
    snapshot = wh.query("SELECT * EXCLUDE (_loaded_at) FROM bronze_meta_campaign_daily ORDER BY ALL")
    backfill(wh, collector(MetaCollector, wh, world), date(2026, 9, 20), date(2026, 10, 10), today=DAY, chunk_days=5)
    assert wh.query("SELECT * EXCLUDE (_loaded_at) FROM bronze_meta_campaign_daily ORDER BY ALL") == snapshot


def test_a_backfill_must_end_before_today(wh, world, registry):
    with pytest.raises(ValueError):
        backfill(wh, collector(MetaCollector, wh, world), date(2026, 10, 1), DAY, today=DAY)


def test_the_run_log_has_a_run_row_and_one_row_per_account(wh, world, registry):
    account = world.advertisers[0].accounts["meta"]
    faults = FaultInjector({("meta", account): [api_error(190, "expired")]})
    ctx = RunContext(DAY)
    run_collector(collector(MetaCollector, wh, world, faults), ctx)
    rows = wh.query(
        f"SELECT account_id, status, failure_class FROM {RUN_LOG} WHERE run_id = ? ORDER BY ALL", [ctx.run_id]
    )
    assert rows[-1] == {"account_id": None, "status": "partial", "failure_class": None}
    assert {"account_id": account, "status": "skipped", "failure_class": "auth"} in rows
    assert len(rows) == len(world.advertisers) + 1


def test_a_run_that_fails_whole_still_logs_its_accounts(wh, world, registry):
    everyone = {("meta", a.accounts["meta"]): [api_error(190, "expired")] for a in world.advertisers}
    ctx = RunContext(DAY)
    _, error = run_collector(collector(MetaCollector, wh, world, FaultInjector(everyone)), ctx)
    assert error is not None
    statuses = wh.query(f"SELECT status FROM {RUN_LOG} WHERE run_id = ? ORDER BY account_id NULLS FIRST", [ctx.run_id])
    assert [r["status"] for r in statuses] == ["failed"] + ["skipped"] * len(world.advertisers)


def test_json_log_lines_carry_labels_and_fields():
    record = logging.LogRecord("adtech", logging.ERROR, __file__, 1, "meta failed", None, None)
    record.account_id, record.failure_class = "123", "auth"
    with bound(run_id="r1", collector="meta"):
        line = json.loads(JsonFormatter().format(record))
    assert line["severity"] == "ERROR"
    assert line["logging.googleapis.com/labels"] == {"run_id": "r1", "collector": "meta"}
    assert (line["account_id"], line["failure_class"]) == ("123", "auth")


def test_run_ids_are_unique_per_run():
    at = datetime(2026, 10, 15, 7)
    assert RunContext(DAY, at=at).run_id != RunContext(DAY, at=at).run_id


def _written_on(wh, account, day):
    """A run-log row saying a scheduled run wrote this account's window on `day`."""
    from adtech.monitoring.runlog import RUN_LOG_SCHEMA

    row = dict.fromkeys(RUN_LOG_SCHEMA)
    row.update(run_id="seed", run_date=day, collector="meta", mode="normal", account_id=account, status="written")
    wh.append(RUN_LOG, RUN_LOG_SCHEMA, [row], loaded_at=datetime.combine(day, datetime.min.time()))


def test_a_run_after_missed_days_reaches_back_over_them(wh, world, registry):
    meta = collector(MetaCollector, wh, world)
    for account in {a.accounts["meta"] for a in world.advertisers}:
        _written_on(wh, account, date(2026, 10, 10))  # then nothing until DAY, 2026-10-15
    summary = meta.run(RunContext(DAY))
    # Dates 10-08 .. 10-11 had their last rewrite due on the missed days 10-11 .. 10-14.
    assert (summary.start, summary.end) == (date(2026, 10, 8), date(2026, 10, 14))


def test_a_gap_beyond_the_catch_up_limit_names_the_backfill(wh, world, registry, caplog):
    meta = collector(MetaCollector, wh, world)
    for account in {a.accounts["meta"] for a in world.advertisers}:
        _written_on(wh, account, date(2026, 9, 1))
    summary = meta.run(RunContext(DAY))
    assert summary.start == date(2026, 10, 12) - timedelta(days=MetaCollector.max_catch_up_days)
    assert any(
        getattr(r, "event", None) == "catch_up_exceeded" and "adtech backfill" in r.getMessage() for r in caplog.records
    )


def test_a_backfill_fails_loudly_when_its_run_log_row_is_lost(wh, world, registry, monkeypatch):
    import adtech.pipeline as pipeline

    def broken(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(pipeline, "record_run", broken)
    with pytest.raises(RuntimeError, match="full-refresh"):
        backfill(wh, collector(MetaCollector, wh, world), date(2026, 10, 1), date(2026, 10, 5), today=DAY)


class _FxAnswer:
    """An FX API that answers every day with the previous day's fixing, or without one currency."""

    def __init__(self, real, *, shift=False, drop=None):
        self.real, self.shift, self.drop = real, shift, drop

    def daily(self, day):
        body = self.real.daily(day - timedelta(days=1) if self.shift else day)
        if self.drop:
            body = {**body, "rates": {c: r for c, r in body["rates"].items() if c != self.drop}}
        return body


def fx_collector(wh, world, day=DAY):
    from adtech.collectors.fx import FxCollector

    return FxCollector(wh, Platforms.fake(world, day).fx, sleep=no_sleep)


def fx_dates(wh):
    return {r["date"] for r in wh.query("SELECT DISTINCT date FROM bronze_fx_rates_daily")}


def test_fx_reaches_back_over_an_outage(wh, world):
    run_collector(fx_collector(wh, world), RunContext(DAY))
    later = DAY + timedelta(days=15)  # the provider was down for two weeks
    summary, error = run_collector(fx_collector(wh, world, later), RunContext(later))
    assert error is None and summary.start == DAY - timedelta(days=6)
    weekdays = {DAY + timedelta(days=n) for n in range(15) if (DAY + timedelta(days=n)).weekday() < 5}
    assert weekdays <= fx_dates(wh)


def test_an_fx_backfill_fills_a_range_and_the_fixing_before_it(wh, world):
    run_collector(fx_collector(wh, world), RunContext(DAY))
    first = min(fx_dates(wh))
    result = backfill(wh, fx_collector(wh, world), date(2026, 9, 12), first - timedelta(days=1), today=DAY)
    assert not result.failed
    # 12 September is a Saturday: its spend converts at Friday's fixing.
    assert min(fx_dates(wh)) == date(2026, 9, 11)
    before = wh.query("SELECT * EXCLUDE (_loaded_at) FROM bronze_fx_rates_daily ORDER BY ALL")
    weekend = backfill(wh, fx_collector(wh, world), date(2026, 9, 19), date(2026, 9, 20), today=DAY)
    assert not weekend.failed
    assert wh.query("SELECT * EXCLUDE (_loaded_at) FROM bronze_fx_rates_daily ORDER BY ALL") == before
    with pytest.raises(ValueError, match="no accounts"):
        backfill(wh, fx_collector(wh, world), date(2026, 9, 12), date(2026, 9, 14), today=DAY, accounts=["1"])


def test_a_media_backfill_older_than_the_rates_names_the_fx_backfill(tmp_path, capsys):
    from adtech.cli import main
    from adtech.warehouse import Warehouse

    db = ["--db", str(tmp_path / "b.duckdb"), "--today", "2026-10-20"]
    assert main(["collect", *db]) == 0 and main(["build", *db]) == 0
    capsys.readouterr()
    media = ["backfill", "--collector", "meta", "--start", "2026-09-12", "--end", "2026-09-20", *db]
    assert main(media) == 2
    command = capsys.readouterr().err.split("first run: adtech ")[1].split()
    assert command[:3] == ["backfill", "--collector", "fx_rates"]
    assert main([*command, *db]) == 0 and main(media) == 0 and main(["build", *db]) == 0
    assert main(["backfill", "--collector", "fx_rates", "--accounts", "1", *media[3:]]) == 2
    wh = Warehouse(str(tmp_path / "b.duckdb"))
    try:
        assert wh.scalar("SELECT MIN(date) FROM silver_media_daily WHERE platform = 'meta'") == date(2026, 9, 12)
    finally:
        wh.close()


def test_accepting_an_empty_answer_shows_what_it_deletes(wh, world, registry, caplog):
    collector(MetaCollector, wh, world).run(RunContext(DAY))
    account = world.advertisers[0].accounts["meta"]
    lost = wh.query(
        "SELECT COUNT(*) AS n, SUM(spend) AS spend FROM bronze_meta_campaign_daily WHERE account_id = ? AND date >= ?",
        [account, date(2026, 10, 13)],
    )[0]
    at_stake = f"{lost['n']} rows on 2 dates (2026-10-13..2026-10-14), spend {lost['spend']:.2f}"
    nxt, faults = date(2026, 10, 16), FaultInjector(mutations={("meta", account): emptied()})
    held = collector(MetaCollector, wh, world, faults, day=nxt).run(RunContext(nxt))
    assert at_stake in str(held.outcomes[account].error)
    collector(MetaCollector, wh, world, faults, day=nxt).run(RunContext(nxt, accept_empty=frozenset({account})))
    line = next(r.getMessage() for r in caplog.records if getattr(r, "event", None) == "accepted_empty")
    assert "deleting " + at_stake in line


@pytest.mark.parametrize("answer", [{"shift": True}, {"drop": "EUR"}])
def test_an_fx_answer_that_loses_a_stored_rate_is_refused(wh, world, answer):
    from adtech.collectors.fx import FxCollector

    real = Platforms.fake(world, DAY).fx
    FxCollector(wh, real, sleep=no_sleep).run(RunContext(DAY))
    before = wh.query("SELECT * EXCLUDE (_loaded_at) FROM bronze_fx_rates_daily ORDER BY ALL")
    with pytest.raises(EmptyResponseError, match="no longer has"):
        FxCollector(wh, _FxAnswer(real, **answer), sleep=no_sleep).run(RunContext(DAY))
    assert wh.query("SELECT * EXCLUDE (_loaded_at) FROM bronze_fx_rates_daily ORDER BY ALL") == before
    confirmed = RunContext(DAY, accept_empty=frozenset({"fx_rates"}))
    if "drop" in answer:
        FxCollector(wh, _FxAnswer(real, **answer), sleep=no_sleep).run(confirmed)
        assert wh.scalar("SELECT count(*) FROM bronze_fx_rates_daily WHERE currency = 'EUR'") == 0
    else:
        # A window with no fixing at all is never written, confirmed or not.
        with pytest.raises(RuntimeError, match="no fixing"):
            FxCollector(wh, _FxAnswer(real, **answer), sleep=no_sleep).run(confirmed)


def test_an_fx_backfill_never_empties_a_range(wh, world):
    from adtech.collectors.fx import FxCollector

    run_collector(fx_collector(wh, world), RunContext(DAY))
    before = wh.query("SELECT * EXCLUDE (_loaded_at) FROM bronze_fx_rates_daily ORDER BY ALL")
    silent = FxCollector(wh, _FxAnswer(Platforms.fake(world, DAY).fx, shift=True), sleep=no_sleep)
    confirmed = RunContext(DAY, "backfill", accept_empty=frozenset({"fx_rates"}))
    with pytest.raises(RuntimeError, match="no fixing"):
        silent.run(confirmed, window=(DAY - timedelta(days=1), DAY - timedelta(days=1)))
    assert wh.query("SELECT * EXCLUDE (_loaded_at) FROM bronze_fx_rates_daily ORDER BY ALL") == before
