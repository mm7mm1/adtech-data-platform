import logging
from datetime import date

import pytest

from adtech.collectors.cm360 import Cm360Collector
from adtech.collectors.dv360 import Dv360Collector
from adtech.collectors.google_ads import GoogleAdsCollector
from adtech.collectors.meta import MetaCollector
from adtech.collectors.tiktok import TikTokCollector
from adtech.context import NORMAL, RETRY, RunContext
from adtech.errors import PlatformError
from adtech.pipeline import no_sleep
from adtech.sources.fake_apis import Always, FaultInjector, Platforms

DAY1, DAY2 = date(2026, 10, 14), date(2026, 10, 15)
COLLECTORS = [
    (GoogleAdsCollector, "google_ads"),
    (MetaCollector, "meta"),
    (TikTokCollector, "tiktok"),
    (Dv360Collector, "dv360"),
    (Cm360Collector, "cm360"),
]


def run(wh, world, day, cls, faults=None, mode=NORMAL, sleeps=None):
    api = getattr(Platforms.fake(world, day, faults), cls.name)
    collector = cls(wh, api, sleep=sleeps.append if sleeps is not None else no_sleep)
    return collector.run(RunContext(day, mode))


def accounts(world, platform):
    return sorted(a.accounts[platform] for a in world.advertisers)


@pytest.mark.parametrize("cls, platform", COLLECTORS)
def test_every_collector_loads_every_account_over_its_window(wh, world, registry, cls, platform):
    summary = run(wh, world, DAY2, cls)
    assert summary.written == accounts(world, platform) and not summary.skipped
    bounds = wh.query(f"SELECT MIN(date) AS lo, MAX(date) AS hi FROM {cls.table}")[0]
    assert (bounds["lo"], bounds["hi"]) == RunContext(DAY2).window(cls.window_days)


def test_bronze_holds_what_the_platform_reported(wh, world, registry):
    run(wh, world, DAY2, GoogleAdsCollector)
    loaded = {
        (r["campaign_id"], r["date"]): r["impressions"]
        for r in wh.query("SELECT campaign_id, date, impressions FROM bronze_google_ads_campaign_daily")
    }
    expected = {}
    for campaign in world.campaigns:
        if campaign.platform != "google_ads":
            continue
        for day in (date(2026, 10, 12), date(2026, 10, 13), date(2026, 10, 14)):
            reported = world.reported(campaign, day, DAY2)
            if reported:
                expected[(campaign.campaign_id, day)] = reported.impressions
    assert loaded == expected


def test_restated_days_are_replaced_not_duplicated(wh, world, registry):
    run(wh, world, DAY1, MetaCollector)
    run(wh, world, DAY2, MetaCollector)
    duplicates = wh.scalar(
        "SELECT COUNT(*) FROM (SELECT date, campaign_id FROM bronze_meta_campaign_daily "
        "GROUP BY ALL HAVING COUNT(*) > 1)"
    )
    assert duplicates == 0
    campaign = next(c for c in world.campaigns if c.platform == "meta" and c.start < date(2026, 10, 1))
    restated = wh.scalar(
        "SELECT impressions FROM bronze_meta_campaign_daily WHERE campaign_id = ? AND date = ?",
        [campaign.campaign_id, date(2026, 10, 13)],
    )
    assert restated == world.reported(campaign, date(2026, 10, 13), DAY2).impressions


def test_a_transient_error_is_retried_within_the_run(wh, world, registry):
    account = world.advertisers[0].accounts["tiktok"]
    faults = FaultInjector({("tiktok", account): [PlatformError("tiktok", 40100, "too many requests", transient=True)]})
    sleeps = []
    summary = run(wh, world, DAY2, TikTokCollector, faults, sleeps=sleeps)
    assert account in summary.written and not summary.skipped
    # One wait: the first backoff step, 5 s, scaled down by at most half by the jitter.
    assert len(sleeps) == 1 and 2.5 <= sleeps[0] <= 5.0


def test_a_failed_account_is_skipped_and_keeps_its_rows(wh, world, registry, caplog):
    run(wh, world, DAY1, MetaCollector)
    account = world.advertisers[0].accounts["meta"]
    query = (
        "SELECT date, campaign_id, impressions, _loaded_at FROM bronze_meta_campaign_daily "
        "WHERE account_id = ? ORDER BY 1, 2"
    )
    before = wh.query(query, [account])
    faults = FaultInjector({("meta", account): Always(PlatformError("meta", 190, "access token expired"))})
    with caplog.at_level(logging.ERROR):
        summary = run(wh, world, DAY2, MetaCollector, faults)
    assert list(summary.skipped) == [account]
    assert wh.query(query, [account]) == before
    assert faults.calls[("meta", account)] == 1  # a permanent error is not retried
    others = wh.scalar(
        "SELECT MIN(CAST(_loaded_at AS DATE)) FROM bronze_meta_campaign_daily WHERE account_id <> ? AND date >= ?",
        [account, date(2026, 10, 12)],
    )
    assert others == DAY2
    assert f"skipped: {account}: 190" in caplog.text


def test_every_account_failing_fails_the_run_and_leaves_the_table(wh, world, registry):
    run(wh, world, DAY1, Dv360Collector)
    before = wh.query("SELECT * FROM bronze_dv360_io_daily ORDER BY ALL")
    faults = FaultInjector(
        {("dv360", a): Always(PlatformError("dv360", 403, "no access")) for a in accounts(world, "dv360")}
    )
    with pytest.raises(RuntimeError, match="every account failed; skipped: .*403"):
        run(wh, world, DAY2, Dv360Collector, faults)
    assert wh.query("SELECT * FROM bronze_dv360_io_daily ORDER BY ALL") == before


def test_an_empty_registry_fails_the_run(wh, world):
    with pytest.raises(RuntimeError, match="no active accounts"):
        run(wh, world, DAY2, GoogleAdsCollector)


def test_an_account_unknown_to_the_platform_is_skipped_with_403(wh, world, registry):
    wh.execute(
        "INSERT INTO config_platform_accounts VALUES ('google_ads', '1000000001', 'Gone', 'ADV999', "
        "'Gone', NULL, TRUE, TIMESTAMP '2026-09-01 00:00:00')"
    )
    summary = run(wh, world, DAY2, GoogleAdsCollector)
    assert {k: v.status for k, v in summary.skipped.items()} == {"1000000001": 403}


def test_the_retry_run_refetches_only_what_the_morning_skipped(wh, world, registry):
    run(wh, world, DAY1, MetaCollector)
    account = world.advertisers[1].accounts["meta"]
    run(wh, world, DAY2, MetaCollector, FaultInjector({("meta", account): Always(PlatformError("meta", 2, ""))}))
    retry_faults = FaultInjector()
    summary = run(wh, world, DAY2, MetaCollector, retry_faults, mode=RETRY)
    assert summary.written == [account]
    assert set(retry_faults.calls) == {("meta", account)}
    start, end = RunContext(DAY2).window(3)
    assert wh.stale_keys("bronze_meta_campaign_daily", "account_id", start=start, end=end, today=DAY2) == set()


def test_the_retry_run_does_nothing_when_nothing_is_stale(wh, world, registry):
    run(wh, world, DAY2, TikTokCollector)
    faults = FaultInjector()
    summary = run(wh, world, DAY2, TikTokCollector, faults, mode=RETRY)
    assert summary.written == [] and not faults.calls
