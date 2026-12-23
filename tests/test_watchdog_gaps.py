"""Gaps the watchdog and the retry run must not fall into."""

from datetime import date, timedelta

import pytest

from adtech.collectors import build_collectors
from adtech.context import RunContext
from adtech.errors import FailureClass, PlatformError
from adtech.monitoring.health import failed_builds, health_check, stale_accounts
from adtech.monitoring.runlog import unresolved_accounts
from adtech.pipeline import no_sleep, run_collector, run_day, simulate
from adtech.registry import ACCOUNTS_TABLE
from adtech.sources.fake_apis import Always, FaultInjector, Platforms, emptied
from adtech.sources.synthetic import World
from adtech.transform.runner import build
from adtech.warehouse import Warehouse

D = date(2026, 10, 20)


@pytest.fixture
def primed():
    wh, world = Warehouse(), World(seed=11, n_advertisers=3)
    simulate(wh, world, today=D - timedelta(days=1), days=10, with_incident=False)
    return wh, world, world.advertisers[0].accounts["meta"]


def test_an_account_failing_longer_than_its_window_is_still_retried_and_reported(primed):
    wh, world, account = primed

    def down():
        return FaultInjector({("meta", account): Always(PlatformError("meta", 503, "down", transient=True))})

    for offset in (0, 1):
        run_day(wh, world, D + timedelta(days=offset), faults=down(), retry_faults=down(), build_models=False)
    # By the third morning the account has no row left in its window: nothing there looks stale.
    third = D + timedelta(days=2)
    run_day(wh, world, third, faults=down(), retry_faults=FaultInjector(), build_models=False)
    held = {r["date"] for r in wh.query("SELECT date FROM bronze_meta_campaign_daily WHERE account_id = ?", [account])}
    assert D - timedelta(days=1) in held, "the retry run must reach the account and fill the date before it ages out"

    run_day(wh, world, third + timedelta(days=1), faults=down(), retry_faults=down(), build_models=False)
    assert account in stale_accounts(wh, third + timedelta(days=1)).get("meta", set())


def test_an_account_empty_for_longer_than_its_window_does_not_go_quiet(primed):
    wh, world, account = primed
    for offset in range(4):
        day = D + timedelta(days=offset)
        faults = FaultInjector(mutations={("meta", account): emptied()})
        run_day(wh, world, day, faults=faults, retry_faults=faults, build_models=False)
        kinds = {a.kind for a in health_check(wh, day) if a.subject == "meta"}
        assert kinds & {"stale_accounts", "silent_accounts"}, f"no alert for the empty account on {day}"


def test_the_last_of_several_runs_in_one_slot_is_the_outcome(primed):
    wh, world, account = primed

    def rerun(down: bool) -> None:
        error = PlatformError("meta", 190, "expired", kind=FailureClass.AUTH)
        faults = FaultInjector({("meta", account): Always(error)}) if down else None
        meta = next(
            c for c in build_collectors(wh, Platforms.fake(world, D, faults), sleep=no_sleep) if c.name == "meta"
        )
        run_collector(meta, RunContext(D))

    for down in (True, False, True, False):  # the same day and mode, so the same scheduled stamp
        rerun(down)
        assert unresolved_accounts(wh, "meta", D) == ({account} if down else set())


def test_a_deactivated_account_is_not_reported_stale(primed):
    wh, world, account = primed
    wh.execute(f"UPDATE {ACCOUNTS_TABLE} SET active = false WHERE account_id = ?", [account])
    run_day(wh, world, D, build_models=False)
    assert account not in stale_accounts(wh, D).get("meta", set())


def test_a_failed_rebuild_after_a_good_build_the_same_day_is_reported(primed):
    wh, _, _ = primed
    assert build(wh, D).ok
    wh.execute("DELETE FROM bronze_fx_rates_daily WHERE currency = 'EUR'")
    assert not build(wh, D).ok
    assert "silver_media_daily" in {r["model"] for r in failed_builds(wh, D)}


def test_a_registry_edit_rebuilds_incremental_silver_whole(primed):
    wh, _, account = primed
    assert build(wh, D).ok
    wh.execute(f"UPDATE {ACCOUNTS_TABLE} SET advertiser_name = 'Renamed Co' WHERE account_id = ?", [account])
    summary = build(wh, D)
    assert "silver_media_daily" not in summary.since, "an edited registry must not be merged incrementally"
    old_names = "SELECT COUNT(*) FROM silver_media_daily WHERE account_id = ? AND advertiser_name <> 'Renamed Co'"
    assert wh.scalar(old_names, [account]) == 0
    assert "silver_media_daily" in build(wh, D).since, "an unchanged registry builds incrementally again"
