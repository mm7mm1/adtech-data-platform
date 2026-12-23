from datetime import date, datetime, timedelta

import pytest

from adtech import cli
from adtech.cli import main
from adtech.collectors import build_collectors
from adtech.context import RunContext
from adtech.monitoring.freshness import FreshnessCheck, lagging_tables
from adtech.pipeline import collect, no_sleep, run_day, simulate
from adtech.sources.fake_apis import Platforms
from adtech.sources.synthetic import World
from adtech.warehouse import Warehouse

TODAY = date(2026, 10, 20)


def test_the_retry_run_heals_the_incident_morning(wh, world):
    results = simulate(wh, world, today=TODAY, days=5)
    last = results[-1]
    meta_account = world.advertisers[0].accounts["meta"]
    assert list(last.morning.skipped["meta"]) == [meta_account]
    assert "tiktok" not in last.morning.skipped  # its rate limit was absorbed by the in-run retry
    assert [s.written for s in last.retry.summaries if s.written] == [[meta_account]]
    assert (
        wh.stale_keys(
            "bronze_meta_campaign_daily", "account_id", start=date(2026, 10, 17), end=date(2026, 10, 19), today=TODAY
        )
        == set()
    )
    assert last.ok and len(last.builds) == 2


def test_freshness_flags_only_what_fell_behind(wh):
    schema = {"date": "DATE", "account_id": "VARCHAR"}
    for table, last in (
        ("fresh", date(2026, 10, 19)),
        ("behind", date(2026, 10, 17)),
        ("weekend_fx", date(2026, 10, 17)),
    ):
        wh.replace_window(
            table,
            schema,
            [{"date": last, "account_id": "a"}],
            start=last,
            end=last,
            loaded_at=datetime(2026, 10, 20, 7),
        )
    checks = [
        FreshnessCheck("fresh"),
        FreshnessCheck("behind"),
        FreshnessCheck("weekend_fx", max_lag_days=3),
        FreshnessCheck("missing"),
    ]
    lagging = lagging_tables(wh, TODAY, checks)
    assert [(lag.table, lag.lag_days) for lag in lagging] == [("behind", 3), ("missing", None)]


def test_demo_command_runs_end_to_end(tmp_path, capsys):
    code = main(["demo", "--db", str(tmp_path / "demo.duckdb"), "--days", "10"])
    out = capsys.readouterr().out
    assert code == 0
    assert "skipped: " in out and "Pacing of the" in out and "Spend outside the plan" in out


def test_the_watchdog_flags_a_volume_drop(wh, world):
    from adtech.monitoring.health import volume_drops

    simulate(wh, world, today=TODAY, days=20, with_incident=False)
    assert volume_drops(wh, TODAY) == []
    wh.execute("DELETE FROM bronze_meta_campaign_daily WHERE date = ? AND account_id <> ?", [date(2026, 10, 19), "x"])
    drops = volume_drops(wh, TODAY)
    assert [d.table for d in drops] == ["bronze_meta_campaign_daily"] and drops[0].rows == 0


def test_a_clean_day_raises_no_alert(wh, world):
    from adtech.monitoring.health import health_check

    simulate(wh, world, today=TODAY, days=10, with_incident=False)
    assert health_check(wh, TODAY) == []


@pytest.mark.parametrize("variable", ["CLOUD_RUN_JOB", "K_SERVICE"])
@pytest.mark.parametrize("command", ["collect", "build", "health", "demo"])
def test_duckdb_is_refused_on_cloud_run(tmp_path, monkeypatch, capsys, variable, command):
    # A DuckDB file on Cloud Run lives in the execution's memory and is gone when the job ends.
    monkeypatch.setenv(variable, "adtech-collect-meta")
    monkeypatch.delenv("ADTECH_WAREHOUSE", raising=False)
    db = tmp_path / "ephemeral.duckdb"
    assert main([command, "--db", str(db)]) == 2
    assert not db.exists()
    assert f"{variable} is set: this is Cloud Run" in capsys.readouterr().out


@pytest.fixture
def real_clock(monkeypatch):
    """Deployed jobs run on the system clock; this one is set by the test."""
    now = {"at": datetime(2026, 10, 20, 7)}
    monkeypatch.setenv("ADTECH_CLOCK", "system")
    monkeypatch.setattr(cli, "wall_clock", lambda: now["at"])
    return now


def test_a_run_started_by_hand_after_the_build_reaches_the_next_build(tmp_path, real_clock):
    db = str(tmp_path / "late.duckdb")
    size = ["--seed", "11", "--advertisers", "2"]
    small, start = World(seed=11, n_advertisers=2), TODAY - timedelta(days=12)
    wh = Warehouse(db)
    simulate(wh, small, today=start, days=3, with_incident=False)
    for offset in range(1, 12):  # Meta's schedule is paused; everything else runs and builds
        day = start + timedelta(days=offset)
        others = [c for c in build_collectors(wh, Platforms.fake(small, day), sleep=no_sleep) if c.name != "meta"]
        collect(others, RunContext(day))
    wh.close()

    def adtech(at, *args):
        real_clock["at"] = datetime.combine(TODAY, at)
        assert main([*args, "--today", str(TODAY), "--db", db, *size]) == 0

    others = ["media_plan", "fx_rates", "google_ads", "tiktok", "dv360", "cm360"]
    adtech(datetime(2026, 1, 1, 7).time(), "collect", "--only", *others)
    adtech(datetime(2026, 1, 1, 8, 25).time(), "build")
    adtech(datetime(2026, 1, 1, 9, 40).time(), "collect", "--only", "meta")  # catches up over the pause
    adtech(datetime(2026, 1, 1, 11, 25).time(), "build")

    wh = Warehouse(db)
    try:
        assert wh.last_loaded("bronze_meta_campaign_daily") == datetime(2026, 10, 20, 9, 40)
        built = wh.query("SELECT DISTINCT _loaded_at AS at FROM ops_build_log WHERE as_of = ? ORDER BY 1", [TODAY])
        assert [r["at"] for r in built] == [datetime(2026, 10, 20, 8, 25), datetime(2026, 10, 20, 11, 25)]
        bronze = wh.query("SELECT date, SUM(spend) AS v FROM bronze_meta_campaign_daily GROUP BY 1 ORDER BY 1")
        silver = (
            "SELECT date, SUM(cost_local) AS v FROM silver_media_daily WHERE platform = 'meta' GROUP BY 1 ORDER BY 1"
        )
        assert wh.query(silver) == bronze
    finally:
        wh.close()


@pytest.mark.parametrize("minutes", [1, -25], ids=["logged during the build", "logged before it"])
def test_a_run_a_build_may_have_missed_reaches_the_next_one(wh, world, minutes):
    from adtech.transform.runner import build, render

    simulate(wh, world, today=TODAY, days=3, with_incident=False)
    started = datetime(2026, 10, 20, 12)
    old = TODAY - timedelta(days=30)

    def log_a_backfill() -> None:
        from adtech.monitoring.runlog import RUN_LOG, RUN_LOG_SCHEMA

        row = dict.fromkeys(RUN_LOG_SCHEMA)
        row.update(run_id="late", run_date=TODAY, collector="meta", mode="backfill", status="succeeded")
        row.update(window_start=old, window_end=old)
        wh.append(RUN_LOG, RUN_LOG_SCHEMA, [row], loaded_at=started + timedelta(minutes=minutes))

    def sql(model, as_of, since):
        if model.name == "gold_pacing":  # silver is merged already, so this build did not see the row
            log_a_backfill()
        return render(model, as_of, since)

    assert build(wh, TODAY, built_at=started, sql=sql).ok
    assert build(wh, TODAY, built_at=started + timedelta(hours=1)).since["silver_media_daily"] == old


def test_the_log_row_is_stamped_when_the_run_ends(wh, world, registry):
    from adtech.monitoring.runlog import RUN_LOG

    ticks = iter(datetime(2026, 10, 20, 9, minute) for minute in range(60))
    ctx = RunContext(TODAY, clock=lambda: next(ticks))
    meta = next(c for c in build_collectors(wh, Platforms.fake(world, TODAY), sleep=no_sleep) if c.name == "meta")
    assert not collect([meta], ctx).failed
    assert ctx.loaded_at == wh.last_loaded("bronze_meta_campaign_daily")
    assert wh.last_loaded(RUN_LOG) > ctx.loaded_at


def test_a_backfill_carries_the_time_it_ran(tmp_path, real_clock):
    db = str(tmp_path / "backfill.duckdb")
    real_clock["at"] = datetime(2026, 10, 20, 16, 5)
    window = ["--start", "2026-10-05", "--end", "2026-10-11"]
    assert main(["backfill", "--collector", "fx_rates", *window, "--db", db]) == 0
    assert main(["backfill", "--collector", "meta", *window, "--db", db]) == 0
    wh = Warehouse(db)
    try:
        assert wh.last_loaded("bronze_meta_campaign_daily") == real_clock["at"]
    finally:
        wh.close()


def test_a_run_after_the_build_is_stamped_after_it_without_a_clock(tmp_path, monkeypatch):
    # On the synthetic calendar a morning run is stamped 07:00, before the build that has already run.
    monkeypatch.delenv("ADTECH_CLOCK", raising=False)
    db = ["--today", str(TODAY), "--db", str(tmp_path / "x.duckdb"), "--seed", "11", "--advertisers", "2"]
    assert main(["collect", *db]) == 0 and main(["build", *db]) == 0
    assert main(["collect", "--only", "meta", *db]) == 0
    wh = Warehouse(db[3])
    try:
        assert wh.last_loaded("ops_run_log") > wh.last_loaded("ops_build_log")
    finally:
        wh.close()


def test_health_at_dawn_does_not_expect_todays_runs(tmp_path, real_clock, capsys):
    db = str(tmp_path / "x.duckdb")
    wh = Warehouse(db)
    simulate(wh, World(seed=11, n_advertisers=2), today=TODAY - timedelta(days=1), days=10, with_incident=False)
    wh.close()
    real_clock["at"] = datetime(2026, 10, 20, 6, 30)
    main(["health", "--db", db])
    dawn = capsys.readouterr()
    real_clock["at"] = datetime(2026, 10, 20, 12)
    assert main(["health", "--db", db]) == 1
    noon = capsys.readouterr()
    assert "missed_" not in dawn.out + dawn.err and "missed_" in noon.out + noon.err


def test_a_day_that_has_not_come_yet_is_refused(tmp_path, real_clock, capsys):
    db = tmp_path / "x.duckdb"
    assert main(["build", "--today", "2026-10-21", "--db", str(db)]) == 2
    assert "has not come yet" in capsys.readouterr().err and not db.exists()


def test_the_demo_date_is_for_duckdb_only(monkeypatch):
    from argparse import Namespace

    monkeypatch.delenv("ADTECH_CLOCK", raising=False)
    monkeypatch.setattr(cli, "wall_clock", lambda: datetime(2026, 12, 23, 9))
    dates = {w: cli.default_today("build", cli.run_clock(Namespace(warehouse=w))) for w in ("duckdb", "bigquery")}
    assert dates == {"duckdb": cli.DEMO_TODAY, "bigquery": date(2026, 12, 23)}


def test_a_day_without_a_build_is_reported_once_the_build_is_due(wh, world):
    from adtech.monitoring.health import health_check

    simulate(wh, world, today=TODAY, days=10, with_incident=False)
    next_day = TODAY + timedelta(days=1)
    run_day(wh, world, next_day, build_models=False)

    def missed(now=None):
        return [a.line() for a in health_check(wh, next_day, now=now) if a.kind == "missed_build"]

    assert len(missed()) == 1 and "no build of any model on 2026-10-21" in missed()[0]
    assert missed(datetime(2026, 10, 21, 8, 30)) == []  # the 08:25 build may still be running
    assert len(missed(datetime(2026, 10, 21, 9))) == 1


def test_a_run_that_is_not_due_yet_is_not_missed(wh, world):
    from adtech.monitoring.health import health_check

    simulate(wh, world, today=TODAY, days=10, with_incident=False)
    dawn = datetime(2026, 10, 21, 6, 30)

    def missed(now):
        return {a.kind for a in health_check(wh, dawn.date(), now=now) if a.kind.startswith("missed")}

    assert missed(dawn) == set()
    assert missed(dawn.replace(hour=12)) == {"missed_run", "missed_build"}


def test_silver_and_gold_left_behind_fresh_bronze_are_flagged(wh, world):
    simulate(wh, world, today=TODAY, days=10, with_incident=False)
    for offset in (1, 2):
        run_day(wh, world, TODAY + timedelta(days=offset), build_models=False)
    behind = [lag.table for lag in lagging_tables(wh, TODAY + timedelta(days=2))]
    assert behind == ["silver_media_daily", "silver_conversions_daily", "gold_plan_line_daily"]


def test_init_warehouse_is_for_bigquery_only(tmp_path, monkeypatch):
    monkeypatch.delenv("ADTECH_WAREHOUSE", raising=False)
    assert main(["init-warehouse", "--db", str(tmp_path / "x.duckdb")]) == 2
