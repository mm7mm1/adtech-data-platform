from datetime import date, datetime

import pytest

from adtech.cli import main
from adtech.monitoring.freshness import FreshnessCheck, lagging_tables
from adtech.pipeline import simulate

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


def test_init_warehouse_is_for_bigquery_only(tmp_path, monkeypatch):
    monkeypatch.delenv("ADTECH_WAREHOUSE", raising=False)
    assert main(["init-warehouse", "--db", str(tmp_path / "x.duckdb")]) == 2
