from datetime import date, datetime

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
