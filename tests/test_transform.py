from datetime import date, datetime, timedelta

import pytest

from adtech.pipeline import simulate
from adtech.transform.runner import MODELS, Model, build, render, validate_registry, with_upstream

TODAY = date(2026, 10, 20)


@pytest.fixture
def loaded(wh, world):
    simulate(wh, world, today=TODAY, days=21, with_incident=False)
    return wh


def test_the_registry_builds_every_model_after_its_sources():
    validate_registry()


def test_a_model_listed_before_its_source_is_caught():
    with pytest.raises(ValueError, match="before they are built"):
        validate_registry([Model("gold_a", ("silver_b",)), Model("silver_b", ("bronze_c",))])


def test_a_narrowed_run_takes_the_upstream_models_along():
    assert [m.name for m in with_upstream(["gold_pacing"])] == [
        "silver_fx_rates",
        "silver_media_plan",
        "silver_media_daily",
        "silver_conversions_daily",
        "gold_plan_line_daily",
        "gold_pacing",
    ]


def test_every_dollar_is_either_in_a_plan_line_or_in_unmapped_spend(loaded):
    silver = loaded.scalar("SELECT SUM(cost_usd) FROM silver_media_daily")
    planned = loaded.scalar("SELECT SUM(cost_usd) FROM gold_plan_line_daily")
    unmapped = loaded.scalar("SELECT SUM(cost_usd) FROM gold_unmapped_spend")
    assert planned + unmapped == silver  # exact to the micro-dollar: money is DECIMAL end to end
    assert unmapped > 0


def test_silver_has_every_bronze_media_row(loaded):
    bronze = sum(
        loaded.row_count(t)
        for t in (
            "bronze_google_ads_campaign_daily",
            "bronze_meta_campaign_daily",
            "bronze_tiktok_campaign_daily",
            "bronze_dv360_io_daily",
        )
    )
    assert loaded.row_count("silver_media_daily") == bronze


def test_weekends_get_a_rate(loaded):
    weekend = loaded.scalar("SELECT COUNT(*) FROM silver_fx_rates WHERE dayofweek(date) IN (0, 6)")
    assert weekend > 0


def test_a_failing_model_leaves_yesterdays_table(loaded):
    before = loaded.query("SELECT * FROM gold_pacing ORDER BY plan_line_id")

    def broken(model, as_of, *since):
        return "SELECT * FROM no_such_table" if model.name == "gold_pacing" else render(model, as_of, *since)

    summary = build(loaded, TODAY, sql=broken)
    assert list(summary.failed) == ["gold_pacing"]
    assert loaded.query("SELECT * FROM gold_pacing ORDER BY plan_line_id") == before
    assert not loaded.table_exists("_stg_gold_pacing")


def test_a_broken_check_leaves_yesterdays_table_and_downstream_still_builds(loaded):
    before = loaded.row_count("silver_media_daily")
    loaded.execute("DELETE FROM config_platform_accounts WHERE platform = 'meta'")
    summary = build(loaded, TODAY)
    assert list(summary.failed) == ["silver_media_daily"]
    assert "registry" in str(summary.failed["silver_media_daily"])
    assert loaded.row_count("silver_media_daily") == before
    assert "gold_pacing" in summary.built


def test_a_source_without_todays_load_is_reported_not_fatal(loaded):
    summary = build(loaded, TODAY + timedelta(days=1))
    assert summary.ok
    assert "bronze_meta_campaign_daily" in summary.stale_sources


PACING = next(m for m in MODELS if m.name == "gold_pacing")


def test_pacing_against_a_linear_flight(wh):
    wh.execute("""CREATE TABLE silver_media_plan AS SELECT * FROM (VALUES
        ('PL0001', 'Acme', 'meta', 'Reach', DATE '2026-11-01', DATE '2026-11-30', 30, 3000.0, 1000000),
        ('PL0002', 'Acme', 'meta', 'Reach', DATE '2026-11-01', DATE '2026-11-30', 30, 3000.0, 1000000),
        ('PL0003', 'Acme', 'meta', 'Reach', DATE '2026-11-01', DATE '2026-11-30', 30, 3000.0, 1000000),
        ('PL0004', 'Acme', 'meta', 'Reach', DATE '2026-11-20', DATE '2026-11-30', 11, 3000.0, 1000000),
        ('PL0005', 'Acme', 'meta', 'Reach', DATE '2026-10-01', DATE '2026-10-31', 31, 3000.0, 1000000)
    ) AS t(plan_line_id, advertiser_name, platform, objective, flight_start, flight_end, flight_days,
           budget_usd, planned_impressions)""")
    wh.execute("""CREATE TABLE gold_plan_line_daily AS SELECT * FROM (VALUES
        ('PL0001', DATE '2026-11-05', 1200.0, 100000, 1000, 10),
        ('PL0002', DATE '2026-11-05', 950.0, 100000, 1000, 10),
        ('PL0003', DATE '2026-11-05', 500.0, 100000, 1000, 0),
        ('PL0005', DATE '2026-10-15', 2900.0, 100000, 1000, 10)
    ) AS t(plan_line_id, date, cost_usd, impressions, clicks, conversions)""")
    wh.execute(f"CREATE TABLE p AS {render(PACING, date(2026, 11, 11))}")
    rows = {r["plan_line_id"]: r for r in wh.query("SELECT * FROM p")}
    assert rows["PL0001"]["expected_spend_usd"] == 1000.0  # 10 of 30 days complete
    assert (rows["PL0001"]["pacing_index"], rows["PL0001"]["status"]) == (1.2, "over")
    assert rows["PL0001"]["projected_spend_usd"] == 3600.0
    assert rows["PL0002"]["status"] == "on track"
    assert (rows["PL0003"]["status"], rows["PL0003"]["cpa_usd"]) == ("under", None)
    assert rows["PL0004"]["status"] == "not started"
    assert rows["PL0005"]["status"] == "finished"


def test_the_morning_build_carries_its_load_time(loaded):
    assert loaded.last_loaded("bronze_google_ads_campaign_daily") == datetime(2026, 10, 20, 7, 0)


def test_an_incremental_build_equals_a_full_rebuild(loaded, world):
    from adtech.pipeline import run_day

    run_day(loaded, world, TODAY + timedelta(days=1), build_models=False)
    summary = build(loaded, TODAY + timedelta(days=1), built_at=datetime(2026, 10, 21, 8, 25))
    assert summary.since["silver_media_daily"] == TODAY + timedelta(days=1) - timedelta(days=7)
    incremental = {
        t: loaded.query(f"SELECT * FROM {t} ORDER BY ALL") for t in ("silver_media_daily", "silver_conversions_daily")
    }
    build(loaded, TODAY + timedelta(days=1), built_at=datetime(2026, 10, 21, 9), full_refresh=True)
    for table, rows in incremental.items():
        assert loaded.query(f"SELECT * FROM {table} ORDER BY ALL") == rows, table


def test_duplicate_keys_in_bronze_fail_the_unique_check(loaded):
    before = loaded.row_count("silver_media_daily")
    loaded.execute(
        "INSERT INTO bronze_meta_campaign_daily SELECT * FROM bronze_meta_campaign_daily WHERE date = ?",
        [TODAY - timedelta(days=1)],
    )
    summary = build(loaded, TODAY, built_at=datetime(2026, 10, 20, 12))
    assert "unique" in str(summary.failed["silver_media_daily"])
    assert loaded.row_count("silver_media_daily") == before


def test_every_build_is_recorded_in_the_build_log(loaded):
    rows = loaded.query("SELECT model, status FROM ops_build_log ORDER BY model")
    assert {r["model"] for r in rows} == {m.name for m in MODELS} and {r["status"] for r in rows} == {"built"}
