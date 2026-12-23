"""The reconciliation engine on small hand-made pairs, where every expected number is known."""

from datetime import date

import pytest

from adtech.migration.reconcile import (
    CutoverCriteria,
    Measure,
    TablePair,
    cutover_readiness,
    load_config,
    reconcile_pair,
)

D1, D2 = date(2026, 11, 1), date(2026, 11, 2)


@pytest.fixture
def pair_wh(wh):
    wh.execute("ATTACH ':memory:' AS legacy")
    wh.execute("CREATE TABLE legacy.old (day DATE, acct BIGINT, amount DOUBLE)")
    wh.execute("CREATE TABLE new_t (date DATE, account_id VARCHAR, amount DECIMAL(18, 6))")
    return wh


def pair(critical=True, abs_tol=0.01, rel_tol=0.0):
    return TablePair(
        name="demo",
        legacy="legacy.old",
        target="new_t",
        keys=("date", "account_id"),
        columns={"date": "day", "account_id": "CAST(acct AS VARCHAR)", "amount": "amount"},
        measures=(Measure("amount", abs_tolerance=abs_tol, rel_tolerance=rel_tol),),
        critical=critical,
    )


def load(wh, legacy, new):
    if legacy:
        wh.execute("INSERT INTO legacy.old VALUES " + ", ".join(f"(DATE '{d}', {a}, {v})" for d, a, v in legacy))
    if new:
        wh.execute("INSERT INTO new_t VALUES " + ", ".join(f"(DATE '{d}', '{a}', {v})" for d, a, v in new))


def test_identical_sides_pass(pair_wh):
    load(pair_wh, [(D1, 1, 10.0), (D2, 1, 20.0)], [(D1, 1, 10.0), (D2, 1, 20.0)])
    report = reconcile_pair(pair_wh, pair(), D1, D2, max_daily_drift_pct=0.1)
    assert report.status == "PASS" and report.dates_compared == 2


def test_tolerance_separates_noise_from_differences(pair_wh):
    load(pair_wh, [(D1, 1, 10.004), (D1, 2, 10.5)], [(D1, 1, 10.0), (D1, 2, 10.0)])
    report = reconcile_pair(pair_wh, pair(), D1, D1, max_daily_drift_pct=100)
    assert (report.within_tolerance["amount"], report.mismatched["amount"]) == (1, 1)


def test_a_value_against_null_is_a_difference(pair_wh):
    # A day large enough that the drift check alone would let 250 slip through.
    load(pair_wh, [(D1, 1, 1_000_000.0), (D1, 2, "NULL")], [(D1, 1, 1_000_000.0), (D1, 2, 250)])
    report = reconcile_pair(pair_wh, pair(), D1, D1, max_daily_drift_pct=0.1)
    assert report.mismatched["amount"] == 1 and report.status == "FAIL"


def test_null_on_both_sides_matches(pair_wh):
    load(pair_wh, [(D1, 1, "NULL")], [(D1, 1, "NULL")])
    assert reconcile_pair(pair_wh, pair(), D1, D1, max_daily_drift_pct=0.1).mismatched["amount"] == 0


def test_relative_tolerance_scales_with_the_value(pair_wh):
    load(pair_wh, [(D1, 1, 10_000.0)], [(D1, 1, 10_000.5)])
    loose = reconcile_pair(pair_wh, pair(abs_tol=0, rel_tol=0.0001), D1, D1, max_daily_drift_pct=100)
    tight = reconcile_pair(pair_wh, pair(abs_tol=0, rel_tol=0.00001), D1, D1, max_daily_drift_pct=100)
    assert (loose.mismatched["amount"], tight.mismatched["amount"]) == (0, 1)


def test_missing_extra_and_duplicate_keys_are_each_counted(pair_wh):
    load(pair_wh, [(D1, 1, 1.0), (D1, 1, 1.0), (D1, 2, 2.0)], [(D1, 1, 2.0), (D1, 3, 3.0)])
    report = reconcile_pair(pair_wh, pair(), D1, D1, max_daily_drift_pct=0.1)
    assert (report.duplicate_keys_legacy, report.missing_in_target, report.extra_in_target) == (1, 1, 1)
    assert report.status == "FAIL" and report.examples["missing_in_target"][0]["account_id"] == "2"


def test_daily_totals_flag_the_drifting_date_only(pair_wh):
    load(pair_wh, [(D1, 1, 100.0), (D2, 1, 100.0)], [(D1, 1, 100.0), (D2, 1, 90.0)])
    report = reconcile_pair(pair_wh, pair(), D1, D2, max_daily_drift_pct=0.1)
    assert [(d, m) for d, m, *_ in report.daily_drift] == [(str(D2), "amount")]


def test_a_non_critical_pair_warns_without_blocking(pair_wh):
    load(pair_wh, [(D1, 1, 1.0)], [])
    report = reconcile_pair(pair_wh, pair(critical=False), D1, D1, max_daily_drift_pct=0.1)
    readiness = cutover_readiness([report], CutoverCriteria(min_dates=1))
    assert report.status == "WARN" and readiness.ready and readiness.warnings


def test_too_few_dates_block_the_cutover(pair_wh):
    load(pair_wh, [(D1, 1, 1.0)], [(D1, 1, 1.0)])
    report = reconcile_pair(pair_wh, pair(), D1, D1, max_daily_drift_pct=0.1)
    readiness = cutover_readiness([report], CutoverCriteria(min_dates=7))
    assert not readiness.ready and "1 dates compared" in readiness.blockers[0]


def test_a_pair_must_map_every_key_and_measure():
    with pytest.raises(ValueError, match="no column mapping"):
        TablePair("bad", "legacy.x", "y", ("date", "id"), {"date": "d"}, ())


def test_a_mapped_column_that_nothing_compares_is_refused():
    with pytest.raises(ValueError, match="neither a key nor a measure"):
        TablePair("bad", "legacy.x", "y", ("date",), {"date": "d", "clicks": "clicks"}, ())


def test_columns_that_are_not_compared_are_named(pair_wh):
    pair_wh.execute("ALTER TABLE new_t ADD COLUMN currency VARCHAR")
    load(pair_wh, [(D1, 1, 1.0)], [])
    pair_wh.execute(f"INSERT INTO new_t VALUES (DATE '{D1}', '1', 1.0, 'EUR')")
    report = reconcile_pair(pair_wh, pair(), D1, D1, max_daily_drift_pct=0.1)
    readiness = cutover_readiness([report], CutoverCriteria(min_dates=1))
    assert report.not_compared == ["currency"]
    assert readiness.ready and readiness.warnings == ["demo: not compared: currency"]


@pytest.mark.parametrize(
    "name, legacy",
    [("google_ads", "gads_campaign_stats"), ("meta", "fb_insights"), ("tiktok", "tt_report"), ("dv360", "dv360_io")],
)
def test_wrong_clicks_block_the_cutover(wh, world, name, legacy):
    from adtech.migration.legacy import build_legacy
    from adtech.pipeline import simulate

    day = date(2026, 10, 20)
    simulate(wh, world, today=day, days=2, with_incident=False)
    build_legacy(wh)
    wh.execute(f"UPDATE legacy.{legacy} SET clicks = clicks + 1")
    media = next(p for p in load_config()[0] if p.name.startswith(name))
    report = reconcile_pair(wh, media, date(2026, 10, 17), date(2026, 10, 19), max_daily_drift_pct=0.1)
    assert report.status == "FAIL" and report.mismatched["clicks"] == report.legacy_rows


def test_the_shipped_pair_config_loads():
    pairs, criteria = load_config()
    assert len(pairs) == 6 and criteria.min_dates == 7
    assert [p.name for p in pairs if not p.critical] == ["fx_rates_daily"]
