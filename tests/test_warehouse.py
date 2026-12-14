from datetime import date, datetime, timedelta

import duckdb
import pytest

from adtech.warehouse import SchemaMismatch

SCHEMA = {"date": "DATE", "account_id": "VARCHAR", "value": "BIGINT"}
DAY1, DAY2 = datetime(2026, 11, 1, 7), datetime(2026, 11, 2, 7)


def rows(account, first, last, value):
    day, out = first, []
    while day <= last:
        out.append({"date": day, "account_id": account, "value": value})
        day += timedelta(days=1)
    return out


def snapshot(wh):
    return wh.query("SELECT date, account_id, value, _loaded_at FROM t ORDER BY 1, 2")


def seed(wh):
    initial = rows("a", date(2026, 10, 1), date(2026, 10, 10), 1) + rows("b", date(2026, 10, 1), date(2026, 10, 10), 1)
    wh.replace_window("t", SCHEMA, initial, start=date(2026, 10, 1), end=date(2026, 10, 10), loaded_at=DAY1)


def test_window_rewrite_leaves_history_outside_it(wh):
    seed(wh)
    new = rows("a", date(2026, 10, 8), date(2026, 10, 10), 2) + rows("b", date(2026, 10, 8), date(2026, 10, 10), 2)
    wh.replace_window("t", SCHEMA, new, start=date(2026, 10, 8), end=date(2026, 10, 10), loaded_at=DAY2)
    assert wh.row_count("t") == 20
    assert wh.scalar("SELECT COUNT(*) FROM t WHERE value = 2") == 6
    assert wh.scalar("SELECT MIN(date) FROM t WHERE value = 2") == date(2026, 10, 8)


def test_scope_rewrites_only_the_listed_accounts(wh):
    seed(wh)
    wh.replace_window(
        "t",
        SCHEMA,
        rows("a", date(2026, 10, 8), date(2026, 10, 10), 2),
        start=date(2026, 10, 8),
        end=date(2026, 10, 10),
        loaded_at=DAY2,
        scope_column="account_id",
        scope=["a"],
    )
    assert wh.query("SELECT account_id, MAX(value) AS v FROM t GROUP BY 1 ORDER BY 1") == [
        {"account_id": "a", "v": 2},
        {"account_id": "b", "v": 1},
    ]


def test_rows_outside_the_window_are_refused_and_nothing_changes(wh):
    seed(wh)
    before = snapshot(wh)
    with pytest.raises(ValueError, match="outside"):
        wh.replace_window(
            "t",
            SCHEMA,
            rows("a", date(2026, 10, 7), date(2026, 10, 10), 2),
            start=date(2026, 10, 8),
            end=date(2026, 10, 10),
            loaded_at=DAY2,
        )
    assert snapshot(wh) == before


def test_rows_of_an_account_outside_the_scope_are_refused(wh):
    seed(wh)
    with pytest.raises(ValueError, match="write scope"):
        wh.replace_window(
            "t",
            SCHEMA,
            rows("b", date(2026, 10, 8), date(2026, 10, 8), 2),
            start=date(2026, 10, 8),
            end=date(2026, 10, 10),
            loaded_at=DAY2,
            scope_column="account_id",
            scope=["a"],
        )


def test_a_failing_insert_rolls_the_delete_back(wh):
    seed(wh)
    before = snapshot(wh)
    bad = rows("a", date(2026, 10, 8), date(2026, 10, 10), 2)
    bad[-1]["value"] = "not a number"
    with pytest.raises(duckdb.Error):
        wh.replace_window("t", SCHEMA, bad, start=date(2026, 10, 8), end=date(2026, 10, 10), loaded_at=DAY2)
    assert snapshot(wh) == before


def test_stale_keys_are_the_ones_not_rewritten_today(wh):
    seed(wh)
    wh.replace_window(
        "t",
        SCHEMA,
        rows("a", date(2026, 10, 8), date(2026, 10, 10), 2),
        start=date(2026, 10, 8),
        end=date(2026, 10, 10),
        loaded_at=DAY2,
        scope_column="account_id",
        scope=["a"],
    )
    stale = wh.stale_keys("t", "account_id", start=date(2026, 10, 8), end=date(2026, 10, 10), today=DAY2.date())
    assert stale == {"b"}


@pytest.mark.parametrize(
    "existing",
    [
        "date DATE, account_id VARCHAR, value BIGINT, legacy_flag BOOLEAN",  # the writer would drop a column
        "date DATE, account_id VARCHAR, value DOUBLE",  # the writer would retype one
    ],
)
def test_a_drifted_table_is_not_written_to(wh, existing):
    wh.execute(f"CREATE TABLE t ({existing}, _loaded_at TIMESTAMP)")
    with pytest.raises(SchemaMismatch, match="migrate it by hand"):
        wh.replace_window("t", SCHEMA, [], start=date(2026, 10, 8), end=date(2026, 10, 10), loaded_at=DAY2)


def test_a_new_column_is_added_as_nullable(wh):
    wh.execute("CREATE TABLE t (date DATE, account_id VARCHAR, _loaded_at TIMESTAMP)")
    wh.execute("INSERT INTO t VALUES (DATE '2026-10-01', 'a', TIMESTAMP '2026-10-02 07:00:00')")
    wh.replace_window(
        "t",
        SCHEMA,
        rows("b", date(2026, 10, 8), date(2026, 10, 8), 5),
        start=date(2026, 10, 8),
        end=date(2026, 10, 10),
        loaded_at=DAY2,
    )
    assert wh.query("SELECT account_id, value FROM t ORDER BY 1") == [
        {"account_id": "a", "value": None},
        {"account_id": "b", "value": 5},
    ]


def test_swap_replaces_the_target_in_one_step(wh):
    wh.execute("CREATE TABLE target AS SELECT 1 AS x")
    wh.execute("CREATE TABLE staging AS SELECT 2 AS x UNION ALL SELECT 3")
    wh.swap("target", "staging")
    assert wh.row_count("target") == 2 and not wh.table_exists("staging")
