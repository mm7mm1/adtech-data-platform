"""The BigQuery adapter against real BigQuery. Skipped unless explicitly enabled; never run in CI.

This is the only suite in the repository that can show the adapter's SQL and jobs work on
BigQuery. Everything else (tests/test_bigquery_warehouse.py with a recording fake,
tests/test_backend_contract.py with the DuckDB-backed emulator) is offline and proves nothing
about execution on BigQuery.

Running it creates datasets, runs query, load and copy jobs and deletes the datasets again: it
bills the project. Use an isolated dev project you are allowed to spend on:

    ADTECH_BQ_LIVE=1 ADTECH_BQ_LIVE_PROJECT=<dev project> [ADTECH_BQ_LIVE_LOCATION=EU] \\
        python -m pytest tests/integration -m bigquery_live

Every dataset is named `adtech_it_<random>_<layer>` and is deleted with its contents when the
session ends, also after a failure. Each query job is capped at 1 GiB billed; the synthetic data
is a few thousand rows. Credentials come from Application Default Credentials.
"""

from __future__ import annotations

import os
import threading
import uuid
from collections.abc import Iterator
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest

pytestmark = pytest.mark.bigquery_live

if os.environ.get("ADTECH_BQ_LIVE") != "1" or not os.environ.get("ADTECH_BQ_LIVE_PROJECT"):
    pytest.skip(
        "live BigQuery suite: set ADTECH_BQ_LIVE=1 and ADTECH_BQ_LIVE_PROJECT to run it (it bills the project)",
        allow_module_level=True,
    )

bigquery = pytest.importorskip("google.cloud.bigquery")

from adtech.bigquery import LAYERS, BigQueryWarehouse  # noqa: E402
from adtech.errors import FailureClass, PlatformError  # noqa: E402
from adtech.pipeline import simulate  # noqa: E402
from adtech.sources.synthetic import World  # noqa: E402
from adtech.warehouse import LOADED_AT, SchemaMismatch, Warehouse  # noqa: E402

PROJECT = os.environ["ADTECH_BQ_LIVE_PROJECT"]
LOCATION = os.environ.get("ADTECH_BQ_LIVE_LOCATION", "EU")
CAP = 1024**3
DAY = date(2026, 10, 20)
LOADED = datetime(2026, 10, 20, 7, 0)


@pytest.fixture(scope="module")
def prefix() -> Iterator[str]:
    name = f"adtech_it_{uuid.uuid4().hex[:8]}_"
    client = bigquery.Client(project=PROJECT, location=LOCATION)
    try:
        yield name
    finally:
        for layer in LAYERS:
            client.delete_dataset(f"{PROJECT}.{name}{layer}", delete_contents=True, not_found_ok=True)
        client.close()


@pytest.fixture(scope="module")
def bq(prefix) -> Iterator[BigQueryWarehouse]:
    wh = BigQueryWarehouse(
        PROJECT,
        location=LOCATION,
        maximum_bytes_billed=CAP,
        labels={"step": "integration-test"},
        dataset_prefix=prefix,
    )
    wh.create_datasets()
    wh.check_datasets()
    yield wh
    wh.close()


def table_rows(wh: Any, table: str) -> list[tuple]:
    columns = [c for c in wh.columns(table) if c != LOADED_AT]
    where = " WHERE date >= ?" if "date" in columns else ""
    params = [date(2000, 1, 1)] if where else []
    return sorted(
        (tuple(r.values()) for r in wh.query(f"SELECT {', '.join(columns)} FROM {table}{where}", params)), key=repr
    )


SCHEMA = {"date": "DATE", "account_id": "VARCHAR", "spend": "DECIMAL(18,6)"}


def test_a_window_rewrite_round_trips_exact_money_and_reruns_idempotently(bq):
    table = "bronze_it_spend"
    rows = [
        {"date": DAY - timedelta(days=1), "account_id": "a1", "spend": Decimal("12.345678")},
        {"date": DAY, "account_id": "a2", "spend": Decimal("0.000001")},
    ]
    for _ in range(2):
        bq.replace_window(
            table, SCHEMA, rows, start=DAY - timedelta(days=1), end=DAY, loaded_at=LOADED, scope_column="account_id"
        )
    assert table_rows(bq, table) == sorted([tuple(r.values()) for r in rows], key=repr)
    assert bq.columns(table)["spend"] == "NUMERIC"
    assert bq.max_date(table) == DAY


def test_bigquery_refuses_a_bronze_read_without_a_date_filter(bq):
    with pytest.raises(PlatformError) as caught:
        bq.query("SELECT COUNT(*) AS n FROM bronze_it_spend")
    assert caught.value.kind == FailureClass.CONFIG


def test_a_new_column_is_added_and_a_retype_refused(bq):
    table = "bronze_it_spend"
    wider = {**SCHEMA, "clicks": "BIGINT"}
    bq.replace_window(
        table,
        wider,
        [{"date": DAY, "account_id": "a2", "spend": Decimal("1"), "clicks": 5}],
        start=DAY,
        end=DAY,
        loaded_at=LOADED,
        scope_column="account_id",
    )
    assert bq.columns(table)["clicks"] == "INT64"
    with pytest.raises(SchemaMismatch):
        bq.ensure_table(table, {**wider, "clicks": "DOUBLE"})


def test_concurrent_writers_of_one_table_never_leave_a_partial_window(bq):
    table = "bronze_it_race"
    errors: list[BaseException] = []

    def writer(account: str, spend: str) -> None:
        wh = BigQueryWarehouse(
            PROJECT,
            location=LOCATION,
            maximum_bytes_billed=CAP,
            labels={"step": "integration-test"},
            dataset_prefix=bq.dataset_prefix,
        )
        try:
            wh.replace_window(
                table,
                SCHEMA,
                [{"date": DAY, "account_id": account, "spend": Decimal(spend)}],
                start=DAY,
                end=DAY,
                loaded_at=LOADED,
            )
        except PlatformError as exc:
            errors.append(exc)
        finally:
            wh.close()

    bq.ensure_table(table, SCHEMA)
    threads = [threading.Thread(target=writer, args=(f"a{n}", f"{n}.5")) for n in range(3)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    # Each write replaces the whole day: whoever committed last owns it, whole. A writer whose
    # retries ran out says so loudly instead of half-writing.
    final = table_rows(bq, table)
    assert len(final) == 1, final
    assert all("concurrent" in str(e).lower() for e in errors)


def test_a_short_pipeline_on_bigquery_matches_duckdb(bq):
    world = World(seed=11, n_advertisers=2)
    duck = Warehouse()
    simulate(duck, world, today=DAY, days=2, with_incident=False)
    simulate(bq, world, today=DAY, days=2, with_incident=False)
    for table in ("silver_media_daily", "gold_pacing", "gold_plan_line_daily", "gold_unmapped_spend"):
        assert table_rows(bq, table) == table_rows(duck, table), table
