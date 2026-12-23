"""One contract, two engines: every scenario runs on DuckDB and on the BigQuery adapter.

`duckdb` is the local warehouse on a DuckDB file. `bigquery-emulated` is `BigQueryWarehouse` with
its real jobs and SQL, executed by tests/bigquery_emulator.py on DuckDB instead of BigQuery. Each
scenario checks its guarantee on the engine under test, and that the engine ends with the same
tables as the same scenario run on an in-memory DuckDB warehouse.

A pass on `bigquery-emulated` is evidence about the adapter's logic (which jobs it sends, in what
order, what survives a failure), not that BigQuery accepts or executes any of it. Execution on
BigQuery is what tests/integration/test_bigquery_live.py checks, when someone runs it.
"""

from __future__ import annotations

import functools
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from adtech import cli
from adtech.context import RunContext
from adtech.errors import FailureClass, PlatformError
from adtech.monitoring.health import health_check
from adtech.monitoring.runlog import RUN_LOG
from adtech.pipeline import backfill, no_sleep, run_collector, run_day, simulate
from adtech.sources.fake_apis import Always, FaultInjector, Platforms, duplicated, emptied, restated
from adtech.sources.synthetic import World
from adtech.transform.runner import build
from adtech.warehouse import LOADED_AT, BaseWarehouse, SchemaMismatch, Warehouse

PROJECT = "emulated-project"
DAY = date(2026, 10, 20)
EARLIEST = date(2000, 1, 1)
META = "bronze_meta_campaign_daily"
CONCURRENT = "Transaction is aborted due to concurrent update against table emulated-project.bronze.meta_campaign_daily"


def world() -> World:
    return World(seed=11, n_advertisers=3)


@dataclass
class Backend:
    name: str
    path: Path
    opened: list[BaseWarehouse] = field(default_factory=list)
    client: Any = None

    def open(self) -> BaseWarehouse:
        """A new warehouse object on the same storage, as the next scheduled job would make."""
        if self.name == "duckdb":
            wh: BaseWarehouse = Warehouse(str(self.path))
        else:
            from bigquery_emulator import EmulatedClient

            from adtech.bigquery import BigQueryWarehouse

            self.client = EmulatedClient(self.path, PROJECT)
            bq = BigQueryWarehouse(
                PROJECT, client=self.client, location="EU", labels={"step": "contract"}, sleep=lambda _: None
            )
            bq.create_datasets()  # what init-warehouse (or Terraform) does once
            wh = bq
        self.opened.append(wh)
        return wh

    def interrupt_next_write(self, wh: BaseWarehouse, table: str) -> None:
        """The next rewrite of `table` dies after its DELETE ran, before it committed."""
        killed = RuntimeError("the job was killed mid-write")
        if self.name == "duckdb":
            assert isinstance(wh, Warehouse)
            original = wh._insert

            def die(*args: Any, **kwargs: Any) -> None:
                wh._insert = original  # type: ignore[method-assign]
                raise killed

            wh._insert = die  # type: ignore[method-assign]
        else:
            from bigquery_emulator import Fault

            layer, _, name = table.partition("_")
            self.client.faults.append(Fault("query", f"DELETE FROM `{PROJECT}`.{layer}.{name}", killed, when="midway"))


@pytest.fixture(params=["duckdb", "bigquery-emulated"])
def backend(request, tmp_path):
    if request.param == "bigquery-emulated":
        pytest.importorskip("google.cloud.bigquery")
    b = Backend(request.param, tmp_path / f"{request.param}.duckdb")
    yield b
    for wh in b.opened:
        try:
            wh.close()
        except Exception:  # already closed by the test
            pass


# -- reading a warehouse the same way on both engines ---------------------------


def rows(wh: BaseWarehouse, table: str, where: str = "", params: list[Any] | None = None) -> list[tuple]:
    columns = [c for c in wh.columns(table) if c != LOADED_AT]
    clauses = [where] if where else []
    values = list(params or [])
    if "date" in columns:
        # Bronze tables on BigQuery refuse a read without a filter on their partition column.
        clauses.append("date >= ?")
        values.append(EARLIEST)
    sql = f"SELECT {', '.join(columns)} FROM {table}" + (f" WHERE {' AND '.join(clauses)}" if clauses else "")
    return sorted((tuple(r.values()) for r in wh.query(sql, values)), key=repr)


def state(wh: BaseWarehouse) -> dict[str, list[tuple]]:
    """Every data table, without load stamps; the ops logs differ by run ids and are checked apart."""
    return {
        t: rows(wh, t)
        for t in wh.tables()
        if t.split("_", 1)[0] in ("config", "bronze", "silver", "gold") and not t.startswith("_stg_")
    }


def collector(wh: BaseWarehouse, w: World, name: str, day: date = DAY, faults: FaultInjector | None = None):
    from adtech.collectors import build_collectors

    return next(c for c in build_collectors(wh, Platforms.fake(w, day, faults), sleep=no_sleep) if c.name == name)


def log_rows(wh: BaseWarehouse, collector_name: str, account: str, day: date = DAY) -> list[dict[str, Any]]:
    return wh.query(
        f"SELECT status, failure_class FROM {RUN_LOG} WHERE run_date = ? AND collector = ? AND account_id = ? "
        "ORDER BY _loaded_at",
        [day, collector_name, account],
    )


# -- scenarios: each runs on the engine under test and on an in-memory DuckDB ----

Scenario = Callable[[BaseWarehouse, World], None]


def primed(wh: BaseWarehouse, w: World, days: int = 3) -> None:
    simulate(wh, w, today=DAY - timedelta(days=1), days=days, with_incident=False)


def clean_meta_day(wh: BaseWarehouse, w: World) -> None:
    primed(wh, w)
    run_collector(collector(wh, w, "meta"), RunContext(DAY))


def clean_history(wh: BaseWarehouse, w: World) -> None:
    simulate(wh, w, today=DAY, days=4, with_incident=False)


@functools.cache
def reference(scenario: Scenario) -> dict[str, list[tuple]]:
    wh = Warehouse()
    scenario(wh, world())
    try:
        return state(wh)
    finally:
        wh.close()


# -- the contract ----------------------------------------------------------------


def test_running_a_day_again_changes_nothing(backend):
    wh, w = backend.open(), world()
    clean_history(wh, w)
    first = state(wh)
    run_day(wh, w, DAY)
    assert state(wh) == first == reference(clean_history)


def test_state_persists_between_independent_runs(backend):
    w = world()
    first = backend.open()
    simulate(first, w, today=DAY - timedelta(days=1), days=3, with_incident=False)
    first.close()

    second = backend.open()  # a new job, a new process: only the storage carries over
    run_day(second, w, DAY)
    days = second.query(f"SELECT DISTINCT run_date FROM {RUN_LOG} WHERE run_date >= ?", [DAY - timedelta(days=3)])
    assert sorted(r["run_date"] for r in days) == [DAY - timedelta(days=n) for n in (3, 2, 1, 0)]
    # Built incrementally on the second day; the same as one uninterrupted history built at the end.
    assert state(second) == reference(clean_history)


def test_an_interrupted_write_leaves_the_table_as_it_was(backend):
    wh, w = backend.open(), world()
    primed(wh, w)
    before = rows(wh, META)
    backend.interrupt_next_write(wh, META)
    _, error = run_collector(collector(wh, w, "meta"), RunContext(DAY))
    assert error is not None and "killed" in str(error)
    assert rows(wh, META) == before

    run_collector(collector(wh, w, "meta"), RunContext(DAY))
    assert rows(wh, META) == reference(clean_meta_day)[META]


def test_duplicate_source_rows_are_written_once(backend):
    wh, w = backend.open(), world()
    primed(wh, w)
    account = w.advertisers[0].accounts["meta"]
    faults = FaultInjector(mutations={("meta", account): duplicated(3)})
    run_collector(collector(wh, w, "meta", faults=faults), RunContext(DAY))
    assert rows(wh, META) == reference(clean_meta_day)[META]


def test_a_failed_account_keeps_its_rows_and_the_others_move_on(backend):
    wh, w = backend.open(), world()
    primed(wh, w)
    lost = w.advertisers[0].accounts["meta"]
    mine = ("account_id = ?", [lost])
    before = rows(wh, META, *mine)
    access = PlatformError("meta", 190, "Error validating access token", kind=FailureClass.AUTH)
    faults = FaultInjector({("meta", lost): Always(access)})
    run_day(wh, w, DAY, faults=faults, retry_faults=faults)

    assert rows(wh, META, *mine) == before  # a failed account never erases valid data
    others = [r for r in reference(clean_meta_day)[META] if lost not in r]
    assert rows(wh, META, "account_id <> ?", [lost]) == others
    assert {(r["status"], r["failure_class"]) for r in log_rows(wh, "meta", lost)} == {("skipped", "auth")}


def test_a_late_correction_is_backfilled_and_reaches_silver(backend):
    wh, w = backend.open(), world()
    primed(wh, w, days=12)
    account = w.advertisers[0].accounts["meta"]
    old_day, start, end = DAY - timedelta(days=8), DAY - timedelta(days=10), DAY - timedelta(days=4)
    spend = f"SELECT SUM(spend) FROM {META} WHERE account_id = ? AND date = ?"
    before = wh.scalar(spend, [account, old_day])
    others = ("NOT (account_id = ? AND date BETWEEN ? AND ?)", [account, start, end])
    others_before = rows(wh, META, *others)
    faults = FaultInjector(mutations={("meta", account): restated(old_day, "spend", 1.10)})

    backfill(wh, collector(wh, w, "meta", faults=faults), start, end, today=DAY, accounts=[account])
    after = wh.scalar(spend, [account, old_day])
    assert abs(float(after) - float(before) * 1.10) < 0.05
    assert rows(wh, META, *others) == others_before

    summary = build(wh, DAY)
    assert summary.ok and summary.since.get("silver_media_daily") == start
    silver = wh.scalar(
        "SELECT SUM(cost_local) FROM silver_media_daily WHERE account_id = ? AND date = ? AND platform = 'meta'",
        [account, old_day],
    )
    assert silver == after
    incremental = state(wh)
    assert build(wh, DAY, full_refresh=True).ok
    assert state(wh) == incremental  # the incremental MERGE equals a full rebuild


def test_an_empty_answer_over_existing_rows_is_held(backend):
    wh, w = backend.open(), world()
    primed(wh, w)
    account = w.advertisers[0].accounts["meta"]
    mine = ("account_id = ?", [account])
    before = rows(wh, META, *mine)
    faults = FaultInjector(mutations={("meta", account): emptied()})
    run_collector(collector(wh, w, "meta", faults=faults), RunContext(DAY))
    assert log_rows(wh, "meta", account)[-1] == {"status": "held", "failure_class": "suspicious_empty"}
    assert rows(wh, META, *mine) == before


def uninterrupted(wh: BaseWarehouse, w: World) -> None:
    simulate(wh, w, today=DAY - timedelta(days=1), days=7, with_incident=False)


def test_a_missed_run_is_reported_and_the_next_run_closes_the_gap(backend):
    wh, w = backend.open(), world()
    missed, recovery = DAY - timedelta(days=2), DAY - timedelta(days=1)
    simulate(wh, w, today=missed - timedelta(days=1), days=5, with_incident=False)
    alerts = health_check(wh, missed)
    assert sum(a.kind == "missed_run" for a in alerts) == 12

    run_day(wh, w, recovery, build_models=False)
    expected = reference(uninterrupted)
    for table in ("bronze_meta_campaign_daily", "bronze_google_ads_campaign_daily", "bronze_tiktok_campaign_daily"):
        assert rows(wh, table) == expected[table], table


def test_migration_reconciliation_is_local_only(backend, tmp_path):
    # The reconciliation ATTACHes the legacy schema next to the new one inside DuckDB; the CLI
    # refuses it on BigQuery rather than half-running it there.
    if backend.name == "duckdb":
        assert cli.main(["migration-demo", "--clean", "--db", str(tmp_path / "migration.duckdb")]) == 0
    else:
        assert cli.main(["migration-demo", "--warehouse", "bigquery", "--project", PROJECT]) == 2


def test_a_writer_that_loses_to_a_concurrent_one_reruns_after_it(backend):
    if backend.name == "duckdb":
        pytest.skip("a DuckDB file has one writing process; a second one cannot open it")
    from bigquery_emulator import Fault
    from google.api_core import exceptions as api_exceptions

    wh, w = backend.open(), world()
    primed(wh, w)
    rival = backend.open()  # another job on the same tables, e.g. a backfill started by hand
    rival_client = backend.client

    def rival_commits_first() -> None:
        run_collector(collector(rival, w, "meta"), RunContext(DAY))

    ours = wh.client  # type: ignore[attr-defined]
    ours.faults.append(
        Fault(
            "query",
            f"DELETE FROM `{PROJECT}`.bronze.meta_campaign_daily",
            api_exceptions.BadRequest(CONCURRENT),
            when="midway",
            then=rival_commits_first,
        )
    )
    already = len(ours.jobs)
    _, error = run_collector(collector(wh, w, "meta"), RunContext(DAY))
    assert error is None
    scripts = [sql for kind, sql in ours.jobs[already:] if kind == "query" and "BEGIN TRANSACTION" in sql]
    assert len(scripts) == 1  # the aborted attempt left nothing; the rerun committed
    assert any("bronze.meta_campaign_daily" in sql for kind, sql in rival_client.jobs if kind == "query")
    assert rows(wh, META) == reference(clean_meta_day)[META]


def test_a_writer_that_keeps_losing_fails_loudly_and_keeps_the_rival_rows(backend):
    if backend.name == "duckdb":
        pytest.skip("a DuckDB file has one writing process; a second one cannot open it")
    from bigquery_emulator import Fault
    from google.api_core import exceptions as api_exceptions

    wh, w = backend.open(), world()
    primed(wh, w)
    before = rows(wh, META)
    ours = wh.client  # type: ignore[attr-defined]
    ours.faults.append(Fault("query", "DELETE FROM", api_exceptions.BadRequest(CONCURRENT), when="midway", times=99))
    _, error = run_collector(collector(wh, w, "meta"), RunContext(DAY))
    assert isinstance(error, PlatformError) and "concurrent update" in str(error)
    assert rows(wh, META) == before
    assert [name for name in ours.expiring("ops") if name.startswith("load_")] == []  # its load table is gone


def test_two_builds_at_once_leave_the_tables_of_one(backend, monkeypatch):
    if backend.name == "duckdb":
        pytest.skip("a DuckDB file has one writing process; a second one cannot open it")
    from adtech.transform import runner

    wh, w = backend.open(), world()
    clean_history(wh, w)
    rival = backend.open()  # an operator's full refresh, started while the scheduled build runs
    check, results = runner.check, {}

    def rival_builds_first(warehouse, model, staging):
        if warehouse is wh and model.name == "silver_media_daily":  # staged, not merged yet
            results["rival"] = build(rival, DAY, full_refresh=True)
        check(warehouse, model, staging)

    monkeypatch.setattr(runner, "check", rival_builds_first)
    results["ours"] = build(wh, DAY)
    assert {name: r.failed for name, r in results.items()} == {"rival": {}, "ours": {}}
    assert state(wh) == reference(clean_history)


def test_staging_expires_and_what_it_publishes_does_not(backend):
    if backend.name == "duckdb":
        pytest.skip("DuckDB tables do not expire; the next build drops an abandoned staging table")
    wh = backend.open()
    clean_history(wh, world())
    published = {**backend.client.expiring("silver"), **backend.client.expiring("gold")}
    assert "media_daily" in published and set(published.values()) == {None}
    wh.create_table_as("_stg_gold_pacing_dead", "SELECT 1 AS x")  # a build that dies here cleans nothing up
    left = datetime.now(UTC) + timedelta(days=1) - backend.client.expiring("gold")["_stg_pacing_dead"]
    assert abs(left) < timedelta(minutes=5)


def test_a_staging_table_that_cannot_be_dropped_expires(backend, monkeypatch):
    if backend.name == "duckdb":
        pytest.skip("DuckDB tables do not expire; the next build drops an abandoned staging table")
    from google.api_core import exceptions as api_exceptions

    wh = backend.open()

    def unavailable(ref, not_found_ok=False):
        raise api_exceptions.ServiceUnavailable("try later")

    wh.create_table_as("_stg_gold_pacing_x", "SELECT 1 AS x")
    monkeypatch.setattr(wh.client, "delete_table", unavailable)  # type: ignore[attr-defined]
    wh.swap("gold_pacing", "_stg_gold_pacing_x")
    expiry = backend.client.expiring("gold")
    assert expiry["pacing"] is None and expiry["_stg_pacing_x"] is not None


def terraform_tables() -> dict[str, list[dict[str, str]]]:
    """`dataset.table` -> its columns, from the tables Terraform creates before the first run."""
    text = (Path(__file__).parent.parent / "infra" / "terraform" / "bigquery.tf").read_text()
    found = {}
    for block in text.split('resource "google_bigquery_table"')[1:]:
        dataset, table = re.findall(r'layer\["(\w+)"\]', block)[0], re.findall(r'table_id\s*=\s*"(\w+)"', block)[0]
        columns = re.findall(r'\{ name = "(\w+)", type = "(\w+)", mode = "(\w+)" \}', block)
        found[f"{dataset}.{table}"] = [dict(zip(("name", "type", "mode"), c, strict=True)) for c in columns]
    return found


def test_a_day_runs_on_the_tables_terraform_creates(backend):
    if backend.name == "duckdb":
        pytest.skip("Terraform creates BigQuery tables")
    from google.cloud import bigquery

    wh = backend.open()
    declared = terraform_tables()
    assert set(declared) == {"bronze.meta_campaign_daily", "ops.run_log"}
    for name, columns in declared.items():
        table = bigquery.Table(
            f"{PROJECT}.{name}", schema=[bigquery.SchemaField(c["name"], c["type"], mode=c["mode"]) for c in columns]
        )
        table.time_partitioning = bigquery.TimePartitioning(field="run_date" if name.startswith("ops") else "date")
        table.require_partition_filter = name.startswith("bronze")
        backend.client.create_table(table)
    clean_history(wh, world())
    assert state(wh) == reference(clean_history)
    assert wh.scalar(f"SELECT COUNT(*) FROM {RUN_LOG} WHERE run_date = ?", [DAY]) > 0
    modes = {f.name: f.mode for f in backend.client.get_table(wh.ref(RUN_LOG)).schema}  # type: ignore[attr-defined]
    assert modes == {c["name"]: c["mode"] for c in declared["ops.run_log"]}


SCHEMA_V1 = {"date": "DATE", "account_id": "VARCHAR", "clicks": "BIGINT"}


def test_a_new_source_column_is_added_and_old_rows_read_null(backend):
    wh = backend.open()
    table = "bronze_contract_events"
    wh.replace_window(
        table,
        SCHEMA_V1,
        [{"date": DAY, "account_id": "a1", "clicks": 3}],
        start=DAY,
        end=DAY,
        loaded_at=RunContext(DAY).loaded_at,
    )
    wider = {**SCHEMA_V1, "reach": "BIGINT"}
    nxt = DAY + timedelta(days=1)
    wh.replace_window(
        table,
        wider,
        [{"date": nxt, "account_id": "a1", "clicks": 4, "reach": 9}],
        start=nxt,
        end=nxt,
        loaded_at=RunContext(nxt).loaded_at,
    )
    assert rows(wh, table) == [(DAY, "a1", 3, None), (nxt, "a1", 4, 9)]

    with pytest.raises(SchemaMismatch, match="migrate it by hand"):
        wh.replace_window(
            table,
            {**wider, "clicks": "DOUBLE"},
            [],
            start=nxt,
            end=nxt,
            loaded_at=RunContext(nxt).loaded_at,
        )
    with pytest.raises(SchemaMismatch, match="drops"):
        wh.replace_window(table, SCHEMA_V1, [], start=nxt, end=nxt, loaded_at=RunContext(nxt).loaded_at)
    assert rows(wh, table) == [(DAY, "a1", 3, None), (nxt, "a1", 4, 9)]
