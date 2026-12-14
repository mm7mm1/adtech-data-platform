"""The BigQuery warehouse against a recording fake client: no credentials, no network, no BigQuery.

Each test checks what BigQuery would receive: the SQL, parsed back with sqlglot's BigQuery dialect
and held to the rules of tests/test_bigquery_sql.py; the job configurations (bytes cap, labels,
dispositions, schemas); the payloads of load jobs. Whether BigQuery accepts and executes the
statements is not tested anywhere in this repository.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import pytest

bigquery = pytest.importorskip("google.cloud.bigquery")

import requests  # noqa: E402
import sqlglot  # noqa: E402
from google.api_core import exceptions as api_exceptions  # noqa: E402
from google.auth import exceptions as auth_exceptions  # noqa: E402
from sqlglot import exp  # noqa: E402
from test_bigquery_sql import constant_filter, mutation_violations  # noqa: E402

from adtech import cli  # noqa: E402
from adtech.bigquery import (  # noqa: E402
    BigQueryWarehouse,
    bigquery_type,
    local_name,
    split_name,
    to_platform_error,
    translate,
)
from adtech.collectors import build_collectors  # noqa: E402
from adtech.context import RunContext  # noqa: E402
from adtech.errors import FailureClass, PlatformError, classify, is_transient  # noqa: E402
from adtech.monitoring.health import health_check  # noqa: E402
from adtech.monitoring.runlog import BUILD_LOG, BUILD_LOG_SCHEMA, RUN_LOG  # noqa: E402
from adtech.pipeline import collect, no_sleep  # noqa: E402
from adtech.sources.fake_apis import Platforms  # noqa: E402
from adtech.transform.runner import MODELS, Incremental, Model, build, merge_sql, render  # noqa: E402
from adtech.warehouse import SchemaMismatch  # noqa: E402

PROJECT = "sandbox-project"
CAP = 5 * 1024**3
DAY = date(2026, 12, 1)
LAYER_PREFIXES = ("config_", "bronze_", "silver_", "gold_", "ops_", "_stg_")


# -- the fake client ------------------------------------------------------------


def parse_bigquery(sql: str) -> list[exp.Expression]:
    """Every statement must parse, and none may name a table outside `project`.dataset.table."""
    stmts = [s for s in sqlglot.parse(sql, read="bigquery") if s is not None]
    assert stmts, sql
    for stmt in stmts:
        for table in stmt.find_all(exp.Table):
            if table.name.startswith(LAYER_PREFIXES) and not table.args.get("db"):
                raise AssertionError(f"unqualified table {table.name} in {sql}")
            if table.args.get("db"):
                assert table.catalog == PROJECT, sql
    return stmts


@dataclass
class Job:
    sql: str = ""
    config: Any = None
    destination: Any = None
    source: Any = None
    rows: list[dict[str, Any]] = field(default_factory=list)

    def result(self, timeout=None):
        return self.rows

    @property
    def params(self) -> dict[str, Any]:
        return {p.name: getattr(p, "value", None) or getattr(p, "values", None) for p in self.config.query_parameters}


Answer = Callable[[str, dict[str, Any]], list[dict[str, Any]]]


class FakeClient:
    """Records every job; answers queries with `answer(sql, params)`; keeps a table catalog."""

    def __init__(self, answer: Answer | None = None, fail: BaseException | None = None):
        self.answer: Answer = answer or (lambda sql, params: [])
        self.fail = fail
        self.catalog: dict[str, Any] = {}
        self.queries: list[Job] = []
        self.loads: list[Job] = []
        self.copies: list[Job] = []
        self.deleted: list[str] = []
        self.created: list[Any] = []

    @staticmethod
    def key(ref) -> str:
        return f"{ref.dataset_id}.{ref.table_id}"

    def add(self, name: str, schema: dict[str, str], *, partition: str | None = None, required=False, rows=0):
        table = bigquery.Table(f"{PROJECT}.{name}", schema=[bigquery.SchemaField(c, t) for c, t in schema.items()])
        if partition:
            table.time_partitioning = bigquery.TimePartitioning(field=partition)
            table.require_partition_filter = required
        table._properties["numRows"] = str(rows)
        self.catalog[name] = table
        return table

    def query(self, sql, job_config=None, location=None):
        if self.fail is not None:
            raise self.fail
        assert job_config.maximum_bytes_billed == CAP, "every query job carries the bytes cap"
        assert job_config.use_legacy_sql is False
        assert "step" in job_config.labels, "every job carries the step label"
        parse_bigquery(sql)
        job = Job(sql=sql, config=job_config)
        self.queries.append(job)
        if sql.startswith("CREATE OR REPLACE TABLE"):
            name = sql.split()[4].replace(f"`{PROJECT}`.", "")
            self.add(name, {"k": "STRING", "date": "DATE"}, rows=1)
        job.rows = self.answer(sql, job.params)
        return job

    def load_table_from_file(self, file, destination, job_config=None, location=None):
        assert "step" in job_config.labels
        rows = [json.loads(line) for line in file.read().decode().splitlines()]
        job = Job(config=job_config, destination=self.key(destination), rows=rows)
        self.loads.append(job)
        return Job()

    def copy_table(self, source, destination, job_config=None, location=None):
        self.copies.append(Job(config=job_config, source=self.key(source), destination=self.key(destination)))
        return Job()

    def delete_table(self, ref, not_found_ok=False):
        self.deleted.append(self.key(ref))
        self.catalog.pop(self.key(ref), None)

    def get_table(self, ref):
        try:
            return self.catalog[self.key(ref)]
        except KeyError:
            raise api_exceptions.NotFound(f"Not found: Table {self.key(ref)}") from None

    def create_table(self, table, exists_ok=False):
        self.created.append(table)
        self.catalog[f"{table.dataset_id}.{table.table_id}"] = table
        return table

    def list_tables(self, dataset):
        return [t for k, t in self.catalog.items() if k.startswith(f"{dataset.dataset_id}.")]

    def close(self):
        pass


def make(client: FakeClient, **labels: str) -> BigQueryWarehouse:
    return BigQueryWarehouse(
        PROJECT, client=client, maximum_bytes_billed=CAP, labels={"step": "test", **labels}, location="EU"
    )


@pytest.fixture
def client():
    return FakeClient()


@pytest.fixture
def bq(client):
    return make(client)


# -- names, types, translation --------------------------------------------------


@pytest.mark.parametrize(
    "local, dataset, table",
    [
        ("bronze_meta_campaign_daily", "bronze", "meta_campaign_daily"),
        ("ops_run_log", "ops", "run_log"),
        ("config_platform_accounts", "config", "platform_accounts"),
        ("_stg_gold_pacing", "gold", "_stg_pacing"),
    ],
)
def test_local_names_map_to_one_dataset_per_layer(local, dataset, table):
    assert split_name(local) == (dataset, table)
    assert local_name(dataset, table) == local


@pytest.mark.parametrize("name", ["mystery", "bronze", "raw_meta"])
def test_a_table_outside_the_layers_is_refused(name):
    with pytest.raises(ValueError):
        split_name(name)


@pytest.mark.parametrize(
    "duckdb_type, expected",
    [
        ("VARCHAR", "STRING"),
        ("BIGINT", "INT64"),
        ("INTEGER", "INT64"),
        ("DOUBLE", "FLOAT64"),
        ("DECIMAL(18,6)", "NUMERIC"),
        ("DECIMAL(18, 8)", "NUMERIC"),
        ("DECIMAL(38,10)", "BIGNUMERIC"),
        ("BOOLEAN", "BOOL"),
        ("DATE", "DATE"),
        ("TIMESTAMP", "TIMESTAMP"),
    ],
)
def test_types_map_and_money_is_never_float(duckdb_type, expected):
    assert bigquery_type(duckdb_type) == expected


def test_placeholders_become_named_parameters_in_text_order():
    statement = translate(
        "SELECT '?' AS q FROM ops_run_log WHERE collector = ? AND run_date IN (SELECT ? ) AND mode IN (?, ?)",
        PROJECT,
    )
    assert statement.parameters == 4
    assert "'?'" in statement.sql
    parse_bigquery(statement.sql)
    assert re.findall(r"@(\w+)", statement.sql) == ["p0", "p1", "p2", "p3"]
    assert f"`{PROJECT}`.ops.run_log" in statement.sql


def test_ctes_are_not_mistaken_for_tables():
    statement = translate("WITH bronze_x AS (SELECT 1 AS a) SELECT a FROM bronze_x", PROJECT)
    assert "FROM bronze_x" in statement.sql


def test_an_unknown_table_fails_the_translation():
    with pytest.raises(ValueError, match="mystery"):
        translate("SELECT * FROM mystery", PROJECT)


@pytest.mark.parametrize("model", MODELS, ids=lambda m: m.name)
@pytest.mark.parametrize("since", [date(1970, 1, 1), date(2026, 11, 20)])
def test_every_model_translates_to_bigquery(model, since):
    statement = translate(render(model, DAY, since), PROJECT)
    assert statement.parameters == 0
    parse_bigquery(statement.sql)


def bronze_reads(model: Model) -> list[tuple[str, str, exp.Select]]:
    tree = parse_bigquery(translate(render(model, DAY), PROJECT).sql)[0]
    return [(t.name, t.alias, t.find_ancestor(exp.Select)) for t in tree.find_all(exp.Table) if t.db == "bronze"]


@pytest.mark.parametrize("model", MODELS, ids=lambda m: m.name)
def test_every_read_of_a_date_partitioned_bronze_table_filters_the_date(model):
    # The adapter creates bronze tables with require_partition_filter (sql/bigquery/ddl.sql):
    # a read without a constant date filter in its own WHERE is refused by BigQuery.
    for table, alias, select in bronze_reads(model):
        if table == "sheets_media_plan":  # a snapshot with no date column, so not partitioned
            continue
        where = select.args.get("where")
        assert constant_filter(where, "date") or constant_filter(where, "date", alias), (
            f"{model.name} reads bronze.{table} unfiltered"
        )


def test_the_fx_calendar_uses_generate_date_array():
    sql = translate(render(MODELS[0], DAY), PROJECT).sql
    assert "GENERATE_DATE_ARRAY(" in sql and "INTERVAL 1 DAY" in sql
    assert "GENERATE_ARRAY(" not in sql.replace("GENERATE_DATE_ARRAY(", "")


def test_money_stays_numeric_in_silver():
    sql = translate(render(MODELS[2], DAY), PROJECT).sql
    assert "AS NUMERIC" in sql and "FLOAT64" not in sql


# -- writes ---------------------------------------------------------------------

META_SCHEMA = {"date": "DATE", "account_id": "VARCHAR", "campaign_id": "VARCHAR", "spend": "DECIMAL(18,6)"}
META_ROWS = [
    {"date": date(2026, 11, 29), "account_id": "a1", "campaign_id": "c1", "spend": Decimal("12.345678")},
    {"date": date(2026, 11, 30), "account_id": "a2", "campaign_id": "c2", "spend": Decimal("1E+2")},
]
LOADED = datetime(2026, 12, 1, 7, 0)


def test_replace_window_loads_then_swaps_the_window_in_one_transaction(bq, client):
    written = bq.replace_window(
        "bronze_meta_campaign_daily",
        META_SCHEMA,
        META_ROWS,
        start=date(2026, 11, 28),
        end=date(2026, 11, 30),
        loaded_at=LOADED,
        scope_column="account_id",
        scope=["a2", "a1", "a1"],
    )
    assert written == 2

    created = client.created[0]
    assert (created.time_partitioning.field, created.require_partition_filter) == ("date", True)
    assert created.clustering_fields == ["account_id"]
    assert {f.name: f.field_type for f in created.schema}["spend"] == "NUMERIC"

    load = client.loads[0]
    assert load.destination == "ops.load_bronze_meta_campaign_daily"
    assert load.config.write_disposition == "WRITE_TRUNCATE"
    assert load.config.source_format == "NEWLINE_DELIMITED_JSON"
    assert {f.name: f.field_type for f in load.config.schema} == {
        "date": "DATE",
        "account_id": "STRING",
        "campaign_id": "STRING",
        "spend": "NUMERIC",
    }
    # Money travels as exact decimal strings, never as floats or in exponent notation.
    assert [r["spend"] for r in load.rows] == ["12.345678", "100"]
    assert load.rows[0]["date"] == "2026-11-29"

    (script,) = client.queries
    stmts = parse_bigquery(script.sql)
    kinds = [type(s).__name__ for s in stmts]
    assert kinds[-4:] == ["Transaction", "Delete", "Insert", "Commit"]
    assert mutation_violations(stmts, {"bronze.meta_campaign_daily": "date"}) == []
    delete = stmts[-3]
    assert "`account_id` IN UNNEST(@scope)" in delete.sql("bigquery")
    # The client reads the naive stamp as UTC, as the load job reads `_loaded_at` values.
    assert script.params == {
        "start": date(2026, 11, 28),
        "end": date(2026, 11, 30),
        "scope": ["a1", "a2"],
        "rows": 2,
        "loaded_at": LOADED.replace(tzinfo=UTC),
    }
    assert client.deleted == ["ops.load_bronze_meta_campaign_daily"]


def test_an_empty_scope_rewrite_only_deletes(bq, client):
    bq.replace_window(
        "bronze_meta_campaign_daily",
        META_SCHEMA,
        [],
        start=date(2026, 11, 28),
        end=date(2026, 11, 30),
        loaded_at=LOADED,
        scope_column="account_id",
        scope=["a1"],
    )
    assert client.loads == []
    kinds = [type(s).__name__ for s in parse_bigquery(client.queries[0].sql)]
    assert kinds == ["Transaction", "Delete", "Commit"]


def test_rows_outside_the_window_never_reach_bigquery(bq, client):
    with pytest.raises(ValueError, match="outside"):
        bq.replace_window(
            "bronze_meta_campaign_daily",
            META_SCHEMA,
            META_ROWS,
            start=date(2026, 11, 30),
            end=date(2026, 11, 30),
            loaded_at=LOADED,
        )
    assert client.loads == client.queries == []


def test_replace_table_rewrites_everything_in_one_transaction(bq, client):
    bq.replace_table("config_platform_accounts", {"platform": "VARCHAR", "active": "BOOLEAN"}, [], loaded_at=LOADED)
    assert client.created[0].time_partitioning is None
    assert "DELETE FROM `sandbox-project`.config.platform_accounts WHERE TRUE" in client.queries[0].sql


def test_append_is_one_load_job_with_the_stamp(bq, client):
    bq.append(BUILD_LOG, {"model": "VARCHAR", "as_of": "DATE"}, [{"model": "m", "as_of": DAY}], loaded_at=LOADED)
    assert client.created[0].time_partitioning.field == "as_of"
    assert client.created[0].require_partition_filter is False
    (load,) = client.loads
    assert load.destination == "ops.build_log"
    assert (load.config.write_disposition, load.config.create_disposition) == ("WRITE_APPEND", "CREATE_NEVER")
    assert load.rows == [{"model": "m", "as_of": "2026-12-01", "_loaded_at": "2026-12-01 07:00:00"}]
    assert client.queries == []


def test_a_drifted_table_is_refused(bq, client):
    client.add("ops.run_log", {"run_id": "STRING", "_loaded_at": "TIMESTAMP"}, partition="run_date")
    with pytest.raises(SchemaMismatch):
        bq.ensure_table(RUN_LOG, {"run_id": "VARCHAR", "rows": "BIGINT"})


def test_legacy_type_names_from_the_api_match(bq, client):
    client.add("ops.build_log", {"rows": "INTEGER", "ok": "BOOLEAN", "x": "FLOAT", "_loaded_at": "TIMESTAMP"})
    bq.ensure_table(BUILD_LOG, {"rows": "BIGINT", "ok": "BOOLEAN", "x": "DOUBLE"})
    assert client.created == []


def test_swap_publishes_with_a_write_truncate_copy_job(bq, client):
    bq.swap("gold_pacing", "_stg_gold_pacing")
    (copy,) = client.copies
    assert (copy.source, copy.destination) == ("gold._stg_pacing", "gold.pacing")
    assert copy.config.write_disposition == "WRITE_TRUNCATE"
    assert copy.config.labels["step"] == "test"
    assert client.deleted == ["gold._stg_pacing"]


def test_a_failed_cleanup_does_not_fail_a_published_swap(bq, client, caplog):
    def refuse(ref, not_found_ok=False):
        raise api_exceptions.ServiceUnavailable("try later")

    client.delete_table = refuse
    bq.swap("gold_pacing", "_stg_gold_pacing")
    assert "could not drop _stg_gold_pacing" in caplog.text


def test_create_table_as_carries_the_layout(bq, client):
    bq.create_table_as(
        "_stg_silver_media_daily",
        "SELECT date FROM bronze_meta_campaign_daily WHERE date >= DATE '2026-11-01'",
        partition_by="date",
        cluster_by=("advertiser_id", "platform"),
    )
    sql = client.queries[0].sql
    assert sql.startswith("CREATE OR REPLACE TABLE `sandbox-project`.silver._stg_media_daily\nPARTITION BY date")
    assert "CLUSTER BY advertiser_id, platform" in sql


def test_the_incremental_merge_runs_as_one_transaction_with_constant_filters(bq, client):
    model = MODELS[2]
    columns = ["date", "platform", "account_id", "campaign_id", "cost_usd"]
    with bq.transaction():
        bq.execute(merge_sql(model, model.name, f"_stg_{model.name}", columns, date(2026, 11, 20)))
        assert client.queries == [], "nothing runs before the block ends"
    stmts = parse_bigquery(client.queries[0].sql)
    assert [type(s).__name__ for s in stmts] == ["Transaction", "Merge", "Commit"]
    assert mutation_violations(stmts, {"silver.media_daily": "date"}) == []


def test_ddl_and_reads_are_refused_inside_a_transaction(bq, client):
    with pytest.raises(ValueError, match="DDL"), bq.transaction():
        bq.execute("DROP TABLE _stg_gold_pacing")
    with pytest.raises(RuntimeError), bq.transaction():
        bq.query("SELECT 1 AS x FROM ops_run_log")
    assert client.queries == []


def test_a_failure_inside_a_transaction_sends_nothing(bq, client):
    with pytest.raises(KeyError), bq.transaction():
        bq.execute("DELETE FROM ops_run_log WHERE run_date = ?", [DAY])
        raise KeyError("boom")
    assert client.queries == []
    with bq.transaction():  # and the next one starts clean
        bq.execute("DELETE FROM ops_run_log WHERE run_date = ?", [DAY])
    assert client.queries[0].params == {"s0_p0": DAY}


# -- reads ----------------------------------------------------------------------


def test_timestamps_come_back_naive_like_the_stamps_the_code_makes(client):
    client.answer = lambda sql, params: [{"v": datetime(2026, 12, 1, 7, 0, tzinfo=UTC)}]
    client.add("ops.build_log", {"_loaded_at": "TIMESTAMP"})
    assert make(client).last_loaded(BUILD_LOG) == datetime(2026, 12, 1, 7, 0)


def test_reads_of_a_table_that_requires_a_partition_filter_say_so(client):
    client.add("bronze.meta_campaign_daily", {"date": "DATE"}, partition="date", required=True)
    make(client).last_loaded("bronze_meta_campaign_daily")
    assert client.queries[0].sql.endswith("WHERE date >= DATE '0001-01-01'")


def test_freshness_reads_partition_metadata(client):
    client.answer = lambda sql, params: [{"v": date(2026, 11, 30)}]
    client.add("bronze.meta_campaign_daily", {"date": "DATE"}, partition="date", required=True)
    assert make(client).max_date("bronze_meta_campaign_daily") == date(2026, 11, 30)
    job = client.queries[0]
    assert "`sandbox-project`.bronze.INFORMATION_SCHEMA.PARTITIONS" in job.sql
    assert job.params == {"table": "meta_campaign_daily"}


def test_stale_keys_runs_the_shared_sql_with_typed_parameters(client):
    client.add("bronze.meta_campaign_daily", {"date": "DATE"}, partition="date", required=True)
    client.answer = lambda sql, params: [{"k": "a1"}]
    keys = make(client).stale_keys(
        "bronze_meta_campaign_daily", "account_id", start=date(2026, 11, 28), end=date(2026, 11, 30), today=DAY
    )
    assert keys == {"a1"}
    (job,) = client.queries
    assert {p.name: p.type_ for p in job.config.query_parameters} == {"p0": "DATE", "p1": "DATE", "p2": "DATE"}
    assert constant_filter(parse_bigquery(job.sql)[0].args["where"], "date")


def test_row_count_reads_table_metadata(client):
    client.add("gold._stg_pacing", {"k": "STRING"}, rows=42)
    assert make(client).row_count("_stg_gold_pacing") == 42
    assert client.queries == []


def test_tables_lists_local_names_without_load_tables(client):
    client.add("ops.run_log", {"x": "STRING"})
    client.add("ops.load_bronze_meta_campaign_daily", {"x": "STRING"})
    client.add("gold._stg_pacing", {"x": "STRING"})
    assert make(client).tables() == ["_stg_gold_pacing", "ops_run_log"]


# -- the pipeline through the adapter -------------------------------------------


def registry_answer(world) -> Answer:
    def answer(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "config.platform_accounts" in sql:
            keys = ("platform", "account_id", "account_name", "advertiser_id", "advertiser_name", "report_id")
            return [
                {k: r[k] for k in keys} for r in world.registry_rows() if r["platform"] == params["p0"] and r["active"]
            ]
        return []

    return answer


def test_a_collector_run_writes_bronze_and_the_run_log(world):
    client = FakeClient(registry_answer(world))
    client.add("config.platform_accounts", {"platform": "STRING"})
    bq = make(client, step="collector")
    meta = next(c for c in build_collectors(bq, Platforms.fake(world, DAY), sleep=no_sleep) if c.name == "meta")
    result = collect([meta], RunContext(DAY))
    assert not result.failed, result.failed

    bronze, run_log = client.loads
    assert bronze.destination == "ops.load_bronze_meta_campaign_daily"
    assert bronze.rows and all(isinstance(r["spend"], str) for r in bronze.rows)
    assert bronze.config.labels == {"step": "collector", "model": "meta"}
    script = next(q for q in client.queries if "BEGIN TRANSACTION" in q.sql)
    accounts = sorted({r["account_id"] for r in bronze.rows})
    assert script.params["scope"] == accounts
    assert run_log.destination == "ops.run_log"
    assert run_log.config.write_disposition == "WRITE_APPEND"
    assert {r["status"] for r in run_log.rows} >= {"succeeded", "written"}


def test_a_full_build_publishes_with_a_copy_job_and_logs_the_build(client):
    model = Model("gold_check", ("bronze_sheets_media_plan",), unique_key=("k",), checks=(("k is set", "k IS NULL"),))
    summary = build(make(client, step="build"), DAY, models=(model,), sql=lambda m, a, s: "SELECT 'x' AS k")
    assert summary.ok, summary.failed

    create = client.queries[0]
    assert create.sql.startswith("CREATE OR REPLACE TABLE `sandbox-project`.gold._stg_check")
    assert create.config.labels == {"step": "build", "model": "gold_check"}
    (copy,) = client.copies
    assert (copy.source, copy.destination) == ("gold._stg_check", "gold.check")
    assert client.loads[-1].destination == "ops.build_log"
    assert client.loads[-1].rows[0]["status"] == "built"


def test_an_incremental_build_merges_inside_a_transaction_and_drops_staging_after(client):
    client.add("silver.media_x", {"k": "STRING", "date": "DATE"}, partition="date")
    client.add("ops.run_log", {"x": "STRING"})
    client.add(
        "ops.build_log", {c: bigquery_type(t) for c, t in {**BUILD_LOG_SCHEMA, "_loaded_at": "TIMESTAMP"}.items()}
    )

    def answer(sql, params):
        if "build_log" in sql and "LIMIT 1" in sql:
            return [{"_loaded_at": datetime(2026, 11, 30, 8, 25), "inputs": None}]
        return []

    client.answer = answer
    model = Model(
        "silver_media_x",
        ("bronze_meta_campaign_daily",),
        unique_key=("date", "k"),
        incremental=Incremental(7, ("meta",)),
        partition_by="date",
    )
    summary = build(
        make(client, step="build"),
        DAY,
        models=(model,),
        sql=lambda m, a, s: f"SELECT 'x' AS k, DATE '{s}' AS date",
        built_at=datetime(2026, 12, 1, 8, 25),
    )
    assert summary.since == {"silver_media_x": date(2026, 11, 24)}
    merge = next(q for q in client.queries if "MERGE" in q.sql)
    stmts = parse_bigquery(merge.sql)
    assert [type(s).__name__ for s in stmts] == ["Transaction", "Merge", "Commit"]
    assert mutation_violations(stmts, {"silver.media_x": "date"}) == []
    drop = client.queries[client.queries.index(merge) + 1]
    assert drop.sql.startswith("DROP TABLE IF EXISTS `sandbox-project`.silver._stg_media_x")
    assert "PARTITION BY date" in next(q.sql for q in client.queries if q.sql.startswith("CREATE"))


def test_the_watchdog_runs_through_the_adapter(world):
    client = FakeClient(registry_answer(world))
    client.add("config.platform_accounts", {"platform": "STRING"})
    client.add("bronze.meta_campaign_daily", {"date": "DATE"}, partition="date", required=True)
    client.add("ops.run_log", {"run_date": "DATE"}, partition="run_date")
    client.add("ops.build_log", {"as_of": "DATE"}, partition="as_of")
    alerts = health_check(make(client, step="watchdog"), DAY)
    assert {a.kind for a in alerts} >= {"freshness", "missed_run"}
    assert any("INFORMATION_SCHEMA.PARTITIONS" in q.sql for q in client.queries)


# -- errors ---------------------------------------------------------------------


def forbidden(reason: str) -> api_exceptions.Forbidden:
    return api_exceptions.Forbidden("denied", errors=[{"reason": reason, "message": "denied"}])


@pytest.mark.parametrize(
    "error, kind",
    [
        (api_exceptions.Unauthorized("token expired"), FailureClass.AUTH),
        (forbidden("accessDenied"), FailureClass.AUTH),
        (forbidden("rateLimitExceeded"), FailureClass.RATE_LIMIT),
        (forbidden("quotaExceeded"), FailureClass.RATE_LIMIT),
        (api_exceptions.TooManyRequests("slow down"), FailureClass.RATE_LIMIT),
        (api_exceptions.InternalServerError("oops"), FailureClass.TRANSIENT),
        (api_exceptions.BadGateway("oops"), FailureClass.TRANSIENT),
        (api_exceptions.ServiceUnavailable("oops"), FailureClass.TRANSIENT),
        (api_exceptions.GatewayTimeout("oops"), FailureClass.TRANSIENT),
        (
            api_exceptions.BadRequest("Transaction is aborted due to concurrent update against table x"),
            FailureClass.TRANSIENT,
        ),
        (api_exceptions.BadRequest("Syntax error", errors=[{"reason": "invalidQuery"}]), FailureClass.CONFIG),
        (
            api_exceptions.BadRequest(
                "Query exceeded limit for bytes billed", errors=[{"reason": "bytesBilledLimitExceeded"}]
            ),
            FailureClass.CONFIG,
        ),
        (api_exceptions.NotFound("Not found: Dataset sandbox-project:bronze"), FailureClass.CONFIG),
        (api_exceptions.RetryError("deadline", cause=api_exceptions.ServiceUnavailable("x")), FailureClass.TRANSIENT),
        (api_exceptions.RetryError("deadline", cause=None), FailureClass.TRANSIENT),
        (auth_exceptions.DefaultCredentialsError("no credentials"), FailureClass.AUTH),
        (auth_exceptions.RefreshError("invalid_grant"), FailureClass.AUTH),
        (auth_exceptions.TransportError("dns"), FailureClass.TRANSIENT),
        (requests.ConnectionError("reset"), FailureClass.TRANSIENT),
        (TimeoutError(), FailureClass.TRANSIENT),
    ],
)
def test_client_errors_become_platform_errors_with_a_failure_class(error, kind):
    translated = to_platform_error(error, "query")
    assert isinstance(translated, PlatformError)
    assert translated.platform == "bigquery"
    assert classify(translated) == kind
    assert is_transient(translated) == (kind in (FailureClass.TRANSIENT, FailureClass.RATE_LIMIT))


def test_other_exceptions_are_not_translated():
    assert to_platform_error(ValueError("ours")) is None


def test_errors_are_translated_at_the_boundary():
    bq = make(FakeClient(fail=forbidden("accessDenied")))
    with pytest.raises(PlatformError) as caught:
        bq.query("SELECT 1 AS x FROM ops_run_log")
    assert caught.value.kind == FailureClass.AUTH and caught.value.status == 403
    assert isinstance(caught.value.__cause__, api_exceptions.Forbidden)


def test_a_missing_table_is_not_an_error_but_a_failed_lookup_is():
    client = FakeClient()
    assert make(client).table_exists("bronze_meta_campaign_daily") is False

    def broken(ref):
        raise api_exceptions.ServiceUnavailable("x")

    client.get_table = broken
    with pytest.raises(PlatformError) as caught:
        make(client).table_exists("bronze_meta_campaign_daily")
    assert caught.value.kind == FailureClass.TRANSIENT


# -- selection ------------------------------------------------------------------


def test_bigquery_needs_a_project(monkeypatch, capsys):
    monkeypatch.delenv("ADTECH_BQ_PROJECT", raising=False)
    monkeypatch.delenv("GOOGLE_CLOUD_PROJECT", raising=False)
    assert cli.main(["build", "--warehouse", "bigquery"]) == 2
    assert "--project" in capsys.readouterr().err


@pytest.mark.parametrize("command", ["demo", "scenarios", "migration-demo"])
def test_replays_stay_on_duckdb(command, capsys):
    assert cli.main([command, "--warehouse", "bigquery", "--project", PROJECT]) == 2


def test_the_environment_selects_bigquery(monkeypatch):
    client = FakeClient()
    made: dict[str, Any] = {}

    def fake_client(project, location):
        made.update(project=project, location=location)
        return client

    monkeypatch.setattr("adtech.bigquery.bigquery.Client", fake_client)
    monkeypatch.setenv("ADTECH_WAREHOUSE", "bigquery")
    monkeypatch.setenv("ADTECH_BQ_PROJECT", PROJECT)
    monkeypatch.setenv("ADTECH_BQ_LOCATION", "EU")
    monkeypatch.setenv("ADTECH_BQ_MAX_BYTES_BILLED", str(CAP))
    assert cli.main(["seed-registry"]) == 0
    assert made == {"project": PROJECT, "location": "EU"}
    load = client.loads[0]
    assert load.destination == "ops.load_config_platform_accounts"
    assert load.config.labels == {"step": "seed-registry"}
    assert "DELETE FROM `sandbox-project`.config.platform_accounts WHERE TRUE" in client.queries[0].sql
