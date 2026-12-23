"""A stand-in for `google.cloud.bigquery.Client` that executes what the adapter sends, on DuckDB.

It is not BigQuery. It reads the GoogleSQL the adapter writes back into DuckDB with sqlglot, runs
load and copy jobs on DuckDB tables, and keeps BigQuery's table metadata beside the data (the
schema in BigQuery types and modes, partitioning, clustering, `require_partition_filter`, expiry). That is
enough to run the whole pipeline on `BigQueryWarehouse` without credentials or network, and to
hold both engines to the same contract (tests/test_backend_contract.py).

What a passing test here shows: the jobs and statements the adapter sends compose into the right
tables under the semantics emulated below. What it cannot show: that BigQuery accepts the SQL,
what it bills, or how it behaves under real concurrency, quotas and outages. Emulated:

- scripts: statements run in order; BEGIN/COMMIT TRANSACTION map onto a DuckDB transaction, a
  failing statement rolls it back and fails the job; `ASSERT ... AS 'message'` fails the job;
- `require_partition_filter`: a read or DML of such a table whose own WHERE (or MERGE ON) does
  not name the partition column fails, as BigQuery refuses it (an approximation: BigQuery also
  checks the filter can prune);
- load jobs (NDJSON with an explicit schema, WRITE_TRUNCATE / WRITE_APPEND, CREATE_NEVER); an
  append whose schema names a REQUIRED column as NULLABLE is refused, and so is a NULL in one;
- copy jobs with WRITE_TRUNCATE, which carry the source's expiry to the destination;
- table and dataset metadata calls, `update_table` adding NULLABLE fields and refusing other
  changes; `OPTIONS (expiration_timestamp = ...)` of a CREATE TABLE AS;
- `INFORMATION_SCHEMA.PARTITIONS` for the one query the adapter sends (the latest non-empty day);
- NUMERIC as DECIMAL(38, 9); TIMESTAMPs stored in UTC and returned zone-aware, as the client does.

Faults are scripted with `Fault`: a job refused before it runs, a job that committed but whose
answer was lost, a script stopped after its first DML (rolled back), optionally with a competing
writer committing in between - the shape of BigQuery's concurrent-update abort.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import sqlglot
from google.api_core import exceptions as api_exceptions
from google.cloud import bigquery
from google.cloud.bigquery.retry import DEFAULT_JOB_RETRY
from sqlglot import exp

_TO_DUCKDB = {
    "STRING": "VARCHAR",
    "INT64": "BIGINT",
    "INTEGER": "BIGINT",
    "FLOAT64": "DOUBLE",
    "FLOAT": "DOUBLE",
    "NUMERIC": "DECIMAL(38,9)",
    "BIGNUMERIC": "DECIMAL(38,9)",
    "BOOL": "BOOLEAN",
    "BOOLEAN": "BOOLEAN",
    "DATE": "DATE",
    "TIMESTAMP": "TIMESTAMP",
}
_CANONICAL = {"INTEGER": "INT64", "FLOAT": "FLOAT64", "BOOLEAN": "BOOL"}


def _canonical(kind: str) -> str:
    return _CANONICAL.get(kind.upper(), kind.upper())


def _bigquery_type_of(duckdb_type: str) -> str:
    kind = duckdb_type.upper()
    if kind.startswith("DECIMAL"):
        return "NUMERIC"
    if kind == "VARCHAR":
        return "STRING"
    if kind in ("BIGINT", "INTEGER", "HUGEINT", "SMALLINT", "TINYINT", "UBIGINT", "UINTEGER"):
        return "INT64"
    if kind in ("DOUBLE", "FLOAT"):
        return "FLOAT64"
    if kind in ("BOOLEAN", "DATE"):
        return "BOOL" if kind == "BOOLEAN" else "DATE"
    if kind.startswith("TIMESTAMP"):
        return "TIMESTAMP"
    raise ValueError(f"no BigQuery type for DuckDB {duckdb_type}")


@dataclass
class Fault:
    """`kind` query/load/copy; `match` a substring of the SQL or of the `dataset.table` destination.

    when: "before" - refused, nothing ran; "after" - ran and committed, then the answer was lost;
    "midway" - a script stopped right after its first DML inside the transaction, rolled back.
    `then` runs when the fault fires, after any rollback: a competing writer, say.
    """

    kind: str
    match: str
    error: BaseException
    when: str = "before"
    times: int = 1
    then: Callable[[], None] | None = None
    fired: int = 0


@dataclass
class EmulatedJob:
    rows: list[dict[str, Any]] = field(default_factory=list)
    error: BaseException | None = None
    job_id: str = "emulated"

    def result(self, timeout: float | None = None) -> list[dict[str, Any]]:
        if self.error is not None:
            raise self.error
        return self.rows

    def cancel(self) -> bool:
        return True


@dataclass
class _Meta:
    schema: list[tuple[str, str]]  # (name, BigQuery type) in field order
    partition: str | None = None
    require_filter: bool = False
    clustering: list[str] = field(default_factory=list)
    expires: datetime | None = None
    required: list[str] = field(default_factory=list)


class _Midway(Exception):
    pass


class EmulatedClient:
    def __init__(self, path: str | Path, project: str):
        self.path = str(path)
        self.project = project
        self.con = duckdb.connect(self.path)
        self.faults: list[Fault] = []
        self.jobs: list[tuple[str, str]] = []  # (kind, sql or destination) of every job that ran
        self.con.execute("CREATE SCHEMA IF NOT EXISTS _emulator")
        self.con.execute("CREATE TABLE IF NOT EXISTS _emulator.tables (dataset VARCHAR, name VARCHAR, meta VARCHAR)")
        self.con.execute("CREATE TABLE IF NOT EXISTS _emulator.datasets (name VARCHAR, location VARCHAR)")

    def close(self) -> None:
        self.con.close()

    # -- metadata ---------------------------------------------------------------

    def _meta(self, dataset: str, name: str) -> _Meta | None:
        row = self.con.execute(
            "SELECT meta FROM _emulator.tables WHERE dataset = ? AND name = ?", [dataset, name]
        ).fetchone()
        if row is None:
            return None
        raw = json.loads(row[0])
        expires = datetime.fromisoformat(raw["expires"]) if raw.get("expires") else None
        return _Meta(
            [tuple(f) for f in raw["schema"]],
            raw["partition"],
            raw["require_filter"],
            raw["clustering"],
            expires,
            raw["required"],
        )

    def _save_meta(self, dataset: str, name: str, meta: _Meta) -> None:
        raw = {
            "schema": meta.schema,
            "partition": meta.partition,
            "require_filter": meta.require_filter,
            "clustering": meta.clustering,
            "expires": meta.expires.isoformat() if meta.expires else None,
            "required": meta.required,
        }
        self.con.execute("DELETE FROM _emulator.tables WHERE dataset = ? AND name = ?", [dataset, name])
        self.con.execute("INSERT INTO _emulator.tables VALUES (?, ?, ?)", [dataset, name, json.dumps(raw)])

    def _drop(self, dataset: str, name: str) -> None:
        self.con.execute(f'DROP TABLE IF EXISTS "{dataset}"."{name}"')
        self.con.execute("DELETE FROM _emulator.tables WHERE dataset = ? AND name = ?", [dataset, name])

    def _need_dataset(self, dataset: str) -> None:
        if not self.con.execute("SELECT 1 FROM _emulator.datasets WHERE name = ?", [dataset]).fetchone():
            raise api_exceptions.NotFound(f"Not found: Dataset {self.project}:{dataset}")

    def _create(self, dataset: str, name: str, meta: _Meta) -> None:
        self._need_dataset(dataset)
        columns = ", ".join(
            f'"{c}" {_TO_DUCKDB[_canonical(t)]}{" NOT NULL" if c in meta.required else ""}' for c, t in meta.schema
        )
        self.con.execute(f'CREATE TABLE "{dataset}"."{name}" ({columns})')
        self._save_meta(dataset, name, meta)

    def _schema_of(self, dataset: str, name: str) -> list[tuple[str, str]]:
        described = self.con.execute(f'DESCRIBE "{dataset}"."{name}"').fetchall()
        return [(row[0], _bigquery_type_of(row[1])) for row in described]

    # -- datasets ---------------------------------------------------------------

    def create_dataset(self, dataset: bigquery.Dataset, exists_ok: bool = False) -> bigquery.Dataset:
        if self.con.execute("SELECT 1 FROM _emulator.datasets WHERE name = ?", [dataset.dataset_id]).fetchone():
            if not exists_ok:
                raise api_exceptions.Conflict(f"Already Exists: Dataset {self.project}:{dataset.dataset_id}")
            return dataset
        self.con.execute(f'CREATE SCHEMA IF NOT EXISTS "{dataset.dataset_id}"')
        self.con.execute("INSERT INTO _emulator.datasets VALUES (?, ?)", [dataset.dataset_id, dataset.location])
        return dataset

    def get_dataset(self, ref: bigquery.DatasetReference) -> bigquery.Dataset:
        row = self.con.execute("SELECT location FROM _emulator.datasets WHERE name = ?", [ref.dataset_id]).fetchone()
        if row is None:
            raise api_exceptions.NotFound(f"Not found: Dataset {self.project}:{ref.dataset_id}")
        dataset = bigquery.Dataset(ref)
        dataset.location = row[0]
        return dataset

    # -- tables -----------------------------------------------------------------

    def get_table(self, ref: bigquery.TableReference) -> bigquery.Table:
        meta = self._meta(ref.dataset_id, ref.table_id)
        if meta is None:
            raise api_exceptions.NotFound(f"Not found: Table {self.project}:{ref.dataset_id}.{ref.table_id}")
        fields = [
            bigquery.SchemaField(c, t, mode="REQUIRED" if c in meta.required else "NULLABLE") for c, t in meta.schema
        ]
        table = bigquery.Table(ref, schema=fields)
        table.expires = meta.expires
        if meta.partition:
            table.time_partitioning = bigquery.TimePartitioning(field=meta.partition)
            table.require_partition_filter = meta.require_filter
        if meta.clustering:
            table.clustering_fields = meta.clustering
        count = self.con.execute(f'SELECT COUNT(*) FROM "{ref.dataset_id}"."{ref.table_id}"').fetchone()
        table._properties["numRows"] = str(count[0] if count else 0)
        return table

    def create_table(self, table: bigquery.Table, exists_ok: bool = False) -> bigquery.Table:
        if self._meta(table.dataset_id, table.table_id) is not None:
            if not exists_ok:
                raise api_exceptions.Conflict(f"Already Exists: Table {table.dataset_id}.{table.table_id}")
            return self.get_table(table.reference)
        partitioning = table.time_partitioning
        meta = _Meta(
            [(f.name, _canonical(f.field_type)) for f in table.schema],
            partitioning.field if partitioning else None,
            bool(table.require_partition_filter),
            list(table.clustering_fields or []),
            required=_required(table.schema),
        )
        self._create(table.dataset_id, table.table_id, meta)
        return self.get_table(table.reference)

    def update_table(self, table: bigquery.Table, fields: list[str]) -> bigquery.Table:
        meta = self._meta(table.dataset_id, table.table_id)
        if meta is None:
            raise api_exceptions.NotFound(f"Not found: Table {table.dataset_id}.{table.table_id}")
        if "schema" in fields:
            wanted = [(f.name, _canonical(f.field_type)) for f in table.schema]
            if wanted[: len(meta.schema)] != meta.schema or _required(table.schema) != meta.required:
                raise api_exceptions.BadRequest("Provided Schema does not match Table: fields can only be added")
            for column, kind in wanted[len(meta.schema) :]:
                self.con.execute(
                    f'ALTER TABLE "{table.dataset_id}"."{table.table_id}" ADD COLUMN "{column}" {_TO_DUCKDB[kind]}'
                )
            meta.schema = wanted
        if "expires" in fields:
            meta.expires = table.expires
        self._save_meta(table.dataset_id, table.table_id, meta)
        return self.get_table(table.reference)

    def delete_table(self, ref: bigquery.TableReference, not_found_ok: bool = False) -> None:
        if self._meta(ref.dataset_id, ref.table_id) is None:
            if not_found_ok:
                return
            raise api_exceptions.NotFound(f"Not found: Table {ref.dataset_id}.{ref.table_id}")
        self._drop(ref.dataset_id, ref.table_id)

    def list_tables(self, ref: bigquery.DatasetReference) -> list[bigquery.TableReference]:
        self._need_dataset(ref.dataset_id)
        names = self.con.execute(
            "SELECT name FROM _emulator.tables WHERE dataset = ? ORDER BY name", [ref.dataset_id]
        ).fetchall()
        return [bigquery.TableReference(ref, name) for (name,) in names]

    def expiring(self, dataset: str) -> dict[str, datetime | None]:
        """Tables of a dataset and their expiry, for tests of the cleanup insurance."""
        names = self.con.execute("SELECT name FROM _emulator.tables WHERE dataset = ?", [dataset]).fetchall()
        return {name: meta.expires for (name,) in names if (meta := self._meta(dataset, name)) is not None}

    # -- faults -----------------------------------------------------------------

    def _fault(self, kind: str, target: str, when: str) -> Fault | None:
        for fault in self.faults:
            if fault.kind == kind and fault.when == when and fault.match in target and fault.fired < fault.times:
                fault.fired += 1
                return fault
        return None

    def _fire(self, fault: Fault) -> None:
        if fault.then is not None:
            fault.then()
        raise fault.error

    def _job(self, kind: str, target: str, run: Callable[[], list[dict[str, Any]]]) -> EmulatedJob:
        job = EmulatedJob()
        try:
            if fault := self._fault(kind, target, "before"):
                self._fire(fault)
            job.rows = run()
            self.jobs.append((kind, target))
            if fault := self._fault(kind, target, "after"):
                self._fire(fault)
        except Exception as exc:
            job.error = exc
        return job

    # -- load and copy jobs -----------------------------------------------------

    def load_table_from_file(
        self, file: Any, destination: bigquery.TableReference, job_config: Any = None, location: str | None = None
    ) -> EmulatedJob:
        rows = [json.loads(line) for line in file.read().decode().splitlines() if line]
        target = f"{destination.dataset_id}.{destination.table_id}"
        return self._job("load", target, lambda: self._load(destination, rows, job_config))

    def _load(self, ref: bigquery.TableReference, rows: list[dict[str, Any]], config: Any) -> list[dict[str, Any]]:
        dataset, name = ref.dataset_id, ref.table_id
        schema = [(f.name, _canonical(f.field_type)) for f in config.schema]
        required = _required(config.schema)
        meta = self._meta(dataset, name)
        self.con.begin()
        try:
            if config.write_disposition == "WRITE_TRUNCATE":
                if meta is not None:
                    self._drop(dataset, name)
                elif config.create_disposition == "CREATE_NEVER":
                    raise api_exceptions.NotFound(f"Not found: Table {dataset}.{name}")
                kept = meta or _Meta(schema)
                self._create(
                    dataset,
                    name,
                    _Meta(schema, kept.partition, kept.require_filter, kept.clustering, required=required),
                )
            elif meta is None:
                if config.create_disposition == "CREATE_NEVER":
                    raise api_exceptions.NotFound(f"Not found: Table {dataset}.{name}")
                self._create(dataset, name, _Meta(schema, required=required))
            else:
                known = dict(meta.schema)
                if any(known.get(column) != kind for column, kind in schema):
                    raise api_exceptions.BadRequest(f"Provided Schema does not match Table {dataset}.{name}")
                for column, _ in schema:
                    if column in meta.required and column not in required:
                        raise api_exceptions.BadRequest(
                            f"Provided Schema does not match Table {self.project}:{dataset}.{name}. "
                            f"Field {column} has changed mode from REQUIRED to NULLABLE"
                        )
            columns = ", ".join(f'"{c}"' for c, _ in schema)
            marks = ", ".join("?" for _ in schema)
            values = [[_from_json(row.get(c), kind) for c, kind in schema] for row in rows]
            if values:
                self.con.executemany(f'INSERT INTO "{dataset}"."{name}" ({columns}) VALUES ({marks})', values)
            self.con.commit()
        except duckdb.ConstraintException as exc:
            self.con.rollback()
            raise api_exceptions.BadRequest(f"Missing required field: {exc}") from exc
        except Exception:
            self.con.rollback()
            raise
        return []

    def copy_table(
        self,
        source: bigquery.TableReference,
        destination: bigquery.TableReference,
        job_config: Any = None,
        location: str | None = None,
    ) -> EmulatedJob:
        target = f"{destination.dataset_id}.{destination.table_id}"
        return self._job("copy", target, lambda: self._copy(source, destination, job_config))

    def _copy(self, source: bigquery.TableReference, destination: bigquery.TableReference, config: Any) -> list:
        assert config.write_disposition == "WRITE_TRUNCATE", "the adapter publishes by replacing"
        meta = self._meta(source.dataset_id, source.table_id)
        if meta is None:
            raise api_exceptions.NotFound(f"Not found: Table {source.dataset_id}.{source.table_id}")
        self.con.begin()
        try:
            self.con.execute(
                f'CREATE OR REPLACE TABLE "{destination.dataset_id}"."{destination.table_id}" AS '
                f'SELECT * FROM "{source.dataset_id}"."{source.table_id}"'
            )
            self._save_meta(destination.dataset_id, destination.table_id, meta)
            self.con.commit()
        except Exception:
            self.con.rollback()
            raise
        return []

    # -- query jobs -------------------------------------------------------------

    def query(
        self, sql: str, job_config: Any = None, location: str | None = None, job_retry: Any = DEFAULT_JOB_RETRY
    ) -> EmulatedJob:
        if job_retry is not None:
            raise AssertionError("the client would resubmit a failed job behind the adapter's back")
        if job_config is None or not job_config.maximum_bytes_billed:
            raise AssertionError("every query job carries maximum_bytes_billed")
        params = {p.name: _param_value(p) for p in job_config.query_parameters}
        return self._job("query", sql, lambda: self._script(sql, params))

    def _script(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        statements = [s.strip() for s in re.split(r";[ \t]*(?:\n|$)", sql) if s.strip()]
        in_transaction, dml_in_transaction, rows = False, 0, []
        midway = self._fault("query", sql, "midway")
        try:
            for statement in statements:
                upper = statement.upper()
                if upper == "BEGIN TRANSACTION":
                    self.con.begin()
                    in_transaction = True
                elif upper == "COMMIT TRANSACTION":
                    self.con.commit()
                    in_transaction = False
                elif upper.startswith("ASSERT"):
                    self._assert(statement, params)
                else:
                    rows = self._statement(statement, params)
                    if in_transaction:
                        dml_in_transaction += 1
                        if midway is not None and dml_in_transaction == 1:
                            raise _Midway
        except _Midway:
            self.con.rollback()
            assert midway is not None
            self._fire(midway)
        except Exception:
            if in_transaction:
                self.con.rollback()
            raise
        if in_transaction:
            self.con.rollback()
            raise api_exceptions.BadRequest("Transaction was not committed before the script ended")
        return rows

    def _assert(self, statement: str, params: dict[str, Any]) -> None:
        match = re.fullmatch(r"ASSERT\s+(.+?)\s+AS\s+'([^']*)'", statement, flags=re.S | re.I)
        assert match, statement
        holds = self._statement(f"SELECT CAST(({match[1]}) AS BOOL) AS ok", params)
        if not holds or holds[0]["ok"] is not True:
            raise api_exceptions.BadRequest(f"Assertion failed: {match[2]}", errors=[{"reason": "invalidQuery"}])

    def _statement(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "INFORMATION_SCHEMA.PARTITIONS" in sql:
            return self._partitions(sql, params)
        ctas = re.fullmatch(
            r"CREATE OR REPLACE TABLE\s+(\S+)\s*(?:PARTITION BY\s+(\w+)\s*)?(?:CLUSTER BY\s+([\w, ]+?)\s*)?"
            r"(?:\nOPTIONS \(expiration_timestamp = "
            r"TIMESTAMP_ADD\(CURRENT_TIMESTAMP\(\), INTERVAL (\d+) HOUR\)\))?\nAS\s+(.+)",
            sql,
            flags=re.S,
        )
        if ctas:
            expires = datetime.now(UTC) + timedelta(hours=int(ctas[4])) if ctas[4] else None
            return self._ctas(ctas[1], ctas[2], ctas[3], expires, ctas[5], params)
        tree = sqlglot.parse_one(sql, read="bigquery")
        if isinstance(tree, exp.Drop):
            table = tree.find(exp.Table)
            assert table is not None
            if self._meta(table.db, table.name) is None and not tree.args.get("exists"):
                raise api_exceptions.NotFound(f"Not found: Table {table.db}.{table.name}")
            self._drop(table.db, table.name)
            return []
        self._check_partition_filters(tree)
        return self._run(tree, params)

    def _run(self, tree: exp.Expression, params: dict[str, Any]) -> list[dict[str, Any]]:
        for table in tree.find_all(exp.Table):
            if table.args.get("catalog"):
                table.set("catalog", None)
        used = {p.name for p in tree.find_all(exp.Parameter)}
        tree = tree.transform(_numeric)
        try:
            cursor = self.con.execute(tree.sql(dialect="duckdb"), {k: v for k, v in params.items() if k in used})
        except duckdb.Error as exc:
            raise api_exceptions.BadRequest(f"emulated: {exc}", errors=[{"reason": "invalidQuery"}]) from exc
        if cursor.description is None:
            return []
        names = [d[0] for d in cursor.description]
        return [dict(zip(names, (_to_client(v) for v in row), strict=True)) for row in cursor.fetchall()]

    def _ctas(
        self,
        name: str,
        partition: str | None,
        cluster: str | None,
        expires: datetime | None,
        select: str,
        params: dict[str, Any],
    ) -> list[dict[str, Any]]:
        tree = sqlglot.parse_one(f"SELECT * FROM {name}", read="bigquery")
        table = tree.find(exp.Table)
        assert table is not None
        dataset, local = table.db, table.name
        self._need_dataset(dataset)
        body = sqlglot.parse_one(select, read="bigquery")
        self._check_partition_filters(body)
        for t in body.find_all(exp.Table):
            if t.args.get("catalog"):
                t.set("catalog", None)
        body = body.transform(_numeric)
        try:
            self.con.execute(f'CREATE OR REPLACE TABLE "{dataset}"."{local}" AS {body.sql(dialect="duckdb")}')
        except duckdb.Error as exc:
            raise api_exceptions.BadRequest(f"emulated: {exc}", errors=[{"reason": "invalidQuery"}]) from exc
        clustering = [c.strip() for c in cluster.split(",")] if cluster else []
        self._save_meta(dataset, local, _Meta(self._schema_of(dataset, local), partition, False, clustering, expires))
        return []

    def _partitions(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        match = re.search(r"`[^`]+`\.(\w+)\.INFORMATION_SCHEMA\.PARTITIONS", sql)
        assert match and "MAX(PARSE_DATE('%Y%m%d', partition_id))" in sql, "only the adapter's freshness read"
        dataset, name = match[1], params["table"]
        meta = self._meta(dataset, name)
        if meta is None or meta.partition is None:
            return [{"v": None}]
        found = self.con.execute(f'SELECT MAX("{meta.partition}") FROM "{dataset}"."{name}"').fetchone()
        return [{"v": found[0] if found else None}]

    def _check_partition_filters(self, tree: exp.Expression) -> None:
        for table in tree.find_all(exp.Table):
            meta = self._meta(table.db, table.name) if table.db else None
            if meta is None or not meta.require_filter or meta.partition is None:
                continue
            if isinstance(table.parent, exp.Schema) or (
                isinstance(table.parent, exp.Insert) and table.parent.this is table
            ):
                continue  # the target of an INSERT is written, not read
            scope = table.find_ancestor(exp.Select, exp.Delete, exp.Update, exp.Merge)
            condition = None
            if isinstance(scope, exp.Merge):
                condition = scope.args.get("on")
            elif scope is not None:
                condition = scope.args.get("where")
            if condition is None or not any(c.name == meta.partition for c in condition.find_all(exp.Column)):
                raise api_exceptions.BadRequest(
                    f"Cannot query over table '{table.db}.{table.name}' without a filter over column(s) "
                    f"'{meta.partition}' that can be used for partition elimination",
                    errors=[{"reason": "invalidQuery"}],
                )


def _required(fields: Any) -> list[str]:
    return [f.name for f in fields if f.mode == "REQUIRED"]


def _numeric(node: exp.Expression) -> exp.Expression:
    # sqlglot reads NUMERIC as a bare DECIMAL, which DuckDB takes as DECIMAL(18, 3).
    if isinstance(node, exp.DataType) and node.this in (exp.DataType.Type.DECIMAL, exp.DataType.Type.BIGDECIMAL):
        if not node.expressions:
            return exp.DataType.build("DECIMAL(38, 9)")
    return node


def _param_value(parameter: Any) -> Any:
    if isinstance(parameter, bigquery.ArrayQueryParameter):
        return [_naive_utc(v) for v in parameter.values]
    return _naive_utc(parameter.value)


def _naive_utc(value: Any) -> Any:
    if isinstance(value, datetime) and value.tzinfo is not None:
        return value.astimezone(UTC).replace(tzinfo=None)
    return value


def _to_client(value: Any) -> Any:
    # The client library returns TIMESTAMP values zone-aware in UTC.
    if isinstance(value, datetime) and value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value


def _from_json(value: Any, kind: str) -> Any:
    if value is None:
        return None
    if kind == "NUMERIC":
        return Decimal(str(value))
    if kind == "DATE":
        return date.fromisoformat(value)
    if kind == "TIMESTAMP":
        return _naive_utc(datetime.fromisoformat(value))
    if kind == "INT64":
        return int(value)
    if kind == "FLOAT64":
        return float(value)
    if kind == "BOOL":
        return bool(value)
    return str(value)
