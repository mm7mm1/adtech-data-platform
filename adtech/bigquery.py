"""The warehouse on BigQuery, for the deployed jobs (`--warehouse bigquery` or `ADTECH_WAREHOUSE=bigquery`).

Each operation maps onto the statements in sql/bigquery/:

- `replace_window` / `replace_table`: a load job writes the rows to `ops.load_<table>`
  (WRITE_TRUNCATE), then one script checks the load table and, between BEGIN TRANSACTION and
  COMMIT TRANSACTION, deletes the window for the refetched accounts (the whole table for a
  snapshot) and inserts from the load table (bronze_replace_window.sql).
- `append` (the run log, the build log): one load job with WRITE_APPEND.
- `swap` (full models): a copy job with WRITE_TRUNCATE, then the staging table is dropped
  (publish_gold_pacing.sql).
- `transaction()`: the DML executed inside it is sent as one script between BEGIN TRANSACTION and
  COMMIT TRANSACTION when the block ends; the incremental MERGE of silver goes through it
  (silver_media_daily_merge.sql). DDL inside it is refused, as BigQuery refuses it.
- `query` / `scalar` / `execute` take the pipeline's DuckDB SQL; `translate` rewrites it into
  GoogleSQL with sqlglot, qualifies local table names (`bronze_meta_campaign_daily` ->
  `project`.bronze.meta_campaign_daily) and turns `?` into named parameters.

Every query job carries `maximum_bytes_billed`, and every job the labels `step` and `model` that
sql/bigquery/monitoring/cost_by_step.sql groups by. Errors of the client library are translated
into `PlatformError("bigquery", ...)` with a failure class at this boundary, so the run log, the
alerts and `call_with_retries` treat a warehouse failure like a platform failure.

Nothing here has run against BigQuery: the tests replace the client and check the SQL and the job
configurations it receives.
"""

from __future__ import annotations

import io
import json
import logging
import math
import re
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any, NoReturn

import requests
import sqlglot
from google.api_core import exceptions as api_exceptions
from google.auth import exceptions as auth_exceptions
from google.cloud import bigquery
from sqlglot import exp
from sqlglot.dialects.duckdb import DuckDB
from sqlglot.errors import ErrorLevel
from sqlglot.tokens import TokenType

from adtech.errors import FailureClass, PlatformError
from adtech.warehouse import LOADED_AT, BaseWarehouse, Schema, SchemaMismatch, Window

log = logging.getLogger(__name__)

PLATFORM = "bigquery"
# One dataset per layer, so IAM is granted per layer (infra/terraform/iam.tf).
LAYERS = ("config", "bronze", "silver", "gold", "ops")
STAGING_PREFIX = "_stg_"
LOAD_PREFIX = "load_"
DEFAULT_MAX_BYTES_BILLED = 10 * 1024**3
DEFAULT_TIMEOUT = 600.0
# Log tables are partitioned by their own day column; every other table with a `date` column by `date`.
PARTITION_COLUMNS = {"ops_run_log": "run_date", "ops_build_log": "as_of"}
EARLIEST_DATE = "DATE '0001-01-01'"

QueryParameter = bigquery.ScalarQueryParameter | bigquery.ArrayQueryParameter


# -- names and types ------------------------------------------------------------


def split_name(local: str) -> tuple[str, str]:
    """`bronze_meta_campaign_daily` -> (bronze, meta_campaign_daily); `_stg_gold_pacing` -> (gold, _stg_pacing)."""
    staging = local.startswith(STAGING_PREFIX)
    layer, sep, rest = local.removeprefix(STAGING_PREFIX).partition("_")
    if not sep or not rest or layer not in LAYERS:
        raise ValueError(f"{local!r} is not a table of a layer ({', '.join(LAYERS)})")
    return layer, STAGING_PREFIX + rest if staging else rest


def local_name(dataset: str, table: str) -> str:
    if table.startswith(STAGING_PREFIX):
        return f"{STAGING_PREFIX}{dataset}_{table.removeprefix(STAGING_PREFIX)}"
    return f"{dataset}_{table}"


_SCALAR_TYPES = {
    "VARCHAR": "STRING",
    "INTEGER": "INT64",
    "BIGINT": "INT64",
    "DOUBLE": "FLOAT64",
    "DECIMAL": "NUMERIC",
    "BOOLEAN": "BOOL",
    "DATE": "DATE",
    "TIMESTAMP": "TIMESTAMP",
}
# The tables API reports the legacy names of the GoogleSQL types.
_CANONICAL = {
    "INTEGER": "INT64",
    "FLOAT": "FLOAT64",
    "BOOLEAN": "BOOL",
    "DECIMAL": "NUMERIC",
    "BIGDECIMAL": "BIGNUMERIC",
}


def bigquery_type(duckdb_type: str) -> str:
    """The BigQuery column type for a writer's DuckDB type. Money (DECIMAL) is NUMERIC, never FLOAT64."""
    kind = duckdb_type.upper().replace(" ", "")
    if match := re.fullmatch(r"(?:DECIMAL|NUMERIC)\((\d+),(\d+)\)", kind):
        precision, scale = int(match[1]), int(match[2])
        # NUMERIC holds 29 digits before the point and 9 after; anything wider needs BIGNUMERIC.
        return "NUMERIC" if scale <= 9 and precision - scale <= 29 else "BIGNUMERIC"
    try:
        return _SCALAR_TYPES[kind]
    except KeyError:
        raise ValueError(f"no BigQuery type for {duckdb_type!r}") from None


def canonical_type(api_type: str) -> str:
    kind = api_type.upper()
    return _CANONICAL.get(kind, kind)


# -- SQL translation ------------------------------------------------------------


@dataclass(frozen=True)
class Statement:
    sql: str
    parameters: int
    dml: bool


_DML = (exp.Insert, exp.Update, exp.Delete, exp.Merge)


def translate(sql: str, project: str, *, prefix: str = "p") -> Statement:
    """The pipeline's DuckDB SQL as GoogleSQL, with tables qualified and `?` as `@<prefix><n>`.

    A construct sqlglot cannot translate raises instead of producing SQL BigQuery would read
    differently.
    """
    numbered = _number_placeholders(sql)
    trees = [t for t in sqlglot.parse(numbered, read="duckdb") if t is not None]
    if len(trees) != 1:
        raise ValueError(f"expected one statement, got {len(trees)}")
    tree = trees[0]
    ctes = {cte.alias_or_name for cte in tree.find_all(exp.CTE)}
    for table in list(tree.find_all(exp.Table)):
        if table.args.get("db") or not isinstance(table.this, exp.Identifier) or table.name in ctes:
            continue
        dataset, name = split_name(table.name)
        table.set("this", exp.to_identifier(name))
        table.set("db", exp.to_identifier(dataset))
        table.set("catalog", exp.to_identifier(project, quoted=True))

    count = 0

    def rewrite(node: exp.Expression) -> exp.Expression:
        nonlocal count
        if isinstance(node, exp.Placeholder) and node.this is not None:
            count += 1
            return exp.Parameter(this=exp.var(f"{prefix}{int(node.this) - 1}"))
        if isinstance(node, exp.GenerateSeries) and isinstance(node.args.get("step"), exp.Interval):
            # DuckDB's generate_series over dates is GENERATE_DATE_ARRAY in BigQuery (sqlglot
            # would write GENERATE_ARRAY, which only takes numbers).
            step = node.args["step"]
            amount = step.this
            if isinstance(amount, exp.Literal) and amount.is_string:
                amount = exp.Literal.number(amount.this)
            return exp.GenerateDateArray(
                start=node.args["start"],
                end=node.args["end"],
                step=exp.Interval(this=amount, unit=step.args.get("unit")),
            )
        return node

    tree = tree.transform(rewrite)
    out = tree.sql(dialect="bigquery", comments=False, unsupported_level=ErrorLevel.RAISE)
    return Statement(out, count, isinstance(tree, _DML))


def _number_placeholders(sql: str) -> str:
    """`?` -> `$1`, `$2`, ... in text order, so parameters keep their order whatever sqlglot reorders."""
    tokens = [t for t in DuckDB().tokenize(sql) if t.token_type == TokenType.PLACEHOLDER and t.text == "?"]
    parts, last = [], 0
    for n, token in enumerate(tokens, start=1):
        parts += [sql[last : token.start], f"${n}"]
        last = token.end + 1
    return "".join(parts) + sql[last:]


def _param_type(value: Any) -> str:
    if isinstance(value, bool):
        return "BOOL"
    if isinstance(value, int):
        return "INT64"
    if isinstance(value, float):
        return "FLOAT64"
    if isinstance(value, Decimal):
        return "NUMERIC"
    if isinstance(value, datetime):
        return "TIMESTAMP"
    if isinstance(value, date):
        return "DATE"
    if isinstance(value, str):
        return "STRING"
    raise TypeError(f"no BigQuery parameter type for {value!r} ({type(value).__name__}); write NULLs into the SQL")


def query_parameter(name: str, value: Any) -> QueryParameter:
    if isinstance(value, (list, tuple, set, frozenset)):
        values = sorted(value) if isinstance(value, (set, frozenset)) else list(value)
        return bigquery.ArrayQueryParameter(name, _param_type(values[0]) if values else "STRING", values)
    return bigquery.ScalarQueryParameter(name, _param_type(value), value)


def _from_bigquery(value: Any) -> Any:
    # The pipeline stamps naive wall-clock times; BigQuery stores them as TIMESTAMPs of that value in
    # UTC and returns them zone-aware. Stripping the zone makes them compare with the stamps the code makes.
    if isinstance(value, datetime) and value.tzinfo is not None:
        return value.astimezone(UTC).replace(tzinfo=None)
    return value


def _json_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return format(value, "f")  # a string: exact for NUMERIC, never an exponent
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError(f"{value} cannot be loaded into BigQuery")
    return value


def _label(value: str) -> str:
    # Label values: lowercase letters, digits, underscores and dashes, at most 63 characters.
    return re.sub(r"[^a-z0-9_-]", "_", value.lower())[:63]


# -- errors ---------------------------------------------------------------------

_RATE_LIMIT_REASONS = {"rateLimitExceeded", "quotaExceeded", "jobRateLimitExceeded"}
_TRANSIENT_REASONS = {"backendError", "internalError", "jobBackendError", "jobInternalError", "timeout"}
_AUTH_REASONS = {"accessDenied"}
_TRANSIENT_STATUSES = {500, 502, 503, 504}


def to_platform_error(exc: BaseException, action: str = "") -> PlatformError | None:
    """The `PlatformError` for an exception of the client library, or None for any other exception."""
    prefix = f"{action}: " if action else ""
    if isinstance(exc, api_exceptions.RetryError):
        # The client's own retries ran out; the last error says why.
        cause = to_platform_error(exc.cause, action) if exc.cause is not None else None
        return cause or PlatformError(PLATFORM, "retry", f"{prefix}{exc.message}", kind=FailureClass.TRANSIENT)
    if isinstance(exc, api_exceptions.GoogleAPICallError):
        reasons = {e.get("reason") for e in exc.errors or [] if isinstance(e, Mapping)}
        reason = getattr(exc, "reason", None)
        if reason:
            reasons.add(reason)
        message = f"{prefix}{exc.message}"
        return PlatformError(PLATFORM, exc.code or "error", message, kind=_api_failure(exc, reasons))
    if isinstance(exc, auth_exceptions.TransportError):
        return PlatformError(PLATFORM, "auth", f"{prefix}{exc}", kind=FailureClass.TRANSIENT)
    if isinstance(exc, auth_exceptions.GoogleAuthError):
        # No credentials, or a token that cannot be refreshed: a person has to act.
        return PlatformError(PLATFORM, "auth", f"{prefix}{exc}", kind=FailureClass.AUTH)
    if isinstance(exc, (requests.ConnectionError, requests.Timeout, ConnectionError, TimeoutError)):
        return PlatformError(PLATFORM, "network", f"{prefix}{exc}", kind=FailureClass.TRANSIENT)
    return None


def _api_failure(exc: api_exceptions.GoogleAPICallError, reasons: set[str | None]) -> FailureClass:
    if reasons & _RATE_LIMIT_REASONS or isinstance(exc, api_exceptions.TooManyRequests):
        return FailureClass.RATE_LIMIT
    if reasons & _TRANSIENT_REASONS or exc.code in _TRANSIENT_STATUSES:
        return FailureClass.TRANSIENT
    if "concurrent update" in exc.message.lower():
        # Another DML transaction mutated the table first; the same statement succeeds on a later run.
        return FailureClass.TRANSIENT
    if reasons & _AUTH_REASONS or isinstance(exc, (api_exceptions.Unauthorized, api_exceptions.Forbidden)):
        return FailureClass.AUTH
    if isinstance(exc, (api_exceptions.BadRequest, api_exceptions.NotFound, api_exceptions.Conflict)):
        # A wrong query, a missing dataset or table, or the bytes-billed cap: retrying changes nothing.
        return FailureClass.CONFIG
    return FailureClass.UNKNOWN


def raise_translated(exc: BaseException, action: str) -> NoReturn:
    translated = to_platform_error(exc, action)
    if translated is None:
        raise exc
    raise translated from exc


@contextmanager
def boundary(action: str) -> Iterator[None]:
    """Every call into the client library goes through here."""
    try:
        yield
    except PlatformError:
        raise
    except Exception as exc:
        raise_translated(exc, action)


# -- the warehouse --------------------------------------------------------------


class BigQueryWarehouse(BaseWarehouse):
    def __init__(
        self,
        project: str,
        *,
        location: str = "US",
        client: Any = None,
        maximum_bytes_billed: int = DEFAULT_MAX_BYTES_BILLED,
        labels: Mapping[str, str] | None = None,
        timeout: float = DEFAULT_TIMEOUT,
    ):
        super().__init__()
        self.project = project
        self.location = location
        self.maximum_bytes_billed = maximum_bytes_billed
        self.timeout = timeout
        self.labels = dict(labels or {})
        self.path = f"bigquery://{project}"
        if client is None:
            with boundary("connect"):
                client = bigquery.Client(project=project, location=location)
        self.client = client
        # DML collected inside transaction(), run as one script when the block ends.
        self._pending: list[str] | None = None
        self._pending_params: list[QueryParameter] = []

    def close(self) -> None:
        self.client.close()

    # -- names ---------------------------------------------------------------

    def ref(self, local: str) -> bigquery.TableReference:
        dataset, table = split_name(local)
        return bigquery.TableReference(bigquery.DatasetReference(self.project, dataset), table)

    def sql_name(self, local: str) -> str:
        dataset, table = split_name(local)
        return f"`{self.project}`.{dataset}.{table}"

    def _load_name(self, local: str) -> str:
        return f"ops_{LOAD_PREFIX}{local}"

    # -- jobs ----------------------------------------------------------------

    def _job_labels(self) -> dict[str, str]:
        return {_label(key): _label(value) for key, value in self.labels.items()}

    def _run(self, sql: str, parameters: Sequence[QueryParameter] = ()) -> list[dict[str, Any]]:
        config = bigquery.QueryJobConfig(
            query_parameters=list(parameters),
            maximum_bytes_billed=self.maximum_bytes_billed,
            labels=self._job_labels(),
            use_legacy_sql=False,
        )
        log.debug("bigquery query: %s", sql)
        with boundary("query"):
            job = self.client.query(sql, job_config=config, location=self.location)
            result = job.result(timeout=self.timeout)
            return [{key: _from_bigquery(value) for key, value in row.items()} for row in result]

    def _load(
        self,
        local: str,
        schema: Schema,
        rows: Sequence[Mapping[str, Any]],
        *,
        write_disposition: str,
        create_disposition: str,
    ) -> None:
        payload = "".join(json.dumps({c: _json_value(row[c]) for c in schema}) + "\n" for row in rows)
        config = bigquery.LoadJobConfig(
            schema=[bigquery.SchemaField(column, bigquery_type(kind)) for column, kind in schema.items()],
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            write_disposition=write_disposition,
            create_disposition=create_disposition,
            labels=self._job_labels(),
        )
        with boundary(f"load {local}"):
            job = self.client.load_table_from_file(
                io.BytesIO(payload.encode()), self.ref(local), job_config=config, location=self.location
            )
            job.result(timeout=self.timeout)

    def _drop_quietly(self, local: str) -> None:
        # Cleanup of a staging or load table after the write it served has committed: a leftover
        # is overwritten by the next run, so failing here would only misreport a good write.
        try:
            with boundary(f"drop {local}"):
                self.client.delete_table(self.ref(local), not_found_ok=True)
        except PlatformError as exc:
            log.warning("could not drop %s: %s", local, exc)

    def _table(self, local: str) -> Any:
        try:
            return self.client.get_table(self.ref(local))
        except api_exceptions.NotFound:
            return None
        except Exception as exc:
            raise_translated(exc, f"get table {local}")

    def _partition_filter(self, table: Any) -> str:
        """A filter that reads every partition, for the few reads of a table that requires one."""
        partitioning = table.time_partitioning
        if partitioning is None or not partitioning.field or not table.require_partition_filter:
            return ""
        return f" WHERE {partitioning.field} >= {EARLIEST_DATE}"

    # -- reads ---------------------------------------------------------------

    def query(self, sql: str, params: Sequence[Any] | None = None) -> list[dict[str, Any]]:
        if self._pending is not None:
            raise RuntimeError("a query inside transaction() would not see the writes queued before it")
        statement, parameters = self._translate(sql, params, prefix="p")
        return self._run(statement.sql, parameters)

    def execute(self, sql: str, params: Sequence[Any] | None = None) -> None:
        if self._pending is None:
            statement, parameters = self._translate(sql, params, prefix="p")
            self._run(statement.sql, parameters)
            return
        statement, parameters = self._translate(sql, params, prefix=f"s{len(self._pending)}_p")
        if not statement.dml:
            raise ValueError(f"BigQuery does not allow DDL inside a transaction: {' '.join(sql.split()[:3])} ...")
        self._pending.append(statement.sql)
        self._pending_params += parameters

    def _translate(
        self, sql: str, params: Sequence[Any] | None, *, prefix: str
    ) -> tuple[Statement, list[QueryParameter]]:
        statement = translate(sql, self.project, prefix=prefix)
        values = list(params or [])
        if statement.parameters != len(values):
            raise ValueError(f"{statement.parameters} placeholders, {len(values)} parameters")
        return statement, [query_parameter(f"{prefix}{i}", v) for i, v in enumerate(values)]

    def table_exists(self, name: str) -> bool:
        return self._table(name) is not None

    def tables(self) -> list[str]:
        names = []
        for dataset in LAYERS:
            try:
                listed = list(self.client.list_tables(bigquery.DatasetReference(self.project, dataset)))
            except api_exceptions.NotFound:
                continue
            except Exception as exc:
                raise_translated(exc, f"list {dataset}")
            names += [
                local_name(dataset, t.table_id)
                for t in listed
                if not (dataset == "ops" and t.table_id.startswith(LOAD_PREFIX))
            ]
        return sorted(names)

    def columns(self, name: str) -> dict[str, str]:
        table = self._table(name)
        return {} if table is None else {f.name: canonical_type(f.field_type) for f in table.schema}

    def row_count(self, name: str) -> int:
        # Table metadata: free, and exact for tables written by jobs (nothing here streams).
        table = self._table(name)
        if table is None:
            raise PlatformError(PLATFORM, 404, f"{name} does not exist", kind=FailureClass.CONFIG)
        return int(table.num_rows or 0)

    def last_loaded(self, table: str) -> datetime | None:
        found = self._table(table)
        if found is None:
            return None
        rows = self._run(f"SELECT MAX({LOADED_AT}) AS v FROM {self.sql_name(table)}{self._partition_filter(found)}")
        return rows[0]["v"] if rows else None

    def max_date(self, table: str, column: str = "date") -> date | None:
        found = self._table(table)
        if found is None:
            return None
        partitioning = found.time_partitioning
        if partitioning is not None and partitioning.field == column and partitioning.type_ == "DAY":
            # Partition metadata instead of the table (monitoring/freshness_and_volume.sql).
            dataset, name = split_name(table)
            rows = self._run(
                f"SELECT MAX(PARSE_DATE('%Y%m%d', partition_id)) AS v "
                f"FROM `{self.project}`.{dataset}.INFORMATION_SCHEMA.PARTITIONS "
                f"WHERE table_name = @table AND total_rows > 0 "
                f"AND partition_id NOT IN ('__NULL__', '__UNPARTITIONED__')",
                [bigquery.ScalarQueryParameter("table", "STRING", name)],
            )
        else:
            rows = self._run(f"SELECT MAX({column}) AS v FROM {self.sql_name(table)}{self._partition_filter(found)}")
        return rows[0]["v"] if rows else None

    def fingerprint(self, table: str) -> str | None:
        rows = self._run(
            f"SELECT TO_HEX(MD5(STRING_AGG(TO_JSON_STRING(t), '|' ORDER BY TO_JSON_STRING(t)))) AS v "
            f"FROM (SELECT * EXCEPT ({LOADED_AT}) FROM {self.sql_name(table)}) AS t"
        )
        return rows[0]["v"] if rows else None

    # -- writes --------------------------------------------------------------

    def ensure_table(self, name: str, schema: Schema) -> None:
        self._ensure(name, schema)

    def _ensure(self, name: str, schema: Schema, cluster_by: Sequence[str] = ()) -> None:
        wanted = {column: bigquery_type(kind) for column, kind in {**schema, LOADED_AT: "TIMESTAMP"}.items()}
        table = self._table(name)
        if table is not None:
            actual = {f.name: canonical_type(f.field_type) for f in table.schema}
            if actual != wanted:
                raise SchemaMismatch(f"{name}: table has {actual}, writer declares {wanted}")
            return
        new = bigquery.Table(
            self.ref(name), schema=[bigquery.SchemaField(column, kind) for column, kind in wanted.items()]
        )
        partition = PARTITION_COLUMNS.get(name, "date" if wanted.get("date") == "DATE" else None)
        if partition is not None:
            new.time_partitioning = bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.DAY, field=partition)
            # As in sql/bigquery/ddl.sql: a bronze read must say which days it wants.
            new.require_partition_filter = name.startswith("bronze_")
        if cluster_by:
            new.clustering_fields = list(cluster_by)
        with boundary(f"create {name}"):
            self.client.create_table(new, exists_ok=True)

    def _rewrite(
        self,
        table: str,
        schema: Schema,
        rows: list[Mapping[str, Any]],
        *,
        loaded_at: datetime,
        window: Window | None,
        cluster_by: Sequence[str] = (),
    ) -> None:
        self._ensure(table, schema, cluster_by)
        target = self.sql_name(table)
        where, parameters = "TRUE", []
        if window is not None:
            where = f"`{window.date_column}` BETWEEN @start AND @end"
            parameters += [query_parameter("start", window.start), query_parameter("end", window.end)]
            if window.scope is not None:
                where += f" AND `{window.scope_column}` IN UNNEST(@scope)"
                parameters.append(query_parameter("scope", list(window.scope)))
        body = [f"DELETE FROM {target} WHERE {where};"]
        checks = []
        load = self._load_name(table)
        if rows:
            self._load(
                load,
                schema,
                rows,
                write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
                create_disposition=bigquery.CreateDisposition.CREATE_IF_NEEDED,
            )
            columns = ", ".join(f"`{c}`" for c in schema)
            # One load table per target and one writer per target at a time; the count catches a
            # second writer that replaced the load table in between.
            checks.append(
                f"ASSERT (SELECT COUNT(*) FROM {self.sql_name(load)}) = @rows\n"
                "AS 'load table holds the rows of this run';"
            )
            body.append(
                f"INSERT INTO {target} ({columns}, `{LOADED_AT}`)\n"
                f"SELECT {columns}, @loaded_at FROM {self.sql_name(load)};"
            )
            parameters += [query_parameter("rows", len(rows)), query_parameter("loaded_at", loaded_at)]
        script = "\n".join([*checks, "BEGIN TRANSACTION;", *body, "COMMIT TRANSACTION;"])
        self._run(script, parameters)
        if rows:
            self._drop_quietly(load)

    def _append(self, table: str, schema: Schema, rows: list[Mapping[str, Any]], *, loaded_at: datetime) -> None:
        self._ensure(table, schema)
        if not rows:
            return
        self._load(
            table,
            {**schema, LOADED_AT: "TIMESTAMP"},
            [{**row, LOADED_AT: loaded_at} for row in rows],
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            create_disposition=bigquery.CreateDisposition.CREATE_NEVER,
        )

    def swap(self, target: str, staging: str) -> None:
        # WRITE_TRUNCATE is applied when the job completes: readers see the old table or the new one.
        config = bigquery.CopyJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            create_disposition=bigquery.CreateDisposition.CREATE_IF_NEEDED,
            labels=self._job_labels(),
        )
        with boundary(f"copy {staging} to {target}"):
            job = self.client.copy_table(self.ref(staging), self.ref(target), job_config=config, location=self.location)
            job.result(timeout=self.timeout)
        self._drop_quietly(staging)

    def create_table_as(
        self, name: str, select: str, *, partition_by: str | None = None, cluster_by: Sequence[str] = ()
    ) -> None:
        if self._pending is not None:
            raise ValueError("BigQuery does not allow DDL inside a transaction")
        statement = translate(select, self.project)
        if statement.parameters:
            raise ValueError("create_table_as takes a SELECT without parameters")
        ddl = f"CREATE OR REPLACE TABLE {self.sql_name(name)}"
        if partition_by:
            ddl += f"\nPARTITION BY {partition_by}"
        if cluster_by:
            ddl += f"\nCLUSTER BY {', '.join(cluster_by)}"
        self._run(f"{ddl}\nAS {statement.sql}")

    @contextmanager
    def transaction(self) -> Iterator[None]:
        if self._pending is not None:
            raise RuntimeError("transactions do not nest")
        self._pending, self._pending_params = [], []
        try:
            yield
            statements, parameters = self._pending, self._pending_params
        finally:
            self._pending, self._pending_params = None, []
        if statements:
            # Without an exception handler a failing statement ends the script and the open
            # transaction is rolled back.
            self._run(
                "\n".join(["BEGIN TRANSACTION;", *(f"{s};" for s in statements), "COMMIT TRANSACTION;"]), parameters
            )
