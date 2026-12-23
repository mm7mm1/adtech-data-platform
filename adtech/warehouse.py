"""The warehouse interface, the bronze write contract and the DuckDB implementation.

`BaseWarehouse` is what the pipeline writes against. `Warehouse` runs it on DuckDB (local runs,
tests, demos); `adtech.bigquery.BigQueryWarehouse` runs the same operations on BigQuery, where
each write is one load or copy job, or one multi-statement transaction. Every write is
all-or-nothing: a failed run leaves the table as it was, never half-written.

SQL handed to `query`, `scalar` and `execute` is written once, in DuckDB's dialect, with `?`
placeholders and local table names (`bronze_meta_campaign_daily`); the BigQuery implementation
translates it. Anything that cannot be written portably is a method here, implemented per engine.
"""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

import duckdb

log = logging.getLogger(__name__)

Schema = Mapping[str, str]  # column -> DuckDB type
LOADED_AT = "_loaded_at"
# A model is built into a table with this prefix before it is checked and published.
STAGING_PREFIX = "_stg_"
_INSERT_CHUNK = 500


class SchemaMismatch(RuntimeError):
    """The table exists with columns the writer would drop or retype: a migration to do by hand."""


SCHEMA_MIGRATION_DOC = "docs/operations.md, 'Changing a bronze schema'"


def added_columns(table: str, actual: Mapping[str, str], wanted: Mapping[str, str]) -> list[str]:
    """The columns `wanted` adds to `actual`, in the writer's order; types already normalised by the engine.

    Adding a column is safe to apply on write: old rows read NULL, and no reader loses anything.
    Dropping or retyping one is not: a silver model or a dashboard may read it, and a narrowing
    cast can lose money. Those are refused and left to the documented migration.
    """
    dropped = [c for c in actual if c not in wanted]
    retyped = [f"{c} {actual[c]} -> {wanted[c]}" for c in wanted if c in actual and actual[c] != wanted[c]]
    if dropped or retyped:
        changes = ([f"drops {', '.join(dropped)}"] if dropped else []) + (
            [f"retypes {', '.join(retyped)}"] if retyped else []
        )
        raise SchemaMismatch(f"{table}: the writer {'; '.join(changes)}; migrate it by hand ({SCHEMA_MIGRATION_DOC})")
    return [c for c in wanted if c not in actual]


@dataclass(frozen=True)
class Window:
    """The slice a windowed rewrite replaces: dates in [start, end], and only `scope` keys if given."""

    date_column: str
    start: date
    end: date
    scope_column: str | None = None
    scope: tuple[str, ...] | None = None


class BaseWarehouse(ABC):
    path: str

    def __init__(self) -> None:
        # Attached to every BigQuery job (step, model) for cost attribution; DuckDB ignores them.
        self.labels: dict[str, str] = {}

    # -- engine primitives ---------------------------------------------------

    @abstractmethod
    def query(self, sql: str, params: Sequence[Any] | None = None) -> list[dict[str, Any]]: ...

    @abstractmethod
    def execute(self, sql: str, params: Sequence[Any] | None = None) -> None: ...

    @abstractmethod
    def table_exists(self, name: str) -> bool: ...

    @abstractmethod
    def tables(self) -> list[str]: ...

    @abstractmethod
    def columns(self, name: str) -> dict[str, str]: ...

    @abstractmethod
    def row_count(self, name: str) -> int: ...

    @abstractmethod
    def ensure_table(self, name: str, schema: Schema) -> None:
        """Create the table with `schema` plus `_loaded_at`, or bring an existing one to it.

        New columns are added as nullable; a dropped or retyped column raises `SchemaMismatch`.
        """

    @abstractmethod
    def transaction(self) -> AbstractContextManager[None]:
        """DML statements executed inside take effect together or not at all."""

    @abstractmethod
    def swap(self, target: str, staging: str) -> None:
        """Put a fully built staging table in place of `target` in one step, then drop the staging table."""

    @abstractmethod
    def create_table_as(
        self, name: str, select: str, *, partition_by: str | None = None, cluster_by: Sequence[str] = ()
    ) -> None:
        """Build `name` from a SELECT, replacing it if it exists. Partitioning is a hint DuckDB ignores."""

    @abstractmethod
    def drop_abandoned_staging(self) -> None:
        """Remove the staging tables of builds that died before their cleanup, if they do not expire by themselves."""

    @abstractmethod
    def fingerprint(self, table: str) -> str | None:
        """A hash of the table's content without `_loaded_at`; comparable only within one engine."""

    @abstractmethod
    def close(self) -> None: ...

    @abstractmethod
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
        """Delete the window (the whole table without one) and insert `rows`, in one transaction."""

    @abstractmethod
    def _append(self, table: str, schema: Schema, rows: list[Mapping[str, Any]], *, loaded_at: datetime) -> None: ...

    # -- reads ---------------------------------------------------------------

    def scalar(self, sql: str, params: Sequence[Any] | None = None) -> Any:
        rows = self.query(sql, params)
        return next(iter(rows[0].values())) if rows else None

    def last_loaded(self, table: str) -> datetime | None:
        if not self.table_exists(table):
            return None
        return self.scalar(f"SELECT MAX({LOADED_AT}) FROM {table}")

    def max_date(self, table: str, column: str = "date") -> date | None:
        """The newest value of a date column, or None for a missing or empty table."""
        if not self.table_exists(table):
            return None
        return self.scalar(f"SELECT MAX({column}) FROM {table}")

    def stale_keys(
        self, table: str, key_column: str, *, start: date, end: date, today: date, date_column: str = "date"
    ) -> set[str]:
        """Keys with rows in the window that no run of `today` has rewritten.

        Derived from the table itself, so a retry run needs no state of its own:
        whatever the morning run skipped is exactly what still carries an older
        `_loaded_at`.
        """
        if not self.table_exists(table):
            return set()
        rows = self.query(
            f"SELECT {key_column} AS k FROM {table} WHERE {date_column} BETWEEN ? AND ? "
            f"GROUP BY 1 HAVING MIN(CAST({LOADED_AT} AS DATE)) < ?",
            [start, end, today],
        )
        return {r["k"] for r in rows}

    def key_dates(
        self, table: str, key_column: str, *, start: date, end: date, date_column: str = "date"
    ) -> dict[str, set[date]]:
        """For each key, the dates in [start, end] the table holds rows for."""
        if not self.table_exists(table):
            return {}
        rows = self.query(
            f"SELECT DISTINCT {key_column} AS k, {date_column} AS d FROM {table} WHERE {date_column} BETWEEN ? AND ?",
            [start, end],
        )
        found: dict[str, set[date]] = {}
        for row in rows:
            found.setdefault(row["k"], set()).add(row["d"])
        return found

    # -- writes --------------------------------------------------------------

    def replace_window(
        self,
        table: str,
        schema: Schema,
        rows: Iterable[Mapping[str, Any]],
        *,
        start: date,
        end: date,
        loaded_at: datetime,
        scope_column: str | None = None,
        scope: Iterable[str] | None = None,
        date_column: str = "date",
    ) -> int:
        """Rewrite the [start, end] slice of `table` with `rows`, in one transaction.

        With `scope`, only the rows of those keys (accounts) are replaced: an
        account that was not refetched keeps what it had.
        """
        rows = list(rows)
        outside = [r[date_column] for r in rows if not start <= r[date_column] <= end]
        if outside:
            # A row outside the deleted slice would survive the next run's delete and double up.
            raise ValueError(f"{table}: {len(outside)} rows outside {start}..{end}, e.g. {min(outside)}")
        keys: tuple[str, ...] | None = None
        if scope is not None:
            if scope_column is None:
                raise ValueError(f"{table}: a write scope needs scope_column")
            keys = tuple(sorted(set(scope)))
            if not keys:
                raise ValueError(f"{table}: empty write scope")
            strays = {r[scope_column] for r in rows} - set(keys)
            if strays:
                raise ValueError(f"{table}: rows of {sorted(strays)} are outside the write scope")
        _check_rows(table, schema, rows)
        window = Window(date_column, start, end, scope_column if keys is not None else None, keys)
        self._rewrite(
            table,
            schema,
            rows,
            loaded_at=loaded_at,
            window=window,
            cluster_by=(scope_column,) if scope_column else (),
        )
        return len(rows)

    def replace_table(
        self, table: str, schema: Schema, rows: Iterable[Mapping[str, Any]], *, loaded_at: datetime
    ) -> int:
        """Swap the whole content of a snapshot table (a config registry, the media plan)."""
        rows = list(rows)
        _check_rows(table, schema, rows)
        self._rewrite(table, schema, rows, loaded_at=loaded_at, window=None)
        return len(rows)

    def append(self, table: str, schema: Schema, rows: Iterable[Mapping[str, Any]], *, loaded_at: datetime) -> int:
        """Add rows to a log table (the run log); nothing is replaced."""
        rows = list(rows)
        _check_rows(table, schema, rows)
        self._append(table, schema, rows, loaded_at=loaded_at)
        return len(rows)

    @contextmanager
    def labelled(self, **labels: str) -> Iterator[None]:
        """Label the jobs run inside, e.g. `model=silver_media_daily`, on top of the labels already set."""
        previous = self.labels
        self.labels = {**previous, **labels}
        try:
            yield
        finally:
            self.labels = previous


def _check_rows(table: str, schema: Schema, rows: Iterable[Mapping[str, Any]]) -> None:
    for row in rows:
        missing = [c for c in schema if c not in row]
        if missing:
            raise ValueError(f"{table}: row without {missing}: {dict(row)}")


def _duckdb_type(kind: str) -> str:
    return kind.upper().replace(" ", "")


class Warehouse(BaseWarehouse):
    """DuckDB: a file or memory database. Runs the whole pipeline locally."""

    def __init__(self, path: str = ":memory:"):
        super().__init__()
        self.path = path
        self.con = duckdb.connect(path)

    def close(self) -> None:
        self.con.close()

    # -- reads ---------------------------------------------------------------

    def query(self, sql: str, params: Sequence[Any] | None = None) -> list[dict[str, Any]]:
        cursor = self.con.execute(sql, params or [])
        columns = [d[0] for d in cursor.description]
        return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]

    def scalar(self, sql: str, params: Sequence[Any] | None = None) -> Any:
        row = self.con.execute(sql, params or []).fetchone()
        return row[0] if row else None

    def execute(self, sql: str, params: Sequence[Any] | None = None) -> None:
        self.con.execute(sql, params or [])

    def table_exists(self, name: str) -> bool:
        return bool(
            self.scalar(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'main' AND table_name = ?",
                [name],
            )
        )

    def tables(self) -> list[str]:
        rows = self.con.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main' ORDER BY 1"
        ).fetchall()
        return [r[0] for r in rows]

    def columns(self, name: str) -> dict[str, str]:
        rows = self.con.execute(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_schema = 'main' AND table_name = ? ORDER BY ordinal_position",
            [name],
        ).fetchall()
        return dict(rows)

    def row_count(self, name: str) -> int:
        return self.scalar(f"SELECT COUNT(*) FROM {name}")

    def fingerprint(self, table: str) -> str | None:
        return self.scalar(
            f"SELECT md5(string_agg(CAST(t AS VARCHAR), '|' ORDER BY CAST(t AS VARCHAR))) "
            f"FROM (SELECT * EXCLUDE ({LOADED_AT}) FROM {table}) AS t"
        )

    # -- writes --------------------------------------------------------------

    def ensure_table(self, name: str, schema: Schema) -> None:
        wanted = {**schema, LOADED_AT: "TIMESTAMP"}
        if not self.table_exists(name):
            columns = ", ".join(f"{column} {kind}" for column, kind in wanted.items())
            self.execute(f"CREATE TABLE {name} ({columns})")
            return
        actual = {c: _duckdb_type(t) for c, t in self.columns(name).items()}
        added = added_columns(name, actual, {c: _duckdb_type(t) for c, t in wanted.items()})
        for column in added:
            self.execute(f"ALTER TABLE {name} ADD COLUMN {column} {wanted[column]}")
        if added:
            log.warning("%s: added nullable columns %s", name, ", ".join(added), extra={"event": "schema_evolved"})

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
        where = "TRUE"
        params: list[Any] = []
        if window is not None:
            where = f"{window.date_column} BETWEEN ? AND ?"
            params = [window.start, window.end]
            if window.scope is not None:
                where += f" AND {window.scope_column} IN ({', '.join(['?'] * len(window.scope))})"
                params += list(window.scope)
        self.ensure_table(table, schema)
        with self.transaction():
            self.execute(f"DELETE FROM {table} WHERE {where}", params)
            self._insert(table, schema, rows, loaded_at)

    def _append(self, table: str, schema: Schema, rows: list[Mapping[str, Any]], *, loaded_at: datetime) -> None:
        self.ensure_table(table, schema)
        with self.transaction():
            self._insert(table, schema, rows, loaded_at)

    def swap(self, target: str, staging: str) -> None:
        with self.transaction():
            self.execute(f"CREATE OR REPLACE TABLE {target} AS SELECT * FROM {staging}")
            self.execute(f"DROP TABLE {staging}")

    def create_table_as(
        self, name: str, select: str, *, partition_by: str | None = None, cluster_by: Sequence[str] = ()
    ) -> None:
        self.execute(f"CREATE OR REPLACE TABLE {name} AS\n{select}")

    def drop_abandoned_staging(self) -> None:
        # One process writes a DuckDB file, so a staging table found when a build starts has no owner left.
        for table in self.tables():
            if table.startswith(STAGING_PREFIX):
                self.execute(f"DROP TABLE {table}")

    @contextmanager
    def transaction(self) -> Iterator[None]:
        self.con.begin()
        try:
            yield
        except BaseException:
            self.con.rollback()
            raise
        else:
            self.con.commit()

    def _insert(self, table: str, schema: Schema, rows: list[Mapping[str, Any]], loaded_at: datetime) -> None:
        columns = [*schema, LOADED_AT]
        placeholder = "(" + ", ".join(["?"] * len(columns)) + ")"
        for offset in range(0, len(rows), _INSERT_CHUNK):
            chunk = rows[offset : offset + _INSERT_CHUNK]
            params: list[Any] = []
            for row in chunk:
                params.extend(row[c] for c in schema)
                params.append(loaded_at)
            values = ", ".join([placeholder] * len(chunk))
            self.execute(f"INSERT INTO {table} ({', '.join(columns)}) VALUES {values}", params)
