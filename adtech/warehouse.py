"""The warehouse and the bronze write contract.

DuckDB runs the whole pipeline locally; production ran the same operations on
BigQuery, where each method below is one statement or one multi-statement
transaction. Every write is all-or-nothing: a failed run leaves the table as
it was, never half-written.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping, Sequence
from contextlib import contextmanager
from datetime import date, datetime
from typing import Any

import duckdb

log = logging.getLogger(__name__)

Schema = Mapping[str, str]  # column -> DuckDB type
LOADED_AT = "_loaded_at"
_INSERT_CHUNK = 500


class SchemaMismatch(RuntimeError):
    """The table exists with other columns than the writer declares."""


class Warehouse:
    def __init__(self, path: str = ":memory:"):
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

    def last_loaded(self, table: str) -> datetime | None:
        if not self.table_exists(table):
            return None
        return self.scalar(f"SELECT MAX({LOADED_AT}) FROM {table}")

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
        rows = self.con.execute(
            f"SELECT {key_column} FROM {table} WHERE {date_column} BETWEEN ? AND ? "
            f"GROUP BY 1 HAVING MIN(CAST({LOADED_AT} AS DATE)) < ?",
            [start, end, today],
        ).fetchall()
        return {r[0] for r in rows}

    def key_dates(
        self, table: str, key_column: str, *, start: date, end: date, date_column: str = "date"
    ) -> dict[str, set[date]]:
        """For each key, the dates in [start, end] the table holds rows for."""
        if not self.table_exists(table):
            return {}
        rows = self.con.execute(
            f"SELECT DISTINCT {key_column}, {date_column} FROM {table} WHERE {date_column} BETWEEN ? AND ?",
            [start, end],
        ).fetchall()
        found: dict[str, set[date]] = {}
        for key, day in rows:
            found.setdefault(key, set()).add(day)
        return found

    # -- writes --------------------------------------------------------------

    def ensure_table(self, name: str, schema: Schema) -> None:
        wanted = {**schema, LOADED_AT: "TIMESTAMP"}
        if not self.table_exists(name):
            columns = ", ".join(f"{column} {kind}" for column, kind in wanted.items())
            self.execute(f"CREATE TABLE {name} ({columns})")
            return
        actual = self.columns(name)
        if {c: t.upper() for c, t in actual.items()} != {c: t.upper() for c, t in wanted.items()}:
            # An explicit schema is the contract silver reads against; a drifted
            # table is a migration to do by hand, not something to append to.
            raise SchemaMismatch(f"{name}: table has {actual}, writer declares {wanted}")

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
        where = f"{date_column} BETWEEN ? AND ?"
        params: list[object] = [start, end]
        if scope is not None:
            if scope_column is None:
                raise ValueError(f"{table}: a write scope needs scope_column")
            scope = sorted(set(scope))
            if not scope:
                raise ValueError(f"{table}: empty write scope")
            strays = {r[scope_column] for r in rows} - set(scope)
            if strays:
                raise ValueError(f"{table}: rows of {sorted(strays)} are outside the write scope")
            where += f" AND {scope_column} IN ({', '.join(['?'] * len(scope))})"
            params += scope
        self.ensure_table(table, schema)
        with self.transaction():
            self.execute(f"DELETE FROM {table} WHERE {where}", params)
            self._insert(table, schema, rows, loaded_at)
        return len(rows)

    def replace_table(
        self, table: str, schema: Schema, rows: Iterable[Mapping[str, Any]], *, loaded_at: datetime
    ) -> int:
        """Swap the whole content of a snapshot table (a config registry, the media plan)."""
        rows = list(rows)
        self.ensure_table(table, schema)
        with self.transaction():
            self.execute(f"DELETE FROM {table}")
            self._insert(table, schema, rows, loaded_at)
        return len(rows)

    def append(self, table: str, schema: Schema, rows: Iterable[Mapping[str, Any]], *, loaded_at: datetime) -> int:
        """Add rows to a log table (the run log); nothing is replaced."""
        rows = list(rows)
        self.ensure_table(table, schema)
        with self.transaction():
            self._insert(table, schema, rows, loaded_at)
        return len(rows)

    def swap(self, target: str, staging: str) -> None:
        """Put a fully built staging table in place of `target` in one step."""
        with self.transaction():
            self.execute(f"CREATE OR REPLACE TABLE {target} AS SELECT * FROM {staging}")
            self.execute(f"DROP TABLE {staging}")

    @contextmanager
    def transaction(self):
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
                missing = [c for c in schema if c not in row]
                if missing:
                    raise ValueError(f"{table}: row without {missing}: {dict(row)}")
                params.extend(row[c] for c in schema)
                params.append(loaded_at)
            values = ", ".join([placeholder] * len(chunk))
            self.execute(f"INSERT INTO {table} ({', '.join(columns)}) VALUES {values}", params)
