"""Table-by-table reconciliation of a legacy warehouse against its replacement.

For each pair, over a date range, it compares:

- row counts, in total and per date;
- duplicate keys on either side (an append-only loader that ran twice);
- keys missing from the new table, and keys only the new table has;
- every measure per key, with an absolute and a relative tolerance, so float
  noise in a legacy column does not hide a real difference or raise a false one;
- every measure's daily total, the number a dashboard shows.

All of it runs as SQL in the warehouse, so only counts and a few example keys
come back: the same queries work across two BigQuery projects
(sql/bigquery/reconcile_pair.sql) on tables of any size.
"""

from __future__ import annotations

import tomllib
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

from adtech.warehouse import LOADED_AT, Warehouse

PAIRS_FILE = Path(__file__).with_name("pairs.toml")
PASS, WARN, FAIL = "PASS", "WARN", "FAIL"
EXAMPLES = 5


@dataclass(frozen=True)
class Measure:
    column: str
    abs_tolerance: float = 0.0
    rel_tolerance: float = 0.0


@dataclass(frozen=True)
class TablePair:
    name: str
    legacy: str
    target: str
    keys: tuple[str, ...]
    columns: Mapping[str, str]  # new column -> legacy SQL expression
    measures: tuple[Measure, ...]
    critical: bool = True
    date_column: str = "date"

    def __post_init__(self) -> None:
        needed = {*self.keys, *(m.column for m in self.measures), self.date_column}
        missing = sorted(needed - set(self.columns))
        if missing:
            raise ValueError(f"pair {self.name}: no column mapping for {missing}")
        if unused := sorted(set(self.columns) - needed):
            raise ValueError(f"pair {self.name}: {unused} are mapped but neither a key nor a measure")


@dataclass(frozen=True)
class CutoverCriteria:
    min_dates: int = 7
    max_daily_drift_pct: float = 0.1


def load_config(path: Path = PAIRS_FILE) -> tuple[list[TablePair], CutoverCriteria]:
    raw = tomllib.loads(path.read_text())
    pairs = [
        TablePair(
            name=p["name"],
            legacy=p["legacy"],
            target=p["target"],
            keys=tuple(p["keys"]),
            columns=dict(p["columns"]),
            measures=tuple(Measure(**m) for m in p.get("measures", [])),
            critical=p.get("critical", True),
            date_column=p.get("date_column", "date"),
        )
        for p in raw["pair"]
    ]
    names = [p.name for p in pairs]
    if len(names) != len(set(names)):
        raise ValueError("pair names repeat")
    return pairs, CutoverCriteria(**raw.get("cutover", {}))


@dataclass
class PairReport:
    name: str
    critical: bool
    start: date
    end: date
    legacy_rows: int = 0
    target_rows: int = 0
    dates_compared: int = 0
    dates_with_count_mismatch: int = 0
    duplicate_keys_legacy: int = 0
    duplicate_keys_target: int = 0
    missing_in_target: int = 0
    extra_in_target: int = 0
    mismatched: dict[str, int] = field(default_factory=dict)
    within_tolerance: dict[str, int] = field(default_factory=dict)
    # (date, measure, legacy total, new total, drift %) for the days over the limit
    daily_drift: list[tuple[str, str, float, float, float]] = field(default_factory=list)
    examples: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    # Columns of the new table outside the mapping: a PASS says nothing about them.
    not_compared: list[str] = field(default_factory=list)

    @property
    def problems(self) -> list[str]:
        found = []
        if self.duplicate_keys_legacy:
            found.append(f"{self.duplicate_keys_legacy} duplicate keys in legacy")
        if self.duplicate_keys_target:
            found.append(f"{self.duplicate_keys_target} duplicate keys in the new table")
        if self.missing_in_target:
            found.append(f"{self.missing_in_target} keys missing from the new table")
        if self.extra_in_target:
            found.append(f"{self.extra_in_target} keys only in the new table")
        for measure, count in sorted(self.mismatched.items()):
            if count:
                found.append(f"{count} keys differ in {measure} beyond tolerance")
        if self.daily_drift:
            days = sorted({d for d, *_ in self.daily_drift})
            found.append(f"daily totals drift on {len(days)} dates ({days[0]}..{days[-1]})")
        return found

    @property
    def status(self) -> str:
        if not self.problems:
            return PASS
        return FAIL if self.critical else WARN

    def to_dict(self) -> dict[str, Any]:
        out = asdict(self)
        out.update(status=self.status, problems=self.problems, start=str(self.start), end=str(self.end))
        return out


def _sides(pair: TablePair, start: date, end: date) -> str:
    """CTEs `l` and `t`: both sides in the new table's column names, limited to the date range."""
    legacy_cols = ", ".join(f"{expr} AS {col}" for col, expr in pair.columns.items())
    target_cols = ", ".join(pair.columns)
    between = f"{pair.date_column} BETWEEN DATE '{start}' AND DATE '{end}'"
    return (
        f"l AS (SELECT * FROM (SELECT {legacy_cols} FROM {pair.legacy}) WHERE {between}),\n"
        f"t AS (SELECT {target_cols} FROM {pair.target} WHERE {between})"
    )


def _compared(pair: TablePair, start: date, end: date) -> str:
    """One row per key from either side, with each side's row count and measure sums."""
    keys = ", ".join(pair.keys)
    sums_l = ", ".join(f"SUM({m.column}) AS {m.column}" for m in pair.measures)
    measures = ", ".join(f"lk.{m.column} AS l_{m.column}, tk.{m.column} AS t_{m.column}" for m in pair.measures)
    flags = []
    for m in pair.measures:
        diff = f"ABS(CAST(lk.{m.column} AS DOUBLE) - CAST(tk.{m.column} AS DOUBLE))"
        limit = f"GREATEST({m.abs_tolerance}, {m.rel_tolerance} * ABS(CAST(lk.{m.column} AS DOUBLE)))"
        both = "lk.n IS NOT NULL AND tk.n IS NOT NULL"
        # A value on one side and NULL on the other is a difference; the arithmetic alone would
        # yield NULL and let the key pass.
        one_null = f"((lk.{m.column} IS NULL) <> (tk.{m.column} IS NULL))"
        flags.append(f"({both} AND ({one_null} OR {diff} > {limit})) AS bad_{m.column}")
        flags.append(f"({both} AND {diff} > 0 AND {diff} <= {limit}) AS near_{m.column}")
    return (
        f"WITH {_sides(pair, start, end)},\n"
        f"lk AS (SELECT {keys}, COUNT(*) AS n{', ' + sums_l if sums_l else ''} FROM l GROUP BY {keys}),\n"
        f"tk AS (SELECT {keys}, COUNT(*) AS n{', ' + sums_l if sums_l else ''} FROM t GROUP BY {keys})\n"
        f"SELECT {keys}, lk.n AS l_n, tk.n AS t_n{', ' + measures if measures else ''},\n"
        f"    lk.n IS NULL AS extra, tk.n IS NULL AS missing{', ' + ', '.join(flags) if flags else ''}\n"
        f"FROM lk FULL OUTER JOIN tk USING ({keys})"
    )


def reconcile_pair(wh: Warehouse, pair: TablePair, start: date, end: date, *, max_daily_drift_pct: float) -> PairReport:
    report = PairReport(pair.name, pair.critical, start, end)
    report.not_compared = [c for c in wh.columns(pair.target) if c not in pair.columns and c != LOADED_AT]
    sides = _sides(pair, start, end)
    d = pair.date_column

    counts = wh.query(
        f"WITH {sides}, lc AS (SELECT {d}, COUNT(*) AS n FROM l GROUP BY 1), "
        f"tc AS (SELECT {d}, COUNT(*) AS n FROM t GROUP BY 1) "
        f"SELECT {d} AS day, COALESCE(lc.n, 0) AS l_n, COALESCE(tc.n, 0) AS t_n "
        f"FROM lc FULL OUTER JOIN tc USING ({d}) ORDER BY 1"
    )
    report.legacy_rows = sum(r["l_n"] for r in counts)
    report.target_rows = sum(r["t_n"] for r in counts)
    report.dates_compared = len(counts)
    report.dates_with_count_mismatch = sum(1 for r in counts if r["l_n"] != r["t_n"])

    keys = ", ".join(pair.keys)
    for side, attr in (("l", "duplicate_keys_legacy"), ("t", "duplicate_keys_target")):
        dupes = wh.query(
            f"WITH {sides} SELECT {keys}, COUNT(*) AS copies FROM {side} GROUP BY {keys} HAVING COUNT(*) > 1 "
            f"ORDER BY ALL"
        )
        setattr(report, attr, len(dupes))
        if dupes:
            report.examples[attr] = _jsonable(dupes[:EXAMPLES])

    view = f"_recon_{pair.name}"
    wh.execute(f"CREATE OR REPLACE TEMP VIEW {view} AS {_compared(pair, start, end)}")
    try:
        aggregates = [
            "COUNT(*) FILTER (WHERE missing) AS missing",
            "COUNT(*) FILTER (WHERE extra) AS extra",
            *(f"COUNT(*) FILTER (WHERE bad_{m.column}) AS bad_{m.column}" for m in pair.measures),
            *(f"COUNT(*) FILTER (WHERE near_{m.column}) AS near_{m.column}" for m in pair.measures),
        ]
        totals = wh.query(f"SELECT {', '.join(aggregates)} FROM {view}")[0]
        report.missing_in_target, report.extra_in_target = totals["missing"], totals["extra"]
        report.mismatched = {m.column: totals[f"bad_{m.column}"] for m in pair.measures}
        report.within_tolerance = {m.column: totals[f"near_{m.column}"] for m in pair.measures}
        for kind, condition in (
            ("missing_in_target", "missing"),
            ("extra_in_target", "extra"),
            *((f"mismatched_{m.column}", f"bad_{m.column}") for m in pair.measures),
        ):
            rows = wh.query(
                f"SELECT * EXCLUDE (missing, extra) FROM {view} WHERE {condition} ORDER BY ALL LIMIT {EXAMPLES}"
            )
            if rows:
                report.examples[kind] = _jsonable(
                    [{k: v for k, v in r.items() if not k.startswith(("bad_", "near_"))} for r in rows]
                )

        for m in pair.measures:
            daily = wh.query(
                f"SELECT {d} AS day, SUM(COALESCE(l_{m.column}, 0)) AS l, SUM(COALESCE(t_{m.column}, 0)) AS t "
                f"FROM {view} GROUP BY 1 ORDER BY 1"
            )
            for row in daily:
                legacy, new = float(row["l"]), float(row["t"])
                drift = abs(new - legacy) / abs(legacy) * 100 if legacy else (100.0 if new else 0.0)
                if drift > max_daily_drift_pct:
                    report.daily_drift.append((str(row["day"]), m.column, legacy, new, round(drift, 4)))
    finally:
        wh.execute(f"DROP VIEW IF EXISTS {view}")
    return report


@dataclass
class Readiness:
    ready: bool
    blockers: list[str]
    warnings: list[str]


def cutover_readiness(reports: Sequence[PairReport], criteria: CutoverCriteria) -> Readiness:
    """Explicit criteria: every critical pair passes, over enough dates; the rest only warns."""
    blockers, warnings = [], []
    for r in reports:
        if r.critical and r.dates_compared < criteria.min_dates:
            blockers.append(f"{r.name}: {r.dates_compared} dates compared, {criteria.min_dates} required")
        if r.status == FAIL:
            blockers += [f"{r.name}: {p}" for p in r.problems]
        elif r.status == WARN:
            warnings += [f"{r.name} (non-critical): {p}" for p in r.problems]
        if r.not_compared:
            warnings.append(f"{r.name}: not compared: {', '.join(r.not_compared)}")
    return Readiness(not blockers, blockers, warnings)


def reconcile(
    wh: Warehouse, pairs: Sequence[TablePair], criteria: CutoverCriteria, start: date, end: date
) -> tuple[list[PairReport], Readiness]:
    reports = [reconcile_pair(wh, p, start, end, max_daily_drift_pct=criteria.max_daily_drift_pct) for p in pairs]
    return reports, cutover_readiness(reports, criteria)


def _jsonable(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [
        {k: (v if isinstance(v, (int, float, str, bool)) or v is None else str(v)) for k, v in r.items()} for r in rows
    ]
