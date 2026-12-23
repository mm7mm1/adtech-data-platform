"""Builds silver and gold from plain SQL files, one file per table.

Each model is built into a staging table of its own (`_stg_<table>_<token>`),
checked, and only then published. A model that fails, comes out empty or breaks
a check leaves yesterday's table where it was, and the run goes on: the
dashboards keep showing a day-old number rather than a hole.

Two ways to publish:

- full: the staging table replaces the target. Gold and the small silver
  tables; cheap, and nothing can drift.
- incremental: only dates from `since` on are recomputed and merged into the
  target (MERGE with a windowed WHEN NOT MATCHED BY SOURCE ... DELETE, the same
  statement BigQuery runs: sql/bigquery/silver_media_daily_merge.sql). `since`
  covers the model's lookback and every bronze window a collector rewrote since
  the model was last built, read from the run log, so a backfill of an old
  month is picked up without scanning bronze by `_loaded_at`. Without a run
  log, or with `full_refresh`, the model is rebuilt whole.

A bronze source without a load today does not stop the run either. The model
is built on what the source has, and the source is named in the summary as a
WARNING; freshness monitoring raises the alert once it falls behind for real.
"""

from __future__ import annotations

import logging
import secrets
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

from adtech.context import BUILD_TIMES
from adtech.logging_setup import bound
from adtech.monitoring.runlog import BUILD_LOG, RUN_LOG, record_build
from adtech.warehouse import STAGING_PREFIX, BaseWarehouse

log = logging.getLogger(__name__)

SQL_DIR = Path(__file__).parent / "sql"
FULL_HISTORY = date(1970, 1, 1)
# A run's log row becomes readable some time after its stamp (on BigQuery it is a load job), and the
# jobs' clocks differ a little. A build that started earlier may also finish later and put back what
# it read before a run was logged; a job is stopped after 30 minutes (health.JOB_TIMEOUT), so it
# cannot be older than that. Runs stamped this long before the last build are read again: merging a
# window twice changes nothing, missing it leaves silver short for good.
LOG_LAG = timedelta(minutes=30)


@dataclass(frozen=True)
class Incremental:
    # Days always recomputed: the longest restatement window among the model's sources.
    lookback_days: int
    # The collectors whose rewritten windows widen the recomputed range.
    collectors: tuple[str, ...]


@dataclass(frozen=True)
class Model:
    name: str
    sources: tuple[str, ...]
    # (what must hold, an SQL condition matching the rows that break it)
    checks: tuple[tuple[str, str], ...] = ()
    allow_empty: bool = False
    # Columns that identify a row; checked unique before publishing, and the MERGE key.
    unique_key: tuple[str, ...] = ()
    incremental: Incremental | None = None
    # BigQuery table layout; an incremental model is partitioned by date so its MERGE prunes partitions.
    partition_by: str | None = None
    cluster_by: tuple[str, ...] = ()

    @property
    def layer(self) -> str:
        return self.name.split("_", 1)[0]


MEDIA_SOURCES = (
    "bronze_google_ads_campaign_daily",
    "bronze_meta_campaign_daily",
    "bronze_tiktok_campaign_daily",
    "bronze_dv360_io_daily",
)

MODELS: tuple[Model, ...] = (
    Model(
        "silver_fx_rates",
        ("bronze_fx_rates_daily",),
        checks=(("every day has a rate", "units_per_usd IS NULL"),),
        unique_key=("date", "currency"),
    ),
    Model("silver_media_plan", ("bronze_sheets_media_plan",), unique_key=("plan_line_id",)),
    Model(
        "silver_media_daily",
        (*MEDIA_SOURCES, "config_platform_accounts", "silver_fx_rates"),
        checks=(
            ("spend converts to USD", "cost_usd IS NULL"),
            ("every account is in the registry", "advertiser_id IS NULL"),
            ("no negative delivery", "impressions < 0 OR clicks < 0 OR cost_usd < 0"),
        ),
        unique_key=("date", "platform", "account_id", "campaign_id"),
        # FX is rewritten 7 days back, so a corrected fixing reaches a week of spend.
        incremental=Incremental(7, ("google_ads", "meta", "tiktok", "dv360", "fx_rates")),
        partition_by="date",
        cluster_by=("advertiser_id", "platform", "plan_line_id"),
    ),
    Model(
        "silver_conversions_daily",
        ("bronze_cm360_conversions_daily", "config_platform_accounts"),
        checks=(("every advertiser is in the registry", "advertiser_id IS NULL"),),
        unique_key=("date", "account_id", "campaign"),
        incremental=Incremental(7, ("cm360",)),
        partition_by="date",
        cluster_by=("advertiser_id", "account_id"),
    ),
    Model(
        "gold_plan_line_daily",
        ("silver_media_daily", "silver_conversions_daily", "silver_media_plan"),
        unique_key=("plan_line_id", "date"),
    ),
    Model(
        "gold_pacing",
        ("gold_plan_line_daily", "silver_media_plan"),
        checks=(("pacing status is known", "status IS NULL"),),
        unique_key=("plan_line_id",),
    ),
    Model("gold_unmapped_spend", ("silver_media_daily", "silver_media_plan"), allow_empty=True),
)


class ModelFailed(RuntimeError):
    pass


@dataclass
class BuildSummary:
    built: list[str] = field(default_factory=list)
    failed: dict[str, BaseException] = field(default_factory=dict)
    stale_sources: dict[str, datetime | None] = field(default_factory=dict)
    # model -> first date recomputed, for incremental builds
    since: dict[str, date] = field(default_factory=dict)
    run_id: str = ""

    @property
    def ok(self) -> bool:
        return not self.failed

    def line(self) -> str:
        text = f"built {len(self.built)} tables"
        if self.since:
            text += " (" + ", ".join(f"{m} from {d}" for m, d in sorted(self.since.items())) + ")"
        if self.stale_sources:
            stale = ", ".join(
                f"{t} - last load {ts:%Y-%m-%d}" if ts else f"{t} - never loaded"
                for t, ts in sorted(self.stale_sources.items())
            )
            text += f"; stale sources: {stale}"
        if self.failed:
            text += "; failed: " + ", ".join(f"{n}: {e}" for n, e in self.failed.items())
        return text


def render(model: Model, as_of: date, since: date = FULL_HISTORY) -> str:
    return (
        (SQL_DIR / f"{model.name}.sql")
        .read_text()
        .replace("{as_of}", f"DATE '{as_of.isoformat()}'")
        .replace("{since}", f"DATE '{since.isoformat()}'")
    )


def validate_registry(models: Sequence[Model] = MODELS) -> None:
    """Each model must come after every model it reads, since the run follows registry order."""
    seen: set[str] = set()
    for model in models:
        upstream = [s for s in model.sources if s.split("_", 1)[0] in ("silver", "gold")]
        missing = [s for s in upstream if s not in seen]
        if missing:
            raise ValueError(f"{model.name} reads {missing} before they are built")
        if model.incremental and not model.unique_key:
            raise ValueError(f"{model.name} is incremental without a unique key to merge on")
        seen.add(model.name)


def with_upstream(names: Iterable[str], models: Sequence[Model] = MODELS) -> list[Model]:
    """The requested models plus every model they read from, in registry order."""
    by_name = {m.name: m for m in models}
    unknown = sorted(set(names) - set(by_name))
    if unknown:
        raise ValueError(f"unknown models {unknown}")
    wanted, todo = set(), list(names)
    while todo:
        name = todo.pop()
        if name in wanted:
            continue
        wanted.add(name)
        todo += [s for s in by_name[name].sources if s in by_name]
    return [m for m in models if m.name in wanted]


def incremental_since(wh: BaseWarehouse, model: Model, as_of: date) -> date | None:
    """First date to recompute, or None when the model has to be rebuilt whole."""
    spec = model.incremental
    if spec is None or not wh.table_exists(model.name) or not wh.table_exists(RUN_LOG):
        return None
    if not wh.table_exists(BUILD_LOG):
        return None
    last = wh.query(
        f"SELECT _loaded_at, inputs FROM {BUILD_LOG} WHERE model = ? AND status = 'built' "
        f"ORDER BY _loaded_at DESC LIMIT 1",
        [model.name],
    )
    if not last:
        return None
    # A registry edit (an account moved to another advertiser) changes rows of any age, which no
    # collector window describes: only a full rebuild applies it.
    if last[0]["inputs"] != inputs_fingerprint(wh, model):
        return None
    last_built = last[0]["_loaded_at"]
    placeholders = ", ".join(["?"] * len(spec.collectors))
    earliest = wh.scalar(
        f"SELECT MIN(window_start) FROM {RUN_LOG} WHERE account_id IS NULL AND status IN ('succeeded', 'partial') "
        f"AND collector IN ({placeholders}) AND _loaded_at >= ?",
        [*spec.collectors, last_built - LOG_LAG],
    )
    since = as_of - timedelta(days=spec.lookback_days)
    return min(since, earliest) if earliest else since


def inputs_fingerprint(wh: BaseWarehouse, model: Model) -> str | None:
    """A hash of the model's config_* tables, which change without any collector run."""
    tables = sorted(s for s in model.sources if s.startswith("config_") and wh.table_exists(s))
    if not tables:
        return None
    return "/".join(str(wh.fingerprint(table)) for table in tables)


def merge_sql(model: Model, target: str, staging: str, columns: Sequence[str], since: date) -> str:
    """Upsert the recomputed slice and delete the target rows of that slice the rebuild no longer has."""
    window = f"t.date >= DATE '{since.isoformat()}'"
    on = " AND ".join([window, *(f"t.{k} = s.{k}" for k in model.unique_key)])
    updates = ", ".join(f"{c} = s.{c}" for c in columns if c not in model.unique_key)
    names = ", ".join(columns)
    values = ", ".join(f"s.{c}" for c in columns)
    return (
        f"MERGE INTO {target} AS t\n"
        # A staged row older than `since` cannot match (ON looks at the slice only) and would be inserted again.
        f"USING (SELECT * FROM {staging} WHERE date >= DATE '{since.isoformat()}') AS s ON {on}\n"
        f"WHEN MATCHED THEN UPDATE SET {updates}\n"
        f"WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({values})\n"
        f"WHEN NOT MATCHED BY SOURCE AND {window} THEN DELETE"
    )


def repeated_keys(wh: BaseWarehouse, model: Model, table: str, since: date | None = None) -> int:
    key = ", ".join(model.unique_key)
    where = f" WHERE date >= DATE '{since.isoformat()}'" if since else ""
    return wh.scalar(f"SELECT COUNT(*) FROM (SELECT {key} FROM {table}{where} GROUP BY ALL HAVING COUNT(*) > 1)")


def check(wh: BaseWarehouse, model: Model, staging: str) -> None:
    if not model.allow_empty and wh.row_count(staging) == 0:
        raise ModelFailed("built empty")
    if model.unique_key:
        if dupes := repeated_keys(wh, model, staging):
            raise ModelFailed(f"check 'unique ({', '.join(model.unique_key)})' fails on {dupes} keys")
    for what, condition in model.checks:
        bad = wh.scalar(f"SELECT COUNT(*) FROM {staging} WHERE {condition}")
        if bad:
            raise ModelFailed(f"check '{what}' fails on {bad} rows")


def build(
    wh: BaseWarehouse,
    as_of: date,
    *,
    only: Iterable[str] | None = None,
    models: Sequence[Model] = MODELS,
    sql: Callable[..., str] = render,
    full_refresh: bool = False,
    built_at: datetime | None = None,
    run_id: str | None = None,
) -> BuildSummary:
    validate_registry(models)
    selected = with_upstream(only, models) if only else list(models)
    # The time the build starts, not ends: a run that finishes meanwhile may be missing from what the
    # models read, and the next build finds it only by a stamp later than this one.
    built_at = built_at or datetime.combine(as_of, BUILD_TIMES[0])
    # Two builds with one stamp leave "the latest build" undefined for the watchdog and for the
    # next incremental window, so a build never takes a stamp at or before the last one.
    last_build = wh.last_loaded(BUILD_LOG)
    if last_build is not None and last_build >= built_at:
        built_at = last_build + timedelta(seconds=1)
    summary = BuildSummary(run_id=run_id or f"{built_at:%Y%m%dT%H%M}-build-{secrets.token_hex(3)}")
    for source in sorted({s for m in selected for s in m.sources if s.startswith("bronze_")}):
        last = wh.last_loaded(source)
        if last is None or last.date() < as_of:
            summary.stale_sources[source] = last

    wh.drop_abandoned_staging()
    log_rows = []
    with bound(run_id=summary.run_id):
        for model in selected:
            with wh.labelled(model=model.name):
                log_rows.append(_build_model(wh, model, as_of, summary, sql=sql, full_refresh=full_refresh))

        record_build(wh, log_rows, loaded_at=built_at)
        if summary.failed:
            log.error(summary.line())
        elif summary.stale_sources:
            log.warning(summary.line())
        else:
            log.info(summary.line())
    return summary


def _build_model(
    wh: BaseWarehouse, model: Model, as_of: date, summary: BuildSummary, *, sql: Callable[..., str], full_refresh: bool
) -> dict:
    # A name of its own: two builds may overlap (the schedule and one started by hand), and one must
    # never check, merge or drop what the other staged.
    staging = f"{STAGING_PREFIX}{model.name}_{secrets.token_hex(4)}"
    since = None if full_refresh else incremental_since(wh, model, as_of)
    try:
        wh.create_table_as(
            staging,
            sql(model, as_of, since or FULL_HISTORY),
            partition_by=model.partition_by,
            cluster_by=model.cluster_by,
        )
        check(wh, model, staging)
        rows = wh.row_count(staging)
        if since is None:
            wh.swap(model.name, staging)
        else:
            columns = list(wh.columns(staging))
            if list(wh.columns(model.name)) != columns:
                raise ModelFailed("the model's columns changed; rebuild it with full_refresh")
            # The MERGE updates every copy of a repeated key, so a doubled target would stay doubled.
            if dupes := repeated_keys(wh, model, model.name, since):
                raise ModelFailed(
                    f"the published table repeats {dupes} keys from {since}; rebuild it with full_refresh"
                )
            with wh.transaction():
                wh.execute(merge_sql(model, model.name, staging, columns, since))
            # Outside the transaction: BigQuery allows no DDL inside one.
            _drop_staging(wh, staging)
            summary.since[model.name] = since
        summary.built.append(model.name)
        return _log_row(summary.run_id, as_of, model.name, "built", rows, None, inputs_fingerprint(wh, model))
    except Exception as exc:
        _drop_staging(wh, staging)
        summary.failed[model.name] = exc
        log.error("%s failed: %s", model.name, exc, extra={"event": "model_failed", "model": model.name})
        return _log_row(summary.run_id, as_of, model.name, "failed", 0, str(exc)[:500])


def _drop_staging(wh: BaseWarehouse, staging: str) -> None:
    # A leftover goes away by itself (`create_table_as`, `drop_abandoned_staging`); a failed drop must
    # not stop the other models.
    try:
        wh.execute(f"DROP TABLE IF EXISTS {staging}")
    except Exception:
        log.warning("could not drop %s", staging, exc_info=True)


def _log_row(
    run_id: str, as_of: date, model: str, status: str, rows: int, reason: str | None, inputs: str | None = None
) -> dict:
    return {
        "run_id": run_id,
        "as_of": as_of,
        "model": model,
        "status": status,
        "rows": rows,
        "reason": reason,
        "inputs": inputs,
    }
