"""Builds silver and gold from plain SQL files, one file per table.

Each model is built into `_stg_<table>`, checked, and only then put in place of
the table in one step. A model that fails, comes out empty or breaks a check
leaves yesterday's table where it was, and the run goes on: the dashboards
keep showing a day-old number rather than a hole.

A bronze source without a load today does not stop the run either. The model
is built on what the source has, and the source is named in the summary as a
WARNING; freshness monitoring raises the alert once it falls behind for real.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path

from adtech.warehouse import Warehouse

log = logging.getLogger(__name__)

SQL_DIR = Path(__file__).parent / "sql"


@dataclass(frozen=True)
class Model:
    name: str
    sources: tuple[str, ...]
    # (what must hold, an SQL condition matching the rows that break it)
    checks: tuple[tuple[str, str], ...] = ()
    allow_empty: bool = False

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
    Model("silver_fx_rates", ("bronze_fx_rates_daily",), checks=(("every day has a rate", "units_per_usd IS NULL"),)),
    Model("silver_media_plan", ("bronze_sheets_media_plan",)),
    Model(
        "silver_media_daily",
        (*MEDIA_SOURCES, "config_platform_accounts", "silver_fx_rates"),
        checks=(
            ("spend converts to USD", "cost_usd IS NULL"),
            ("every account is in the registry", "advertiser_id IS NULL"),
        ),
    ),
    Model("silver_conversions_daily", ("bronze_cm360_conversions_daily", "config_platform_accounts")),
    Model("gold_plan_line_daily", ("silver_media_daily", "silver_conversions_daily", "silver_media_plan")),
    Model(
        "gold_pacing",
        ("gold_plan_line_daily", "silver_media_plan"),
        checks=(("pacing status is known", "status IS NULL"),),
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

    @property
    def ok(self) -> bool:
        return not self.failed

    def line(self) -> str:
        text = f"built {len(self.built)} tables"
        if self.stale_sources:
            stale = ", ".join(
                f"{t} - last load {ts:%Y-%m-%d}" if ts else f"{t} - never loaded"
                for t, ts in sorted(self.stale_sources.items())
            )
            text += f"; stale sources: {stale}"
        if self.failed:
            text += "; failed: " + ", ".join(f"{n}: {e}" for n, e in self.failed.items())
        return text


def render(model: Model, as_of: date) -> str:
    return (SQL_DIR / f"{model.name}.sql").read_text().replace("{as_of}", f"DATE '{as_of.isoformat()}'")


def validate_registry(models: Sequence[Model] = MODELS) -> None:
    """Each model must come after every model it reads, since the run follows registry order."""
    seen: set[str] = set()
    for model in models:
        upstream = [s for s in model.sources if s.split("_", 1)[0] in ("silver", "gold")]
        missing = [s for s in upstream if s not in seen]
        if missing:
            raise ValueError(f"{model.name} reads {missing} before they are built")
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


def build(
    wh: Warehouse,
    as_of: date,
    *,
    only: Iterable[str] | None = None,
    models: Sequence[Model] = MODELS,
    sql: Callable[[Model, date], str] = render,
) -> BuildSummary:
    validate_registry(models)
    selected = with_upstream(only, models) if only else list(models)
    summary = BuildSummary()
    for source in sorted({s for m in selected for s in m.sources if s.startswith("bronze_")}):
        last = wh.last_loaded(source)
        if last is None or last.date() < as_of:
            summary.stale_sources[source] = last

    for model in selected:
        staging = f"_stg_{model.name}"
        try:
            wh.execute(f"CREATE OR REPLACE TABLE {staging} AS\n{sql(model, as_of)}")
            if not model.allow_empty and wh.row_count(staging) == 0:
                raise ModelFailed("built empty")
            for what, condition in model.checks:
                bad = wh.scalar(f"SELECT COUNT(*) FROM {staging} WHERE {condition}")
                if bad:
                    raise ModelFailed(f"check '{what}' fails on {bad} rows")
            wh.swap(model.name, staging)
            summary.built.append(model.name)
        except Exception as exc:
            wh.execute(f"DROP TABLE IF EXISTS {staging}")
            summary.failed[model.name] = exc

    if summary.failed:
        log.error(summary.line())
    elif summary.stale_sources:
        log.warning(summary.line())
    else:
        log.info(summary.line())
    return summary
