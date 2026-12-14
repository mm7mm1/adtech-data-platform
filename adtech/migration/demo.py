"""The migration demonstration: build the new warehouse, derive a legacy one, break both, reconcile."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, timedelta

from adtech.migration.legacy import Defect, build_legacy, inject_defects
from adtech.migration.reconcile import PairReport, Readiness, load_config, reconcile
from adtech.pipeline import simulate
from adtech.sources.synthetic import World
from adtech.warehouse import Warehouse


@dataclass
class MigrationDemo:
    start: date
    end: date
    reports: list[PairReport]
    readiness: Readiness
    defects: list[Defect] = field(default_factory=list)


def run_demo(
    wh: Warehouse, world: World, *, today: date, history_days: int = 30, compare_days: int = 14, defects: bool = True
) -> MigrationDemo:
    simulate(wh, world, today=today, days=history_days, with_incident=False)
    start, end = today - timedelta(days=compare_days), today - timedelta(days=1)
    build_legacy(wh)
    injected = inject_defects(wh, start, end) if defects else []
    pairs, criteria = load_config()
    reports, readiness = reconcile(wh, pairs, criteria, start, end)
    return MigrationDemo(start, end, reports, readiness, injected)
