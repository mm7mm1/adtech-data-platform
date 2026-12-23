"""The deploy plan: a change redeploys exactly the units whose closure it touches."""

import pytest

from adtech.devtools.affected import UNITS, affected_units, closure, import_graph

COLLECTORS = sorted(u for u in UNITS if u.startswith("collect-"))


@pytest.mark.parametrize(
    ("changed", "expected"),
    [
        (["adtech/collectors/meta.py"], ["collect-meta"]),
        (["adtech/collectors/tiktok.py", "adtech/collectors/dv360.py"], ["collect-dv360", "collect-tiktok"]),
        (["adtech/transform/sql/gold_pacing.sql"], ["build-models"]),
        (["adtech/monitoring/health.py"], ["build-models"]),
        (["README.md", "docs/migration.md"], []),
        # Local demo tooling is imported only inside CLI commands no schedule runs.
        (["adtech/migration/reconcile.py", "adtech/scenarios.py"], []),
    ],
)
def test_a_change_reaches_only_the_units_that_import_it(changed, expected):
    assert affected_units(changed) == expected


def test_shared_code_and_the_image_reach_every_unit():
    every = sorted(UNITS)
    assert affected_units(["adtech/errors.py"]) == every
    assert affected_units(["adtech/pipeline.py"]) == every
    assert affected_units(["adtech/bigquery.py"]) == every  # every scheduled job writes through it
    assert affected_units(["pyproject.toml"]) == every


def test_the_collector_base_reaches_every_collector():
    assert set(COLLECTORS) <= set(affected_units(["adtech/collectors/base.py"]))


def test_a_unit_closure_leaves_out_the_other_units_entry_modules():
    graph = import_graph()
    meta = closure(graph, "collect-meta")
    assert "adtech.collectors.meta" in meta
    assert "adtech.collectors.tiktok" not in meta
    assert "adtech.collectors.base" in meta
