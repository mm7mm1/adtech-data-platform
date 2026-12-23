"""Which deployable units a change reaches: the deploy plan of a pull request.

Production deployed one unit per source and redeployed only the units whose
code, or code they import, changed. This reconstructs that rule on this
package: it builds the import graph of `adtech` from the source (nothing is
imported or executed), and a unit is affected when its closure contains a
changed file. A unit's closure is what its entry module and the shared run
path (CLI, pipeline) import, minus the other units' entry modules: the CLI
loads every collector, but a change to Meta's parser does not redeploy TikTok.

    python -m adtech.devtools.affected $(git diff --name-only origin/main...HEAD)

CI prints the plan; nothing is deployed from this repository.
"""

from __future__ import annotations

import ast
import sys
from collections.abc import Iterable, Iterator
from pathlib import Path

PACKAGE = Path(__file__).resolve().parent.parent
ROOT = PACKAGE.parent

# Deployable unit (a Cloud Run job in infra/terraform) -> its entry modules. Collectors run
# `adtech collect --only <name>`; the build job also runs the watchdog (`adtech health`).
UNITS = {
    "collect-google-ads": ("adtech.collectors.google_ads",),
    "collect-meta": ("adtech.collectors.meta",),
    "collect-tiktok": ("adtech.collectors.tiktok",),
    "collect-dv360": ("adtech.collectors.dv360",),
    "collect-cm360": ("adtech.collectors.cm360",),
    "collect-fx-rates": ("adtech.collectors.fx",),
    "collect-media-plan": ("adtech.collectors.media_plan",),
    "build-models": ("adtech.transform.runner", "adtech.monitoring.health"),
}
# The CLI imports the BigQuery adapter inside a function (its client library is an optional
# dependency), but every scheduled job runs on it.
SHARED_ENTRY = ("adtech.cli", "adtech.pipeline", "adtech.bigquery")
# Files outside Python that ship with a unit.
DATA_FILES = {"adtech/transform/sql/": "adtech.transform.runner"}
# A change here rebuilds the image every unit runs from.
IMAGE_FILES = {"pyproject.toml", "Dockerfile"}


def module_name(path: Path) -> str:
    parts = path.relative_to(ROOT).with_suffix("").parts
    return ".".join(parts[:-1] if parts[-1] == "__init__" else parts)


def _module_level(nodes: list[ast.stmt]) -> Iterator[ast.stmt]:
    # Imports inside functions are local demo commands (scenarios, migration demo); a scheduled
    # unit never calls them, so they are not part of its closure. One that it does call has to be
    # listed in SHARED_ENTRY.
    for node in nodes:
        yield node
        if isinstance(node, ast.If | ast.Try):
            for block in (node.body, node.orelse, *(h.body for h in getattr(node, "handlers", []))):
                yield from _module_level(block)


def import_graph() -> dict[str, set[str]]:
    """module -> the adtech modules it imports at module level."""
    graph: dict[str, set[str]] = {}
    for path in PACKAGE.rglob("*.py"):
        deps: set[str] = set()
        for node in _module_level(ast.parse(path.read_text()).body):
            if isinstance(node, ast.Import):
                deps |= {a.name for a in node.names}
            elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
                deps.add(node.module)
                deps |= {f"{node.module}.{a.name}" for a in node.names}
        graph[module_name(path)] = deps
    return {m: {d for d in deps if d in graph} for m, deps in graph.items()}


def closure(graph: dict[str, set[str]], unit: str) -> set[str]:
    others = {entry for name, entries in UNITS.items() if name != unit for entry in entries}
    pruned = {m: deps - others for m, deps in graph.items() if m not in others}
    seen: set[str] = set()
    todo = [*UNITS[unit], *SHARED_ENTRY]
    while todo:
        module = todo.pop()
        if module in seen or module not in pruned:
            continue
        seen.add(module)
        todo += pruned[module]
        # Importing a module runs its package's __init__ first.
        if "." in module:
            todo.append(module.rsplit(".", 1)[0])
    return seen


def affected_units(changed: Iterable[str]) -> list[str]:
    modules: set[str] = set()
    for raw in changed:
        path = raw.replace("\\", "/")
        if path in IMAGE_FILES:
            return sorted(UNITS)
        modules |= {module for prefix, module in DATA_FILES.items() if path.startswith(prefix)}
        if path.startswith("adtech/") and path.endswith(".py"):
            modules.add(module_name(ROOT / path))
    if not modules:
        return []
    graph = import_graph()
    return sorted(unit for unit in UNITS if modules & closure(graph, unit))


if __name__ == "__main__":
    units = affected_units(sys.argv[1:])
    print("\n".join(units) if units else "no deployable unit is affected")
