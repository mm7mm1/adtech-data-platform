"""Command line: replay a month of the pipeline, or run one step of it.

adtech demo                       # three months of scheduled runs, an incident on the last morning
adtech collect --mode retry       # one step against an existing warehouse
adtech build --tables gold_pacing
adtech freshness
adtech report
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from collections import Counter
from datetime import date
from pathlib import Path
from typing import Any

from adtech.collectors import build_collectors
from adtech.context import NORMAL, RETRY, RunContext
from adtech.logging_setup import setup_logging
from adtech.monitoring.freshness import lagging_tables
from adtech.pipeline import collect, ensure_registry, no_sleep, simulate
from adtech.sources.fake_apis import Platforms
from adtech.sources.synthetic import World
from adtech.transform.runner import build
from adtech.warehouse import Warehouse

# The synthetic world runs September to December 2026; this day is mid-flight for most lines.
DEMO_TODAY = date(2026, 12, 1)


def _table(rows: list[dict[str, Any]], columns: list[tuple[str, str, str]]) -> str:
    """Plain-text table; columns are (key, title, format spec)."""
    cells = [[format(row[key], spec) if row[key] is not None else "-" for key, _, spec in columns] for row in rows]
    widths = [max([len(title)] + [len(r[i]) for r in cells]) for i, (_, title, _) in enumerate(columns)]
    numeric = [spec not in ("", "s") for _, _, spec in columns]

    def fmt(values):
        return "  ".join(v.rjust(w) if n else v.ljust(w) for v, w, n in zip(values, widths, numeric, strict=True))

    return "\n".join([fmt([t for _, t, _ in columns]), fmt(["-" * w for w in widths]), *map(fmt, cells)])


def print_report(wh: Warehouse, today: date, out=None) -> None:
    out = out or sys.stdout
    layers: Counter = Counter()
    row_counts: Counter = Counter()
    for table in wh.tables():
        if table.startswith("_stg_"):
            continue
        layer = table.split("_", 1)[0]
        layers[layer] += 1
        row_counts[layer] += wh.row_count(table)
    print(f"\nWarehouse {wh.path}, as of {today}\n", file=out)
    print(
        _table(
            [
                {"layer": layer, "tables": layers[layer], "rows": row_counts[layer]}
                for layer in ("config", "bronze", "silver", "gold")
                if layer in layers
            ],
            [("layer", "layer", ""), ("tables", "tables", "d"), ("rows", "rows", ",d")],
        ),
        file=out,
    )

    if wh.table_exists("gold_pacing"):
        pacing = wh.query(
            "SELECT plan_line_id, advertiser_name, platform, objective, budget_usd, spent_usd, "
            "expected_spend_usd, pacing_index, cpa_usd, status FROM gold_pacing "
            "WHERE status IN ('under', 'on track', 'over') ORDER BY advertiser_name, plan_line_id"
        )
        print(f"\nPacing of the {len(pacing)} lines in flight\n", file=out)
        print(
            _table(
                pacing,
                [
                    ("plan_line_id", "line", ""),
                    ("advertiser_name", "advertiser", ""),
                    ("platform", "platform", ""),
                    ("objective", "objective", ""),
                    ("budget_usd", "budget $", ",.0f"),
                    ("spent_usd", "spent $", ",.0f"),
                    ("expected_spend_usd", "expected $", ",.0f"),
                    ("pacing_index", "index", ".2f"),
                    ("cpa_usd", "CPA $", ",.2f"),
                    ("status", "status", ""),
                ],
            ),
            file=out,
        )
        statuses = wh.query("SELECT status, COUNT(*) AS lines FROM gold_pacing GROUP BY 1 ORDER BY 2 DESC")
        print("\nAll lines: " + ", ".join(f"{r['lines']} {r['status']}" for r in statuses), file=out)

    if wh.table_exists("gold_unmapped_spend"):
        unmapped = wh.query(
            "SELECT reason, COUNT(DISTINCT campaign_id) AS campaigns, ROUND(SUM(cost_usd), 2) AS cost_usd "
            "FROM gold_unmapped_spend GROUP BY 1 ORDER BY 3 DESC"
        )
        print("\nSpend outside the plan\n", file=out)
        print(
            _table(
                unmapped, [("reason", "reason", ""), ("campaigns", "campaigns", "d"), ("cost_usd", "spend $", ",.2f")]
            )
            if unmapped
            else "none",
            file=out,
        )

    lagging = lagging_tables(wh, today)
    print(
        "\nFreshness: "
        + ("every bronze table within its lag" if not lagging else "; ".join(lag.line() for lag in lagging)),
        file=out,
    )


def cmd_demo(args) -> int:
    if args.db != ":memory:":
        for path in (args.db, args.db + ".wal"):
            if os.path.exists(path):
                os.remove(path)
    world = World(seed=args.seed, n_advertisers=args.advertisers)
    if not world.start < args.today <= world.end:
        print(f"--today must be within the synthetic world, {world.start} to {world.end}", file=sys.stderr)
        return 2
    days = args.days or (args.today - world.start).days
    wh = Warehouse(args.db)
    level = logging.getLogger().level

    def on_day(day: date, last: bool) -> None:
        # Backfill days are quiet; the last day shows every log line of the chain.
        logging.getLogger().setLevel(level if last else logging.ERROR)
        if last:
            print(f"Replayed {days - 1} days of scheduled runs. Last day, {day}:\n", flush=True)

    results = simulate(wh, world, today=args.today, days=days, with_incident=not args.no_incident, on_day=on_day)
    print_report(wh, args.today)
    return 0 if results[-1].ok else 1


def cmd_collect(args) -> int:
    wh = Warehouse(args.db)
    world = World(seed=args.seed, n_advertisers=args.advertisers)
    ctx = RunContext(args.today, args.mode)
    ensure_registry(wh, world, ctx)
    collectors = build_collectors(wh, Platforms.fake(world, args.today), sleep=no_sleep)
    if args.only:
        collectors = [c for c in collectors if c.name in args.only]
    return 0 if not collect(collectors, ctx).failed else 1


def cmd_build(args) -> int:
    return 0 if build(Warehouse(args.db), args.today, only=args.tables).ok else 1


def cmd_freshness(args) -> int:
    lagging = lagging_tables(Warehouse(args.db), args.today)
    for lag in lagging:
        logging.error("freshness: %s", lag.line())
    return 1 if lagging else 0


def cmd_report(args) -> int:
    print_report(Warehouse(args.db), args.today)
    return 0


def cmd_privacy_demo(args) -> int:
    from adtech.privacy.demo import run

    try:
        manifest = run(args.output)
    except ImportError:
        print("Install the privacy extra and spaCy model as documented in the README.", file=sys.stderr)
        return 2
    except FileExistsError:
        print("Choose a new output directory.", file=sys.stderr)
        return 2
    except RuntimeError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    print(json.dumps(manifest, indent=2))
    return 0


def cmd_privacy_emails(args) -> int:
    from adtech.privacy.emails_demo import run

    # Presidio announces every recognizer at INFO, which would bury the manifest on stdout.
    logging.getLogger("presidio-analyzer").setLevel(logging.WARNING)
    try:
        manifest = run(args.output, args.key_file)
    except ImportError:
        print("Install the privacy extra and spaCy model as documented in the README.", file=sys.stderr)
        return 2
    except FileExistsError:
        print("Choose a new output directory.", file=sys.stderr)
        return 2
    except (RuntimeError, ValueError) as exc:
        print(str(exc), file=sys.stderr)
        return 2
    print(json.dumps(manifest, indent=2))
    return 0


def parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--db", default="adtech.duckdb", help="DuckDB file (default: %(default)s)")
    common.add_argument(
        "--today", type=date.fromisoformat, default=DEMO_TODAY, help="the day the runs run on (default: %(default)s)"
    )
    common.add_argument("--seed", type=int, default=7)
    common.add_argument("--advertisers", type=int, default=5)
    common.add_argument("--json-logs", action="store_true", help="log JSON lines with a severity field")

    p = argparse.ArgumentParser(prog="adtech", description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="command", required=True)
    demo = sub.add_parser("demo", parents=[common], help="replay N days of the scheduled pipeline")
    demo.add_argument("--days", type=int, help="days to replay (default: since the synthetic world starts)")
    demo.add_argument("--no-incident", action="store_true", help="a clean last morning")
    demo.set_defaults(func=cmd_demo)
    privacy = sub.add_parser("privacy-demo", help="run the local document redaction and NER dataset demo")
    privacy.add_argument("--output", required=True, type=Path, help="new output directory")
    privacy.set_defaults(func=cmd_privacy_demo, json_logs=False)
    emails = sub.add_parser("privacy-emails", help="de-identify a synthetic mailbox into a leakage-checked corpus")
    emails.add_argument("--output", required=True, type=Path, help="new output directory")
    emails.add_argument("--key-file", type=Path, help="pseudonymization key, 32+ bytes (default: one per run)")
    emails.set_defaults(func=cmd_privacy_emails, json_logs=False)
    c = sub.add_parser("collect", parents=[common], help="run the collectors once")
    c.add_argument("--mode", choices=[NORMAL, RETRY], default=NORMAL)
    c.add_argument("--only", nargs="+", metavar="COLLECTOR")
    c.set_defaults(func=cmd_collect)
    b = sub.add_parser("build", parents=[common], help="build silver and gold")
    b.add_argument("--tables", nargs="+", metavar="MODEL", help="these models and what they read from")
    b.set_defaults(func=cmd_build)
    sub.add_parser("freshness", parents=[common], help="list bronze tables behind their lag").set_defaults(
        func=cmd_freshness
    )
    sub.add_parser("report", parents=[common], help="print pacing and data-quality summary").set_defaults(
        func=cmd_report
    )
    return p


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    setup_logging(json_lines=args.json_logs)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
