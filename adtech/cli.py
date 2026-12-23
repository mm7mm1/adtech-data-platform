"""Command line: replay a month of the pipeline, or run one step of it.

adtech demo                       # three months of scheduled runs, an incident on the last morning
adtech scenarios                  # ten failure scenarios, each checked
adtech migration-demo             # legacy vs new warehouse reconciliation and cut-over readiness
adtech collect --mode retry       # one step against an existing warehouse
adtech backfill --collector meta --start 2026-11-01 --end 2026-11-20
adtech build --tables gold_pacing
adtech health                     # the watchdog: freshness, stale accounts, missed runs, volume, failed builds
adtech status                     # today's run log: every collector and account, with failure classes
adtech report
adtech seed-registry              # write the synthetic account registry, if the warehouse has none
adtech init-warehouse --warehouse bigquery --project dev-project --dataset-prefix dev_

collect, backfill, build, health, status, freshness, report and seed-registry run on DuckDB (--db)
or on BigQuery (--warehouse bigquery --project ..., or ADTECH_WAREHOUSE=bigquery and ADTECH_BQ_PROJECT).
On Cloud Run they refuse DuckDB: the job's file system goes away with the job, and the data with it.
On BigQuery, and anywhere with ADTECH_CLOCK=system, a run is for today's date and stamps its rows with
the time it runs, both in the time zone of TZ; otherwise it is on the synthetic calendar.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from collections import Counter
from collections.abc import Callable
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from adtech.collectors import AccountCollector, FxCollector, build_collectors
from adtech.context import NORMAL, RETRY, RunContext
from adtech.errors import PlatformError
from adtech.logging_setup import setup_logging
from adtech.monitoring.freshness import lagging_tables
from adtech.monitoring.health import ERROR, LogSink, health_check
from adtech.monitoring.runlog import RUN_LOG
from adtech.pipeline import backfill, collect, ensure_registry, no_sleep, simulate
from adtech.registry import ACCOUNTS_TABLE, write_accounts
from adtech.sources.fake_apis import Platforms
from adtech.sources.synthetic import World
from adtech.transform.runner import FULL_HISTORY, MEDIA_SOURCES, build
from adtech.warehouse import STAGING_PREFIX, BaseWarehouse, Warehouse

# The synthetic world runs September to December 2026; this day is mid-flight for most lines.
DEMO_TODAY = date(2026, 12, 1)
# The migration demo reconciles the two weeks before this day.
MIGRATION_TODAY = date(2026, 11, 15)

log = logging.getLogger(__name__)

DUCKDB, BIGQUERY = "duckdb", "bigquery"
# Replays and demos build whole warehouses from scratch: thousands of jobs on BigQuery, so local only.
LOCAL_ONLY = {"demo", "scenarios", "migration-demo"}
# The `step` label of BigQuery jobs, which sql/bigquery/monitoring/cost_by_step.sql groups by.
STEPS = {"collect": "collector", "backfill": "collector", "build": "build", "health": "watchdog"}
ALL_LAYERS = ("config", "bronze", "silver", "gold", "ops")
# The datasets a command reads or writes, checked before it starts (load tables live in ops).
DATASETS = {
    "collect": ("config", "bronze", "ops"),
    "backfill": ("config", "bronze", "ops"),
    "health": ALL_LAYERS,
    "build": ALL_LAYERS,
    "report": ALL_LAYERS,
    "status": ("ops",),
    "freshness": ("bronze", "silver", "gold"),
    "seed-registry": ("config", "ops"),
}
# Set by Cloud Run in every job execution and every service instance.
CLOUD_RUN_VARIABLES = ("CLOUD_RUN_JOB", "K_SERVICE")


def on_cloud_run() -> str | None:
    return next((name for name in CLOUD_RUN_VARIABLES if os.environ.get(name)), None)


def wall_clock() -> datetime:
    """Local time without a zone, which is what every stamp in the warehouse is; the jobs set TZ."""
    return datetime.now()


def run_clock(args) -> Callable[[], datetime] | None:
    """The clock of a real run, or None on the synthetic calendar, where every replay is reproducible.

    A BigQuery warehouse is always on real time: a command typed in an operator's shell, without the
    environment of the jobs, must not check or rebuild it as of the demo's date.
    """
    real = args.warehouse == BIGQUERY or os.environ.get("ADTECH_CLOCK") == "system"
    return wall_clock if real else None


def default_today(command: str, clock: Callable[[], datetime] | None) -> date:
    if command == "migration-demo":
        return MIGRATION_TODAY
    return clock().date() if clock else DEMO_TODAY


def open_warehouse(args) -> BaseWarehouse:
    """The warehouse the command runs on: a DuckDB file, or BigQuery with --warehouse bigquery."""
    if args.warehouse == DUCKDB:
        return Warehouse(args.db)
    from adtech.bigquery import BigQueryWarehouse  # the client library is an optional dependency

    wh = BigQueryWarehouse(
        args.project,
        location=args.location,
        maximum_bytes_billed=args.max_bytes_billed,
        labels={"step": STEPS.get(args.command, args.command)},
        dataset_prefix=args.dataset_prefix,
    )
    if args.command in DATASETS:
        # Before the first write: a missing dataset or one in another location fails the command
        # here, not halfway through a run that already rewrote some tables.
        wh.check_datasets(DATASETS[args.command])
    return wh


def _table(rows: list[dict[str, Any]], columns: list[tuple[str, str, str]]) -> str:
    """Plain-text table; columns are (key, title, format spec)."""
    cells = [[format(row[key], spec) if row[key] is not None else "-" for key, _, spec in columns] for row in rows]
    widths = [max([len(title)] + [len(r[i]) for r in cells]) for i, (_, title, _) in enumerate(columns)]
    numeric = [spec not in ("", "s") for _, _, spec in columns]

    def fmt(values):
        return "  ".join(v.rjust(w) if n else v.ljust(w) for v, w, n in zip(values, widths, numeric, strict=True))

    return "\n".join([fmt([t for _, t, _ in columns]), fmt(["-" * w for w in widths]), *map(fmt, cells)])


def print_report(wh: BaseWarehouse, today: date, out=None) -> None:
    out = out or sys.stdout
    layers: Counter = Counter()
    row_counts: Counter = Counter()
    for table in wh.tables():
        if table.startswith(STAGING_PREFIX):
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
        "\nFreshness: " + ("every table within its lag" if not lagging else "; ".join(lag.line() for lag in lagging)),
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
    wh = open_warehouse(args)
    world = World(seed=args.seed, n_advertisers=args.advertisers)
    ctx = RunContext(args.today, args.mode, accept_empty=frozenset(args.accept_empty or ()), clock=args.clock)
    if args.warehouse == DUCKDB:
        # On BigQuery the registry belongs to the people who edit it (and the collectors may only
        # read the config dataset); `seed-registry` writes the synthetic one once.
        ensure_registry(wh, world, ctx)
    collectors = build_collectors(wh, Platforms.fake(world, args.today), sleep=no_sleep)
    if args.only:
        collectors = [c for c in collectors if c.name in args.only]
    return 0 if not collect(collectors, ctx).failed else 1


def days_without_rates(wh: BaseWarehouse, start: date, today: date) -> tuple[date, date] | None:
    """The days from `start` on that lie before the first stored FX rate, or None if there are none."""
    first = None
    if wh.table_exists(FxCollector.table):
        first = wh.scalar(f"SELECT MIN(date) AS first FROM {FxCollector.table} WHERE date >= ?", [FULL_HISTORY])
    end = (first or today) - timedelta(days=1)
    return (start, end) if start <= end else None


def cmd_backfill(args) -> int:
    wh = open_warehouse(args)
    world = World(seed=args.seed, n_advertisers=args.advertisers)
    if args.warehouse == DUCKDB:
        ensure_registry(wh, world, RunContext(args.today, clock=args.clock))
    collectors = {
        c.name: c
        for c in build_collectors(wh, Platforms.fake(world, args.today), sleep=no_sleep)
        if isinstance(c, (AccountCollector, FxCollector))
    }
    if args.collector not in collectors:
        print(f"--collector must be one of {sorted(collectors)}", file=sys.stderr)
        return 2
    collector = collectors[args.collector]
    if isinstance(collector, FxCollector):
        if args.accounts:
            print(f"--accounts does not apply to {collector.name}: it has none", file=sys.stderr)
            return 2
    elif collector.table in MEDIA_SOURCES and (missing := days_without_rates(wh, args.start, args.today)):
        # Bronze would take the rows, and then every build of silver_media_daily would fail its USD check.
        print(
            f"there are no FX rates for {missing[0]}..{missing[1]}, so spend of those days cannot convert to USD; "
            f"first run: adtech backfill --collector {FxCollector.name} --start {missing[0]} --end {missing[1]}",
            file=sys.stderr,
        )
        return 2
    result = backfill(
        wh,
        collector,
        args.start,
        args.end,
        today=args.today,
        clock=args.clock,
        chunk_days=args.chunk_days,
        accounts=args.accounts,
        accept_empty=args.accept_empty or (),
    )
    skipped = [s for s in result.summaries if s.skipped]
    return 0 if not result.failed and not skipped else 1


def cmd_build(args) -> int:
    summary = build(
        open_warehouse(args),
        args.today,
        only=args.tables,
        full_refresh=args.full_refresh,
        built_at=args.clock() if args.clock else None,
    )
    return 0 if summary.ok else 1


def cmd_health(args) -> int:
    alerts = health_check(open_warehouse(args), args.today, now=args.clock() if args.clock else None)
    sink = LogSink()
    for alert in alerts:
        sink.emit(alert)
    if not alerts:
        logging.info("health: no alerts for %s", args.today)
    return 1 if any(a.severity == ERROR for a in alerts) else 0


def cmd_status(args) -> int:
    wh = open_warehouse(args)
    if not wh.table_exists(RUN_LOG):
        print("no run log in this warehouse", file=sys.stderr)
        return 1
    rows = wh.query(
        f"SELECT _loaded_at AS at, mode, collector, COALESCE(account_id, '(run)') AS account, "
        f"status, COALESCE(failure_class, '') AS failure_class, COALESCE(CAST(attempts AS VARCHAR), '') AS attempts, "
        f"rows, duplicates_dropped AS dupes, COALESCE(drift, '') AS drift FROM {RUN_LOG} WHERE run_date = ? "
        f"AND (account_id IS NULL OR status <> 'written' OR ?) ORDER BY _loaded_at, collector, account_id NULLS FIRST",
        [args.today, args.all],
    )
    for row in rows:
        row["at"] = f"{row['at']:%H:%M}"
    print(f"\nRun log of {args.today}" + ("" if args.all else " (runs, and accounts that were not plainly written)"))
    print(
        _table(
            rows,
            [
                ("at", "at", ""),
                ("mode", "mode", ""),
                ("collector", "collector", ""),
                ("account", "account", ""),
                ("status", "status", ""),
                ("failure_class", "class", ""),
                ("attempts", "tries", ""),
                ("rows", "rows", ",d"),
                ("dupes", "dupes", "d"),
                ("drift", "drift", ""),
            ],
        )
        if rows
        else "nothing ran"
    )
    return 0


def cmd_scenarios(args) -> int:
    from adtech.scenarios import SCENARIOS

    level = logging.getLogger().level
    logging.getLogger().setLevel(logging.CRITICAL)  # every scenario breaks something on purpose
    results = []
    try:
        for scenario in SCENARIOS:
            result = scenario()
            results.append(result)
            print(f"{result.number:>2}. {'PASS' if result.passed else 'FAIL'}  {result.title}")
            print(f"    guarantee: {result.guarantee}")
            for what, ok in result.checks:
                print(f"    [{'x' if ok else ' '}] {what}")
    finally:
        logging.getLogger().setLevel(level)
    passed = sum(r.passed for r in results)
    print(f"\n{passed} of {len(results)} scenarios hold their guarantee")
    return 0 if passed == len(results) else 1


def cmd_migration_demo(args) -> int:
    from adtech.migration.demo import run_demo

    logging.getLogger().setLevel(logging.ERROR)  # the replay of history is not the point here
    world = World(seed=args.seed, n_advertisers=args.advertisers)
    demo = run_demo(Warehouse(), world, today=args.today, defects=not args.clean)
    print(f"\nReconciliation, legacy vs new, {demo.start}..{demo.end}\n")
    print(
        _table(
            [
                {
                    "pair": r.name,
                    "critical": "yes" if r.critical else "no",
                    "legacy": r.legacy_rows,
                    "new": r.target_rows,
                    "dates": r.dates_compared,
                    "missing": r.missing_in_target,
                    "extra": r.extra_in_target,
                    "dupes": r.duplicate_keys_legacy + r.duplicate_keys_target,
                    "differ": sum(r.mismatched.values()),
                    "near": sum(r.within_tolerance.values()),
                    "status": r.status,
                }
                for r in demo.reports
            ],
            [
                ("pair", "pair", ""),
                ("critical", "critical", ""),
                ("legacy", "legacy rows", ",d"),
                ("new", "new rows", ",d"),
                ("dates", "dates", "d"),
                ("missing", "missing", "d"),
                ("extra", "extra", "d"),
                ("dupes", "dup keys", "d"),
                ("differ", "differ", "d"),
                ("near", "within tol.", "d"),
                ("status", "status", ""),
            ],
        )
    )
    if demo.defects:
        print("\nInjected defects:")
        for d in demo.defects:
            print(f"  {d.pair}: {d.what} -> expect {d.expect}")
    print(f"\nCut-over: {'READY' if demo.readiness.ready else 'NOT READY'}")
    for blocker in demo.readiness.blockers:
        print(f"  blocker: {blocker}")
    for warning in demo.readiness.warnings:
        print(f"  warning: {warning}")
    if args.report:
        payload = {
            "range": [str(demo.start), str(demo.end)],
            "ready": demo.readiness.ready,
            "blockers": demo.readiness.blockers,
            "warnings": demo.readiness.warnings,
            "pairs": [r.to_dict() for r in demo.reports],
        }
        args.report.write_text(json.dumps(payload, indent=2, default=str))
        print(f"\nReport written to {args.report}")
    return 0 if demo.readiness.ready else 3


def cmd_freshness(args) -> int:
    lagging = lagging_tables(open_warehouse(args), args.today)
    for lag in lagging:
        logging.error("freshness: %s", lag.line())
    return 1 if lagging else 0


def cmd_report(args) -> int:
    print_report(open_warehouse(args), args.today)
    return 0


def cmd_seed_registry(args) -> int:
    wh = open_warehouse(args)
    if wh.table_exists(ACCOUNTS_TABLE):
        print(f"{ACCOUNTS_TABLE} exists; nothing written", file=sys.stderr)
        return 0
    world = World(seed=args.seed, n_advertisers=args.advertisers)
    rows = world.registry_rows()
    write_accounts(wh, rows, loaded_at=RunContext(args.today, clock=args.clock).loaded_at)
    print(f"{ACCOUNTS_TABLE}: {len(rows)} synthetic accounts written")
    return 0


def cmd_init_warehouse(args) -> int:
    from adtech.bigquery import LAYERS, BigQueryWarehouse

    wh = open_warehouse(args)
    assert isinstance(wh, BigQueryWarehouse)
    for name in wh.create_datasets(LAYERS):
        print(f"{args.project}.{name} ({args.location})")
    return 0


def parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--db", default="adtech.duckdb", help="DuckDB file (default: %(default)s)")
    common.add_argument(
        "--today",
        type=date.fromisoformat,
        default=None,
        help=f"the day the runs run on (default: the real date on BigQuery or with ADTECH_CLOCK=system, "
        f"else {DEMO_TODAY})",
    )
    common.add_argument("--seed", type=int, default=7)
    common.add_argument("--advertisers", type=int, default=5)
    common.add_argument("--json-logs", action="store_true", help="log JSON lines with a severity field")
    env = os.environ.get
    common.add_argument(
        "--warehouse",
        choices=[DUCKDB, BIGQUERY],
        default=env("ADTECH_WAREHOUSE", DUCKDB),
        help="where the data lives (default: $ADTECH_WAREHOUSE, else %(default)s)",
    )
    common.add_argument(
        "--project",
        default=env("ADTECH_BQ_PROJECT") or env("GOOGLE_CLOUD_PROJECT"),
        help="BigQuery project (default: $ADTECH_BQ_PROJECT, else $GOOGLE_CLOUD_PROJECT)",
    )
    common.add_argument(
        "--location", default=env("ADTECH_BQ_LOCATION", "US"), help="BigQuery location (default: %(default)s)"
    )
    common.add_argument(
        "--max-bytes-billed",
        type=int,
        default=int(env("ADTECH_BQ_MAX_BYTES_BILLED", str(10 * 1024**3))),
        help="cap per BigQuery query job; a query that would bill more fails (default: %(default)s)",
    )
    common.add_argument(
        "--dataset-prefix",
        default=env("ADTECH_BQ_DATASET_PREFIX", ""),
        help="prefix of the BigQuery datasets, for an isolated copy in one project (default: none)",
    )

    p = argparse.ArgumentParser(prog="adtech", description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="command", required=True)
    demo = sub.add_parser("demo", parents=[common], help="replay N days of the scheduled pipeline")
    demo.add_argument("--days", type=int, help="days to replay (default: since the synthetic world starts)")
    demo.add_argument("--no-incident", action="store_true", help="a clean last morning")
    demo.set_defaults(func=cmd_demo)
    scen = sub.add_parser("scenarios", parents=[common], help="run the ten failure scenarios and check each guarantee")
    scen.set_defaults(func=cmd_scenarios)
    mig = sub.add_parser("migration-demo", parents=[common], help="reconcile a legacy warehouse against the new one")
    mig.add_argument("--clean", action="store_true", help="no injected defects: the cut-over should be ready")
    mig.add_argument("--report", type=Path, help="also write the reconciliation as JSON to this file")
    mig.set_defaults(func=cmd_migration_demo)
    c = sub.add_parser("collect", parents=[common], help="run the collectors once")
    c.add_argument("--mode", choices=[NORMAL, RETRY], default=NORMAL)
    c.add_argument("--only", nargs="+", metavar="COLLECTOR")
    c.add_argument(
        "--accept-empty",
        nargs="+",
        metavar="ACCOUNT",
        help="delete the rows these accounts (or fx_rates) no longer return, once the platform has confirmed "
        "that they were wrong; not for an account that merely stopped",
    )
    c.set_defaults(func=cmd_collect)
    bf = sub.add_parser("backfill", parents=[common], help="rewrite a date range of one collector, in chunks")
    bf.add_argument("--collector", required=True)
    bf.add_argument("--start", required=True, type=date.fromisoformat)
    bf.add_argument("--end", required=True, type=date.fromisoformat)
    bf.add_argument("--chunk-days", type=int, default=7)
    bf.add_argument("--accounts", nargs="+", metavar="ACCOUNT", help="only these accounts")
    bf.add_argument("--accept-empty", nargs="+", metavar="ACCOUNT", help="as for collect")
    bf.set_defaults(func=cmd_backfill)
    b = sub.add_parser("build", parents=[common], help="build silver and gold")
    b.add_argument("--tables", nargs="+", metavar="MODEL", help="these models and what they read from")
    b.add_argument("--full-refresh", action="store_true", help="rebuild incremental models whole")
    b.set_defaults(func=cmd_build)
    sub.add_parser("health", parents=[common], help="run the watchdog; exit 1 on any ERROR alert").set_defaults(
        func=cmd_health
    )
    st = sub.add_parser("status", parents=[common], help="the run log of a day")
    st.add_argument("--all", action="store_true", help="every account, not only the ones that need a look")
    st.set_defaults(func=cmd_status)
    sub.add_parser("freshness", parents=[common], help="list tables behind their lag").set_defaults(func=cmd_freshness)
    sub.add_parser("report", parents=[common], help="print pacing and data-quality summary").set_defaults(
        func=cmd_report
    )
    sub.add_parser(
        "seed-registry", parents=[common], help="write the synthetic account registry if there is none"
    ).set_defaults(func=cmd_seed_registry)
    sub.add_parser(
        "init-warehouse",
        parents=[common],
        help="create the BigQuery datasets in a dev project (Terraform creates the deployed ones)",
    ).set_defaults(func=cmd_init_warehouse)
    return p


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    args.clock = run_clock(args)
    if args.today is None:
        args.today = default_today(args.command, args.clock)
    elif args.clock and args.today > args.clock().date():
        # Rows stamped now would look a day old to every check made as of that day.
        print(f"--today {args.today} has not come yet", file=sys.stderr)
        return 2
    setup_logging(json_lines=args.json_logs)
    if args.warehouse == DUCKDB:
        if variable := on_cloud_run():
            # Cloud Run gives each execution a fresh in-memory file system: a DuckDB warehouse would
            # start empty every morning and vanish when the job ends.
            log.error(
                "%s is set: this is Cloud Run, where a DuckDB file does not outlive the job; "
                "set ADTECH_WAREHOUSE=bigquery",
                variable,
                extra={"event": "unsupported_deployment"},
            )
            return 2
        if args.command == "init-warehouse":
            print("init-warehouse is for BigQuery; a DuckDB file creates its tables on first write", file=sys.stderr)
            return 2
    if args.warehouse == BIGQUERY:
        if args.command in LOCAL_ONLY:
            print(f"{args.command} runs on DuckDB only", file=sys.stderr)
            return 2
        if not args.project:
            print("--warehouse bigquery needs --project or ADTECH_BQ_PROJECT", file=sys.stderr)
            return 2
    try:
        return args.func(args)
    except PlatformError as exc:
        if exc.platform == "bigquery" and exc.status == "dataset":
            log.error("%s", exc, extra={"event": "unsupported_deployment"})
            return 2
        raise


if __name__ == "__main__":
    sys.exit(main())
