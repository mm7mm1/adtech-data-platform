"""The run log: one row per collector run and one per account it touched, and one per model build.

The warehouse tables already say *what* was loaded (`_loaded_at`); the run log
says *how*: which accounts were skipped or held and why, how many attempts the
retries took, which fields drifted, which models failed their checks. It is
append-only and written after the data write, in its own transaction, so a
failure to log never undoes a load. In BigQuery it is a day-partitioned table
in the `ops` dataset.

`_loaded_at` orders both logs: "the latest outcome of an account today" and "the
runs since the last build" are read from it. A run's rows are stamped when they
are written, and always later than anything already logged; a build's with the
time it started.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date, datetime, timedelta
from typing import TYPE_CHECKING, Any

from adtech.context import NORMAL, RETRY, RunContext
from adtech.errors import classify
from adtech.warehouse import LOADED_AT, BaseWarehouse

if TYPE_CHECKING:  # the collector run loop reads this module, so no runtime import back
    from adtech.collectors.base import RunSummary

RUN_LOG = "ops_run_log"
RUN_LOG_SCHEMA = {
    "run_id": "VARCHAR",
    "run_date": "DATE",
    "collector": "VARCHAR",
    "mode": "VARCHAR",
    "account_id": "VARCHAR",  # NULL on the row that describes the whole run
    "status": "VARCHAR",
    "failure_class": "VARCHAR",
    "error": "VARCHAR",
    "attempts": "INTEGER",
    "rows": "BIGINT",
    "duplicates_dropped": "INTEGER",
    "drift": "VARCHAR",
    "window_start": "DATE",
    "window_end": "DATE",
}
BUILD_LOG = "ops_build_log"
BUILD_LOG_SCHEMA = {
    "run_id": "VARCHAR",
    "as_of": "DATE",
    "model": "VARCHAR",
    "status": "VARCHAR",
    "rows": "BIGINT",
    "reason": "VARCHAR",
    # Fingerprint of the model's config_* inputs; a change forces the next incremental model to rebuild whole.
    "inputs": "VARCHAR",
}

# Run-level statuses.
SUCCEEDED, PARTIAL, NOOP, FAILED = "succeeded", "partial", "noop", "failed"
# An account that was fetched fine in a run that then failed as a whole.
NOT_WRITTEN = "not_written"


def run_rows(
    ctx: RunContext, collector: str, summary: RunSummary | None, error: BaseException | None
) -> list[dict[str, Any]]:
    """The run-level row first, then one row per account the run tried."""
    if error is not None:
        status = FAILED
    elif summary is not None and summary.skipped:
        status = PARTIAL
    elif summary is not None and not summary.outcomes and not summary.written:
        status = NOOP
    else:
        status = SUCCEEDED
    start = summary.start if summary else None
    end = summary.end if summary else None
    head = {
        "run_id": ctx.run_id,
        "run_date": ctx.today,
        "collector": collector,
        "mode": ctx.mode,
        "account_id": None,
        "status": status,
        "failure_class": str(classify(error)) if error is not None else None,
        "error": str(error)[:500] if error is not None else None,
        "attempts": None,
        "rows": summary.rows if summary and error is None else 0,
        "duplicates_dropped": sum(o.duplicates_dropped for o in summary.outcomes.values()) if summary else 0,
        "drift": ",".join(sorted(summary.drift)) if summary and summary.drift else None,
        "window_start": start,
        "window_end": end,
    }
    rows = [head]
    for account_id, outcome in sorted((summary.outcomes if summary else {}).items()):
        rows.append(
            {
                **head,
                "account_id": account_id,
                # A run that failed as a whole wrote nothing, whatever the account fetched.
                "status": NOT_WRITTEN if error is not None and outcome.failure_class is None else outcome.status,
                "failure_class": outcome.failure_class,
                "error": outcome.error,
                "attempts": outcome.attempts,
                "rows": outcome.rows if error is None else 0,
                "duplicates_dropped": outcome.duplicates_dropped,
                "drift": ",".join(outcome.drift) or None,
            }
        )
    return rows


def record_run(
    wh: BaseWarehouse, ctx: RunContext, collector: str, summary: RunSummary | None, error: BaseException | None
) -> None:
    stamp = ctx.logged_at
    # Two runs in one scheduled slot, a clock turned back, or a shell in another time zone than the
    # jobs: with an equal or older stamp this run would lose to an outcome it corrects, and a build
    # that finished before it would seem to have read it.
    logged = [last for log in (RUN_LOG, BUILD_LOG) if (last := wh.last_loaded(log)) is not None]
    if logged and stamp <= max(logged):
        stamp = max(logged) + timedelta(seconds=1)
    wh.append(RUN_LOG, RUN_LOG_SCHEMA, run_rows(ctx, collector, summary, error), loaded_at=stamp)


def record_build(wh: BaseWarehouse, rows: Iterable[dict[str, Any]], *, loaded_at: datetime) -> None:
    wh.append(BUILD_LOG, BUILD_LOG_SCHEMA, rows, loaded_at=loaded_at)


def unresolved_accounts(wh: BaseWarehouse, collector: str, today: date) -> set[str]:
    """Accounts whose latest scheduled outcome today was not a write: skipped, held or not written.

    `BaseWarehouse.stale_keys` sees only accounts with rows in the window. An account that fails before
    its first row lands there (a new account, or one failing for longer than the window) has
    nothing to look stale, so the retry run and the watchdog read this as well.
    """
    if not wh.table_exists(RUN_LOG):
        return set()
    rows = wh.query(
        f"SELECT account_id, status FROM {RUN_LOG} "
        f"WHERE collector = ? AND run_date = ? AND mode IN (?, ?) AND account_id IS NOT NULL "
        f"QUALIFY ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY {LOADED_AT} DESC) = 1",
        [collector, today, NORMAL, RETRY],
    )
    return {r["account_id"] for r in rows if r["status"] not in ("written", "accepted_empty")}


def last_run(wh: BaseWarehouse, collector: str, *, before: date) -> date | None:
    """The last scheduled run day before `before` that wrote its whole window, for a source without accounts."""
    if not wh.table_exists(RUN_LOG):
        return None
    return wh.scalar(
        f"SELECT MAX(run_date) AS last FROM {RUN_LOG} "
        "WHERE collector = ? AND mode IN (?, ?) AND account_id IS NULL AND status = 'succeeded' AND run_date < ?",
        [collector, NORMAL, RETRY, before],
    )


def last_written(wh: BaseWarehouse, collector: str, accounts: Iterable[str], *, before: date) -> dict[str, date]:
    """For each account, the last scheduled run day before `before` that wrote its window.

    Backfills do not count: they rewrite a chosen range, not the window that day's run owns.
    """
    accounts = list(accounts)
    if not accounts or not wh.table_exists(RUN_LOG):
        return {}
    placeholders = ", ".join(["?"] * len(accounts))
    rows = wh.query(
        f"SELECT account_id, MAX(run_date) AS last FROM {RUN_LOG} "
        f"WHERE collector = ? AND mode IN (?, ?) AND status IN ('written', 'accepted_empty') AND run_date < ? "
        f"AND account_id IN ({placeholders}) GROUP BY 1",
        [collector, NORMAL, RETRY, before, *accounts],
    )
    return {r["account_id"]: r["last"] for r in rows}
