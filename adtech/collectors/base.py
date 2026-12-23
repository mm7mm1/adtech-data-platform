"""The run loop every account-based collector shares.

Failure semantics (docs/failure-scenarios.md has the reasoning and the tests):

- an account that still fails after its retries is skipped, never cleared: it
  stays out of the write scope and keeps its previous rows, and the run goes
  on with the rest; one ERROR line names every skipped account and its cause;
- an account that answers with no rows for dates the warehouse already holds
  rows for is held the same way: a platform does not retract delivery it has
  reported, so an empty success is treated as an outage until an operator
  confirms it (`RunContext.accept_empty`);
- a response that breaks the parser's contract (a renamed field, conflicting
  duplicate rows, a repeated page cursor, dates outside the request) fails
  that account, not the run; exact duplicates are dropped and counted;
- the run fails loudly, table untouched, when there is nothing trustworthy to
  write: no accounts configured, every account failed, or a normal run that
  found no rows at all;
- a retry run refetches only the accounts not rewritten today: those whose
  rows in the window carry an older `_loaded_at`, and those the run log says
  were skipped or held today, which covers an account with no rows in the
  window yet (new, or failing for longer than the window).

Every account's outcome is kept in the summary, which the pipeline writes to
the run log (`ops_run_log`).
"""

from __future__ import annotations

import logging
import random
import time
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import date, timedelta
from functools import partial
from typing import Any, ClassVar, TypeVar

from adtech.collectors.contract import Contract
from adtech.context import RETRY, RunContext
from adtech.errors import (
    ConfigError,
    ContractError,
    EmptyResponseError,
    RetryPolicy,
    RetryStats,
    call_with_retries,
    classify,
    describe_failures,
)
from adtech.monitoring.runlog import last_written, unresolved_accounts
from adtech.registry import Account, active_accounts
from adtech.warehouse import BaseWarehouse, Schema

log = logging.getLogger(__name__)
T = TypeVar("T")

# Account outcomes in the run log.
WRITTEN = "written"
SKIPPED = "skipped"  # failed after its retries; keeps its previous rows
HELD = "held"  # answered empty over existing rows; keeps its previous rows
ACCEPTED_EMPTY = "accepted_empty"  # answered empty and an operator confirmed it; its rows are cleared


@dataclass
class AccountOutcome:
    status: str
    rows: int = 0
    attempts: int = 0
    failure_class: str | None = None
    error: str | None = None
    duplicates_dropped: int = 0
    drift: tuple[str, ...] = ()


@dataclass
class RunSummary:
    collector: str
    mode: str
    start: date
    end: date
    written: list[str] = field(default_factory=list)
    skipped: dict[str, BaseException] = field(default_factory=dict)
    rows: int = 0
    unit: str = "accounts"
    run_id: str = ""
    outcomes: dict[str, AccountOutcome] = field(default_factory=dict)

    @property
    def drift(self) -> set[str]:
        return {f for o in self.outcomes.values() for f in o.drift}

    def line(self) -> str:
        text = (
            f"{self.collector} [{self.mode}] {self.start}..{self.end}: "
            f"{len(self.written)} {self.unit}, {self.rows} rows"
        )
        if self.skipped:
            text += f"; skipped: {describe_failures(self.skipped)}"
        return text


class CollectorFailed(RuntimeError):
    """The run wrote nothing. Carries the summary, so the run log still gets every account's outcome."""

    def __init__(self, summary: RunSummary, message: str):
        super().__init__(message)
        self.summary = summary


class Collector(ABC):
    name: ClassVar[str]
    table: ClassVar[str]
    schema: ClassVar[Schema]
    window_days: ClassVar[int] = 3
    # How many days beyond its window a scheduled run reaches back on its own after missed runs.
    # A longer gap is a backfill, which an operator starts on purpose.
    max_catch_up_days: ClassVar[int] = 14
    retry_policy: ClassVar[RetryPolicy] = RetryPolicy()
    poll_interval: float = 10.0
    max_polls: int = 60

    def __init__(
        self,
        warehouse: BaseWarehouse,
        api: Any,
        *,
        sleep: Callable[[float], None] = time.sleep,
        rng: random.Random | None = None,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.wh, self.api, self.sleep = warehouse, api, sleep
        self.rng = rng or random.Random()
        self.clock = clock
        self._drift: set[str] = set()

    @abstractmethod
    def run(self, ctx: RunContext) -> RunSummary: ...

    def retried(self, call: Callable[[], T], label: str, stats: RetryStats | None = None) -> T:
        return call_with_retries(
            call, policy=self.retry_policy, sleep=self.sleep, rng=self.rng, clock=self.clock, stats=stats, label=label
        )

    def poll(self, check: Callable[[], T | None], what: str) -> T:
        """Call `check` until it returns a value. A timeout counts as transient, so the job is resubmitted."""
        for _ in range(self.max_polls):
            result = check()
            if result is not None:
                return result
            self.sleep(self.poll_interval)
        raise TimeoutError(f"{what} not ready after {self.max_polls} polls")

    def check_contract(self, contract: Contract, items: Iterable[dict[str, Any]]) -> None:
        """Fail the account on a breaking change; remember additive fields for the run log."""
        self._drift |= contract.check(items)

    def observe_drift(self, fields: Iterable[str]) -> None:
        self._drift |= set(fields)

    def reach_back(self, start: date, last_runs: Iterable[date]) -> date:
        """The window start that also covers what missed runs left unrestated.

        A date gets its last rewrite from the run `window_days` after it. When no run wrote the
        window on some days (the scheduler did not fire, the source was down), the dates whose last
        rewrite fell on those days keep an early number, or have none. Reaching back to the last
        written run day minus the window, plus one, rewrites exactly those.
        """
        # No runs yet (a new warehouse, new accounts): nothing was left behind.
        wanted = min((day - timedelta(days=self.window_days - 1) for day in last_runs), default=start)
        if wanted >= start:
            return start
        floor = start - timedelta(days=self.max_catch_up_days)
        if wanted < floor:
            log.error(
                "%s: missed runs left dates from %s unrestated, beyond the %d-day catch-up; run "
                "`adtech backfill --collector %s --start %s --end %s`",
                self.name,
                wanted,
                self.max_catch_up_days,
                self.name,
                wanted,
                floor - timedelta(days=1),
                extra={"event": "catch_up_exceeded"},
            )
            wanted = floor
        log.warning(
            "%s: catching up from %s after missed runs (the window starts at %s)",
            self.name,
            wanted,
            start,
            extra={"event": "catch_up"},
        )
        return wanted


class AccountCollector(Collector):
    """Pulls every active account of one platform over a rolling window."""

    key_column: ClassVar[str] = "account_id"
    # What identifies one row of a response; two rows with the same key are one record sent twice.
    natural_key: ClassVar[tuple[str, ...]] = ("date", "campaign_id")
    # The column that says what a row is worth, named before --accept-empty deletes it.
    amount_column: ClassVar[str] = "spend"

    @abstractmethod
    def fetch_account(self, account: Account, start: date, end: date) -> list[dict[str, Any]]:
        """Rows of one account for [start, end], already in the bronze schema."""

    def run(
        self, ctx: RunContext, *, window: tuple[date, date] | None = None, only: Iterable[str] | None = None
    ) -> RunSummary:
        """One run over the default window, or over `window` for a backfill; `only` narrows the accounts."""
        start, end = window or ctx.window(self.window_days)
        if start > end:
            raise ConfigError(f"{self.name}: empty window {start}..{end}")
        summary = RunSummary(self.name, ctx.mode, start, end, run_id=ctx.run_id)
        accounts = active_accounts(self.wh, self.name)
        if not accounts:
            raise CollectorFailed(summary, f"{self.name}: no active accounts in the registry")
        if only is not None:
            wanted = set(only)
            unknown = sorted(wanted - {a.account_id for a in accounts})
            if unknown:
                raise CollectorFailed(summary, f"{self.name}: not active in the registry: {unknown}")
            accounts = [a for a in accounts if a.account_id in wanted]
        if ctx.mode == RETRY:
            stale = self.wh.stale_keys(self.table, self.key_column, start=start, end=end, today=ctx.today)
            stale |= unresolved_accounts(self.wh, self.name, ctx.today)
            accounts = [a for a in accounts if a.account_id in stale]
            if not accounts:
                log.info("%s [retry]: nothing stale in %s..%s", self.name, start, end)
                return summary
        if window is None:
            last = last_written(self.wh, self.name, (a.account_id for a in accounts), before=ctx.today)
            start = summary.start = self.reach_back(start, last.values())

        held_dates = self.wh.key_dates(self.table, self.key_column, start=start, end=end)
        pool: dict[str, list[dict[str, Any]]] = {}
        for account in accounts:
            stats = RetryStats()
            self._drift = set()
            try:
                rows = self.retried(
                    partial(self.fetch_account, account, start, end),
                    label=f"{self.name} {account.account_id}",
                    stats=stats,
                )
                rows, dropped = self.dedupe(rows)
                accepted = self.check_window(account.account_id, rows, start, end, held_dates, ctx)
            except Exception as exc:  # every failure ends up in the summary and the run log, none is swallowed
                failure = classify(exc)
                log.warning(
                    "%s: account %s failed (%s): %s",
                    self.name,
                    account.account_id,
                    failure,
                    exc,
                    extra={"event": "account_failed", "account_id": account.account_id, "failure_class": str(failure)},
                )
                summary.skipped[account.account_id] = exc
                summary.outcomes[account.account_id] = AccountOutcome(
                    HELD if isinstance(exc, EmptyResponseError) else SKIPPED,
                    attempts=stats.attempts,
                    failure_class=str(failure),
                    error=str(exc)[:500],
                    drift=tuple(sorted(self._drift)),
                )
                continue
            pool[account.account_id] = rows
            summary.outcomes[account.account_id] = AccountOutcome(
                ACCEPTED_EMPTY if accepted else WRITTEN,
                rows=len(rows),
                attempts=stats.attempts,
                duplicates_dropped=dropped,
                drift=tuple(sorted(self._drift)),
            )

        if not pool:
            raise CollectorFailed(
                summary, f"{self.name}: every account failed; skipped: {describe_failures(summary.skipped)}"
            )
        rows = [row for account_rows in pool.values() for row in account_rows]
        if not rows and ctx.mode != RETRY and not ctx.accept_empty:
            # A platform that returns nothing for every account is an outage or an
            # auth problem, not a quiet day: writing it would wipe the window.
            suffix = f"; skipped: {describe_failures(summary.skipped)}" if summary.skipped else ""
            raise CollectorFailed(summary, f"{self.name}: no rows for any account in {start}..{end}{suffix}")

        # The run rewrites exactly the accounts it refetched; the skipped and held ones keep their rows.
        summary.rows = self.wh.replace_window(
            self.table,
            self.schema,
            rows,
            start=start,
            end=end,
            loaded_at=ctx.loaded_at,
            scope_column=self.key_column,
            scope=pool,
        )
        summary.written = sorted(pool)
        if summary.drift:
            log.warning(
                "%s: the source sends fields the parser does not read: %s",
                self.name,
                ", ".join(sorted(summary.drift)),
                extra={"event": "schema_drift"},
            )
        if summary.skipped:
            log.error(
                "%s: skipped accounts keep their previous rows until the retry run; skipped: %s",
                self.name,
                describe_failures(summary.skipped),
                extra={"event": "accounts_skipped"},
            )
        log.info(summary.line())
        return summary

    def dedupe(self, rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
        """Drop rows sent twice (overlapping pages); refuse two different rows for one key."""
        seen: dict[tuple[Any, ...], dict[str, Any]] = {}
        kept: list[dict[str, Any]] = []
        for row in rows:
            key = tuple(row[c] for c in self.natural_key)
            if key in seen:
                if seen[key] != row:
                    raise ContractError(
                        self.name, f"conflicting rows for {dict(zip(self.natural_key, key, strict=True))}"
                    )
                continue
            seen[key] = row
            kept.append(row)
        dropped = len(rows) - len(kept)
        if dropped:
            log.warning("%s: dropped %d duplicate rows", self.name, dropped, extra={"event": "duplicates_dropped"})
        return kept, dropped

    def check_window(
        self,
        account_id: str,
        rows: list[dict[str, Any]],
        start: date,
        end: date,
        held_dates: dict[str, set[date]],
        ctx: RunContext,
    ) -> bool:
        """Refuse rows outside the request and an answer that drops dates the table holds.

        Returns True when the answer drops dates and the operator has accepted that.
        """
        outside = sorted({r["date"] for r in rows if not start <= r["date"] <= end})
        if outside:
            raise ContractError(self.name, f"rows for {outside[0]}..{outside[-1]} outside the requested {start}..{end}")
        dropped_dates = held_dates.get(account_id, set()) - {r["date"] for r in rows}
        if not dropped_dates:
            return False
        at_stake = self.rows_at_stake(account_id, dropped_dates)
        if account_id not in ctx.accept_empty:
            raise EmptyResponseError(
                self.name,
                f"account {account_id} returned nothing where the warehouse holds {at_stake}",
            )
        log.warning(
            "%s: account %s: deleting %s: the platform no longer returns them and an operator accepted that",
            self.name,
            account_id,
            at_stake,
            extra={"event": "accepted_empty", "account_id": account_id},
        )
        return True

    def rows_at_stake(self, account_id: str, dates: set[date]) -> str:
        """What accepting an empty answer deletes, so that nobody accepts it unseen."""
        first, last = min(dates), max(dates)
        held = self.wh.query(
            f"SELECT date, COUNT(*) AS n, SUM({self.amount_column}) AS amount FROM {self.table} "
            f"WHERE {self.key_column} = ? AND date BETWEEN ? AND ? GROUP BY 1",
            [account_id, first, last],
        )
        lost = [r for r in held if r["date"] in dates]
        rows, amount = sum(r["n"] for r in lost), sum(r["amount"] or 0 for r in lost)
        return f"{rows} rows on {len(dates)} dates ({first}..{last}), {self.amount_column} {amount:.2f}"
