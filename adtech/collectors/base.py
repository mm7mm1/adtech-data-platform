"""The run loop every account-based collector shares.

Failure semantics (docs/architecture.md has the reasoning):

- an account that still fails after its retries is skipped, never cleared: it
  stays out of the write scope and keeps its previous rows, and the run goes
  on with the rest; one ERROR line names every skipped account and its cause;
- the run fails loudly, table untouched, when there is nothing trustworthy to
  write: no accounts configured, every account failed, or a normal run that
  found no rows at all;
- a retry run refetches only the accounts whose rows in the window were not
  rewritten today, which is exactly what the morning run skipped.
"""

from __future__ import annotations

import logging
import time
from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date
from functools import partial
from typing import Any, ClassVar, TypeVar

from adtech.context import RETRY, RunContext
from adtech.errors import call_with_retries, describe_failures
from adtech.registry import Account, active_accounts
from adtech.warehouse import Schema, Warehouse

log = logging.getLogger(__name__)
T = TypeVar("T")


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

    def line(self) -> str:
        text = (
            f"{self.collector} [{self.mode}] {self.start}..{self.end}: "
            f"{len(self.written)} {self.unit}, {self.rows} rows"
        )
        if self.skipped:
            text += f"; skipped: {describe_failures(self.skipped)}"
        return text


class Collector(ABC):
    name: ClassVar[str]
    table: ClassVar[str]
    schema: ClassVar[Schema]
    window_days: ClassVar[int] = 3
    retry_delays: tuple[float, ...] = (5.0, 30.0)
    poll_interval: float = 10.0
    max_polls: int = 60

    def __init__(self, warehouse: Warehouse, api: Any, *, sleep: Callable[[float], None] = time.sleep):
        self.wh, self.api, self.sleep = warehouse, api, sleep

    @abstractmethod
    def run(self, ctx: RunContext) -> RunSummary: ...

    def retried(self, call: Callable[[], T], label: str) -> T:
        return call_with_retries(call, delays=self.retry_delays, sleep=self.sleep, label=label)

    def poll(self, check: Callable[[], T | None], what: str) -> T:
        """Call `check` until it returns a value. A timeout counts as transient, so the job is resubmitted."""
        for _ in range(self.max_polls):
            result = check()
            if result is not None:
                return result
            self.sleep(self.poll_interval)
        raise TimeoutError(f"{what} not ready after {self.max_polls} polls")


class AccountCollector(Collector):
    """Pulls every active account of one platform over a rolling window."""

    key_column: ClassVar[str] = "account_id"

    @abstractmethod
    def fetch_account(self, account: Account, start: date, end: date) -> list[dict[str, Any]]:
        """Rows of one account for [start, end], already in the bronze schema."""

    def run(self, ctx: RunContext) -> RunSummary:
        start, end = ctx.window(self.window_days)
        summary = RunSummary(self.name, ctx.mode, start, end)
        accounts = active_accounts(self.wh, self.name)
        if not accounts:
            raise RuntimeError(f"{self.name}: no active accounts in the registry")
        if ctx.mode == RETRY:
            stale = self.wh.stale_keys(self.table, self.key_column, start=start, end=end, today=ctx.today)
            accounts = [a for a in accounts if a.account_id in stale]
            if not accounts:
                log.info("%s [retry]: nothing stale in %s..%s", self.name, start, end)
                return summary

        pool: dict[str, list[dict[str, Any]]] = {}
        for account in accounts:
            try:
                pool[account.account_id] = self.retried(
                    partial(self.fetch_account, account, start, end),
                    label=f"{self.name} {account.account_id}",
                )
            except Exception as exc:  # every failure ends up in the summary, none is swallowed
                log.warning("%s: account %s failed: %r", self.name, account.account_id, exc)
                summary.skipped[account.account_id] = exc

        if not pool:
            raise RuntimeError(f"{self.name}: every account failed; skipped: {describe_failures(summary.skipped)}")
        rows = [row for account_rows in pool.values() for row in account_rows]
        if not rows and ctx.mode != RETRY:
            # A platform that returns nothing for every account is an outage or an
            # auth problem, not a quiet day: writing it would wipe the window.
            suffix = f"; skipped: {describe_failures(summary.skipped)}" if summary.skipped else ""
            raise RuntimeError(f"{self.name}: no rows for any account in {start}..{end}{suffix}")

        # The run rewrites exactly the accounts it refetched; the skipped ones keep their rows.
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
        if summary.skipped:
            log.error(
                "%s: skipped accounts keep their previous rows until the retry run; skipped: %s",
                self.name,
                describe_failures(summary.skipped),
            )
        log.info(summary.line())
        return summary
