"""Response contracts: what a parser relies on, checked before it runs.

A parser that reads `metrics.get("spend", 0)` turns a renamed field into a
day of zero spend that overwrites good rows. The contract makes that loud:

- a `required` field missing from any item fails the account (`ContractError`);
- an unknown key inside a `strict` container fails it too: Google Ads returns
  only the metrics the query asked for, so a new key there means the field we
  read was renamed, not that something was added;
- any other unknown key is additive drift: it is loaded around, reported once
  per run as a WARNING and kept in the run log.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from adtech.errors import ContractError


def _paths(item: Mapping[str, Any], prefix: str = "") -> Iterator[str]:
    for key, value in item.items():
        path = f"{prefix}{key}"
        if isinstance(value, Mapping):
            yield from _paths(value, f"{path}.")
        else:
            yield path


@dataclass(frozen=True)
class Contract:
    platform: str
    required: frozenset[str]
    optional: frozenset[str] = frozenset()
    strict: frozenset[str] = frozenset()  # containers whose unknown keys are a breaking change
    max_examples: int = field(default=3, compare=False)

    def check(self, items: Iterable[Mapping[str, Any]]) -> set[str]:
        """Raise on a breaking change; return the unknown, additive fields seen."""
        known = self.required | self.optional
        unknown: set[str] = set()
        for number, item in enumerate(items):
            present = set(_paths(item))
            missing = self.required - present
            if missing:
                raise ContractError(self.platform, f"item {number} lacks required fields {sorted(missing)}")
            extra = present - known
            breaking = sorted(p for p in extra if any(p.startswith(f"{c}.") for c in self.strict))
            if breaking:
                raise ContractError(
                    self.platform, f"unexpected fields {breaking} where the parser expects only known ones"
                )
            unknown |= extra
        return unknown


def check_header(platform: str, header: Sequence[str], required: Iterable[str]) -> set[str]:
    """The CSV counterpart: every required column present; extra columns are additive drift."""
    missing = sorted(set(required) - set(header))
    if missing:
        raise ContractError(platform, f"report without columns {missing}")
    return set(header) - set(required)


class PageGuard:
    """Stops a pagination loop that would never end: a repeated cursor or more pages than plausible."""

    def __init__(self, platform: str, max_pages: int = 1000):
        self.platform, self.max_pages = platform, max_pages
        self.seen: set[str] = set()

    def next(self, cursor: str | int) -> None:
        key = str(cursor)
        if key in self.seen:
            raise ContractError(self.platform, f"pagination cursor {key!r} repeated")
        self.seen.add(key)
        if len(self.seen) > self.max_pages:
            raise ContractError(self.platform, f"more than {self.max_pages} pages")
