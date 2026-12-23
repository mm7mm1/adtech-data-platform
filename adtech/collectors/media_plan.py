"""The media plan, read from the spreadsheet planners keep it in."""

from __future__ import annotations

import logging
import re
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from adtech.collectors.base import Collector, RunSummary
from adtech.context import RunContext

log = logging.getLogger(__name__)

SPREADSHEET_ID = "media-plan-demo"
RANGE = "Plan!A1:H"
SCHEMA = {
    "plan_line_id": "VARCHAR",
    "advertiser_name": "VARCHAR",
    "platform": "VARCHAR",
    "objective": "VARCHAR",
    "flight_start": "DATE",
    "flight_end": "DATE",
    "budget_usd": "DECIMAL(18,2)",
    "planned_impressions": "BIGINT",
}
# Columns are found by header, not position: planners insert and move columns.
HEADERS = {
    "Plan line": "plan_line_id",
    "Advertiser": "advertiser_name",
    "Platform": "platform",
    "Objective": "objective",
    "Flight start": "flight_start",
    "Flight end": "flight_end",
    "Budget, USD": "budget_usd",
    "Planned impressions": "planned_impressions",
}
PLATFORMS = {
    "google ads": "google_ads",
    "meta": "meta",
    "facebook": "meta",
    "tiktok": "tiktok",
    "dv360": "dv360",
    "dv 360": "dv360",
}
PLAN_LINE_ID = re.compile(r"PL\d{4}")
# Plain digits, or groups of three behind one kind of separator; then a dot and at most two decimals
# (three would be a group of thousands in half of Europe).
NUMBER = re.compile(r"(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+|[0-9]{1,3}(?:[ \u00a0][0-9]{3})+)(?:\.[0-9]{1,2})?")


class PlanError(ValueError):
    pass


def _number(text: str) -> Decimal:
    # The cells arrive as the sheet displays them. Stripped of separators, 24 000,00 from a
    # decimal-comma locale would load as 2,400,000, and 24.000 as 24: only the agreed format is read.
    if not NUMBER.fullmatch(text):
        raise ValueError(f"{text!r} is not a number like 24000.00 or 24,000.00 (check the sheet's locale)")
    return Decimal(re.sub(r"[, \u00a0]", "", text))


def _whole_number(text: str) -> int:
    number = _number(text)
    if number != int(number):
        raise ValueError(f"{text!r} is not a whole number")
    return int(number)


def _date(text: str) -> date:
    return datetime.strptime(text.strip(), "%d.%m.%Y").date()


def parse_plan(values: list[list[str]]) -> list[dict[str, Any]]:
    if not values:
        raise PlanError("the sheet is empty")
    header = [cell.strip() for cell in values[0]]
    missing = [h for h in HEADERS if h not in header]
    if missing:
        raise PlanError(f"missing columns: {missing}")
    index = {field: header.index(title) for title, field in HEADERS.items()}
    rows: list[dict[str, Any]] = []
    problems: list[str] = []
    seen: dict[str, int] = {}
    for number, raw in enumerate(values[1:], start=2):  # sheet row numbers; the header is row 1
        cells = [c.strip() for c in raw] + [""] * (len(header) - len(raw))
        line_id = cells[index["plan_line_id"]]
        if not line_id:
            continue  # spacer and total rows
        try:
            if not PLAN_LINE_ID.fullmatch(line_id):
                raise ValueError(f"plan line id {line_id!r} is not PL####")
            platform = PLATFORMS.get(cells[index["platform"]].lower())
            if platform is None:
                raise ValueError(f"unknown platform {cells[index['platform']]!r}")
            flight_start = _date(cells[index["flight_start"]])
            flight_end = _date(cells[index["flight_end"]])
            row: dict[str, Any] = {
                "plan_line_id": line_id,
                "advertiser_name": cells[index["advertiser_name"]],
                "platform": platform,
                "objective": cells[index["objective"]],
                "flight_start": flight_start,
                "flight_end": flight_end,
                "budget_usd": _number(cells[index["budget_usd"]]),
                "planned_impressions": _whole_number(cells[index["planned_impressions"]]),
            }
            if flight_end < flight_start:
                raise ValueError("flight ends before it starts")
        except ValueError as exc:
            problems.append(f"row {number}: {exc}")
            continue
        if line_id in seen:
            problems.append(f"row {number}: {line_id} repeats row {seen[line_id]}")
            continue
        seen[line_id] = number
        rows.append(row)
    if problems:
        # A half-read plan is worse than yesterday's: pacing would quietly lose lines.
        raise PlanError("; ".join(problems))
    if not rows:
        raise PlanError("no plan lines")
    return rows


class MediaPlanCollector(Collector):
    name = "media_plan"
    table = "bronze_sheets_media_plan"
    schema = SCHEMA

    def run(self, ctx: RunContext) -> RunSummary:
        values = self.retried(lambda: self.api.values(SPREADSHEET_ID, RANGE)["values"], label=self.name)
        rows = parse_plan(values)
        summary = RunSummary(self.name, ctx.mode, ctx.today, ctx.today, written=[SPREADSHEET_ID], unit="sheets")
        summary.rows = self.wh.replace_table(self.table, self.schema, rows, loaded_at=ctx.loaded_at)
        log.info(summary.line())
        return summary
