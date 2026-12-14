"""CM360: floodlight conversions per campaign and day from a report file."""

from __future__ import annotations

import csv
from datetime import date
from typing import Any

from adtech.collectors.base import AccountCollector
from adtech.errors import PlatformError
from adtech.registry import Account

SCHEMA = {
    "date": "DATE",
    "account_id": "VARCHAR",
    "campaign": "VARCHAR",
    "activity": "VARCHAR",
    "conversions": "DOUBLE",
    "click_through": "DOUBLE",
    "view_through": "DOUBLE",
}
COLUMNS = {
    "Date": "date",
    "Campaign": "campaign",
    "Activity": "activity",
    "Total Conversions": "conversions",
    "Click-through Conversions": "click_through",
    "View-through Conversions": "view_through",
}


def parse_report(text: str, account_id: str) -> list[dict[str, Any]]:
    """Rows between the "Report Fields" marker (after the preamble) and the "Grand Total:" line."""
    lines = text.splitlines()
    try:
        start = lines.index("Report Fields") + 1
    except ValueError:
        raise ValueError("cm360 report without a 'Report Fields' line") from None
    reader = csv.reader(lines[start:])
    header = next(reader, [])
    missing = sorted(set(COLUMNS) - set(header))
    if missing:
        raise ValueError(f"cm360 report without columns {missing}")
    index = {COLUMNS[name]: header.index(name) for name in COLUMNS}
    rows = []
    for record in reader:
        if record and record[0] == "Grand Total:":
            break
        rows.append(
            {
                "date": date.fromisoformat(record[index["date"]]),
                "account_id": account_id,
                "campaign": record[index["campaign"]],
                "activity": record[index["activity"]],
                "conversions": float(record[index["conversions"]]),
                "click_through": float(record[index["click_through"]]),
                "view_through": float(record[index["view_through"]]),
            }
        )
    return rows


class Cm360Collector(AccountCollector):
    name = "cm360"
    table = "bronze_cm360_conversions_daily"
    schema = SCHEMA
    # A view-through conversion is credited to the day of the impression, up to
    # a week after it, so the last 7 days are still moving.
    window_days = 7

    def fetch_account(self, account: Account, start: date, end: date) -> list[dict[str, Any]]:
        # A local, so the narrowing to str holds inside the poll lambda.
        report_ref = account.report_id
        if not report_ref:
            raise ValueError(f"cm360 advertiser {account.account_id} has no report_id in the registry")
        file_id = self.api.run_report(report_ref, account.account_id, start, end)
        self.poll(lambda: self._ready(report_ref, file_id), f"cm360 file {file_id}")
        return parse_report(self.api.download(report_ref, file_id), account.account_id)

    def _ready(self, report_id: str, file_id: str) -> bool | None:
        status = self.api.get_file(report_id, file_id)["status"]
        if status in ("FAILED", "CANCELLED"):
            raise PlatformError(self.name, status, f"file {file_id} of report {report_id}", transient=True)
        return True if status == "REPORT_AVAILABLE" else None
