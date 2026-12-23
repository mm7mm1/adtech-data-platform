"""DV360: insertion-order delivery per day from an offline report (run, poll, download a CSV)."""

from __future__ import annotations

import csv
import io
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from adtech.collectors.base import AccountCollector
from adtech.collectors.contract import check_header
from adtech.errors import ConfigError, ContractError, PlatformError
from adtech.registry import Account

SCHEMA = {
    "date": "DATE",
    "account_id": "VARCHAR",
    "insertion_order_id": "VARCHAR",
    "insertion_order": "VARCHAR",
    "currency": "VARCHAR",
    "impressions": "BIGINT",
    "clicks": "BIGINT",
    "revenue": "DECIMAL(18,6)",
}
COLUMNS = {
    "Date": "date",
    "Insertion Order": "insertion_order",
    "Insertion Order ID": "insertion_order_id",
    "Advertiser Currency": "currency",
    "Impressions": "impressions",
    "Clicks": "clicks",
    "Revenue (Adv Currency)": "revenue",
}


def parse_report(text: str, account_id: str, drift: set[str] | None = None) -> list[dict[str, Any]]:
    """Data rows of a report file: a totals row without a date and a metadata footer follow them."""
    reader = csv.reader(io.StringIO(text))
    header = next(reader, [])
    extra = check_header("dv360", header, COLUMNS) - {"Advertiser ID"}
    if drift is not None:
        drift |= extra
    index = {COLUMNS[name]: header.index(name) for name in COLUMNS}
    rows = []
    for record in reader:
        if not any(record):
            break  # the blank line before "Report Time:" and the rest of the footer
        if len(record) < len(header):
            raise ContractError("dv360", f"short row {record!r} (truncated file)")
        if not record[index["date"]]:
            continue  # totals
        rows.append(
            {
                "date": datetime.strptime(record[index["date"]], "%Y/%m/%d").date(),
                "account_id": account_id,
                "insertion_order_id": record[index["insertion_order_id"]],
                "insertion_order": record[index["insertion_order"]],
                "currency": record[index["currency"]],
                "impressions": int(record[index["impressions"]]),
                "clicks": int(record[index["clicks"]]),
                "revenue": Decimal(record[index["revenue"]]),
            }
        )
    else:
        # No footer: the download was cut, and the rows it lost would be deleted by the rewrite.
        raise ContractError("dv360", "report ends before its footer (truncated file)")
    return rows


class Dv360Collector(AccountCollector):
    name = "dv360"
    table = "bronze_dv360_io_daily"
    schema = SCHEMA
    amount_column = "revenue"
    natural_key = ("date", "insertion_order_id")

    def fetch_account(self, account: Account, start: date, end: date) -> list[dict[str, Any]]:
        # A local, so the narrowing to str holds inside the poll lambda.
        report_ref = account.report_id
        if not report_ref:
            raise ConfigError(f"dv360 account {account.account_id} has no report_id in the registry")
        report_id = self.api.run_query(report_ref, account.account_id, start, end)
        path = self.poll(lambda: self._ready(report_ref, report_id), f"dv360 report {report_id}")
        drift: set[str] = set()
        rows = parse_report(self.api.download(path), account.account_id, drift)
        self.observe_drift(drift)
        return rows

    def _ready(self, query_id: str, report_id: str) -> str | None:
        metadata = self.api.get_report(query_id, report_id)["metadata"]
        state = metadata["status"]["state"]
        if state == "FAILED":
            raise PlatformError(self.name, "FAILED", f"report {report_id}", transient=True)
        return metadata["googleCloudStoragePath"] if state == "DONE" else None
