"""Meta: campaign insights per day through an async report job."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date
from typing import Any

from adtech.collectors.base import AccountCollector
from adtech.errors import PlatformError
from adtech.registry import Account

SCHEMA = {
    "date": "DATE",
    "account_id": "VARCHAR",
    "campaign_id": "VARCHAR",
    "campaign_name": "VARCHAR",
    "currency": "VARCHAR",
    "impressions": "BIGINT",
    "clicks": "BIGINT",
    "spend": "DOUBLE",
    "purchases": "BIGINT",
}

# One purchase is reported under several action types at once (pixel, app,
# omni-channel). Summing them counts it two or three times, so the first type
# present in this order is the number.
PURCHASE_PRIORITY = ("omni_purchase", "purchase", "offsite_conversion.fb_pixel_purchase")


def purchases(actions: Iterable[dict[str, str]] | None) -> int:
    by_type = {a["action_type"]: a["value"] for a in actions or []}
    for action_type in PURCHASE_PRIORITY:
        if action_type in by_type:
            return int(float(by_type[action_type]))
    return 0


def parse_row(item: dict[str, Any], account_id: str) -> dict[str, Any]:
    return {
        "date": date.fromisoformat(item["date_start"]),
        "account_id": account_id,
        "campaign_id": item["campaign_id"],
        "campaign_name": item["campaign_name"],
        "currency": item["account_currency"],
        "impressions": int(item.get("impressions", 0)),
        "clicks": int(item.get("clicks", 0)),
        "spend": float(item.get("spend", 0)),
        "purchases": purchases(item.get("actions")),
    }


class MetaCollector(AccountCollector):
    name = "meta"
    table = "bronze_meta_campaign_daily"
    schema = SCHEMA

    def fetch_account(self, account: Account, start: date, end: date) -> list[dict[str, Any]]:
        # The registry keeps the bare id; the API wants it with the act_ prefix.
        run_id = self.api.start_insights(f"act_{account.account_id}", start, end)
        self.poll(lambda: self._finished(run_id), f"meta report {run_id}")
        rows, after = [], None
        while True:
            page = self.api.job_results(run_id, after=after)
            rows += [parse_row(item, account.account_id) for item in page["data"]]
            paging = page.get("paging", {})
            if "next" not in paging:
                return rows
            after = paging["cursors"]["after"]

    def _finished(self, run_id: str) -> bool | None:
        status = self.api.job_status(run_id)["async_status"]
        if status in ("Job Failed", "Job Skipped"):
            # A failed job is resubmitted by the retry policy; it usually goes through.
            raise PlatformError(self.name, "job_failed", f"report {run_id}: {status}", transient=True)
        return True if status == "Job Completed" else None
