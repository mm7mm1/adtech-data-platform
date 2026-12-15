"""Meta: campaign insights per day through an async report job."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date
from decimal import Decimal
from typing import Any

from adtech.collectors.base import AccountCollector
from adtech.collectors.contract import Contract, PageGuard
from adtech.errors import FailureClass, PlatformError
from adtech.registry import Account

SCHEMA = {
    "date": "DATE",
    "account_id": "VARCHAR",
    "campaign_id": "VARCHAR",
    "campaign_name": "VARCHAR",
    "currency": "VARCHAR",
    "impressions": "BIGINT",
    "clicks": "BIGINT",
    "spend": "DECIMAL(18,6)",
    "purchases": "BIGINT",
}

# One purchase is reported under several action types at once (pixel, app,
# omni-channel). Summing them counts it two or three times, so the first type
# present in this order is the number.
PURCHASE_PRIORITY = ("omni_purchase", "purchase", "offsite_conversion.fb_pixel_purchase")
CONTRACT = Contract(
    "meta",
    required=frozenset(
        {
            "date_start",
            "date_stop",
            "account_currency",
            "campaign_id",
            "campaign_name",
            "impressions",
            "clicks",
            "spend",
        }
    ),
    optional=frozenset({"actions"}),
)
# Graph API error codes: 190 is an invalid or expired token, 10 and 200-299 are permissions;
# 4, 17, 32 and 613 are rate limits; 1 and 2 are temporary errors on Meta's side.
AUTH_CODES = {10, 102, 190, *range(200, 300)}
RATE_LIMIT_CODES = {4, 17, 32, 613, 80000, 80004}  # 80000: Ads Insights business-use-case limit
TRANSIENT_CODES = {1, 2}


def api_error(code: int, message: str) -> PlatformError:
    if code in AUTH_CODES:
        return PlatformError("meta", code, message, kind=FailureClass.AUTH)
    if code in RATE_LIMIT_CODES:
        return PlatformError("meta", code, message, kind=FailureClass.RATE_LIMIT)
    if code in TRANSIENT_CODES:
        return PlatformError("meta", code, message, kind=FailureClass.TRANSIENT)
    return PlatformError("meta", code, message, kind=FailureClass.CONFIG)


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
        "impressions": int(item["impressions"]),
        "clicks": int(item["clicks"]),
        "spend": Decimal(item["spend"]),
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
        rows, after, guard = [], None, PageGuard(self.name)
        while True:
            page = self.api.job_results(run_id, after=after)
            self.check_contract(CONTRACT, page["data"])
            rows += [parse_row(item, account.account_id) for item in page["data"]]
            paging = page.get("paging", {})
            if "next" not in paging:
                return rows
            after = paging["cursors"]["after"]
            guard.next(after)

    def _finished(self, run_id: str) -> bool | None:
        status = self.api.job_status(run_id)["async_status"]
        if status in ("Job Failed", "Job Skipped"):
            # A failed job is resubmitted by the retry policy; it usually goes through.
            raise PlatformError(self.name, "job_failed", f"report {run_id}: {status}", transient=True)
        return True if status == "Job Completed" else None
