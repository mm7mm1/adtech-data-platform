"""TikTok: campaign delivery per day from the integrated report, paged."""

from __future__ import annotations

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
    "conversions": "BIGINT",
}
# Rate limit and internal errors; 40001 (no permission) and the rest are permanent.
TRANSIENT_CODES = {40100, 50000, 50002}


def check_response(body: dict[str, Any]) -> dict[str, Any]:
    """Errors arrive as HTTP 200 with a non-zero `code`, so the status line says nothing."""
    code = body.get("code", "no code")
    if code != 0:
        raise PlatformError("tiktok", code, body.get("message", ""), transient=code in TRANSIENT_CODES)
    return body["data"]


def parse_row(item: dict[str, Any], account_id: str) -> dict[str, Any]:
    dims, metrics = item["dimensions"], item["metrics"]
    return {
        "date": date.fromisoformat(dims["stat_time_day"][:10]),  # "2026-12-01 00:00:00"
        "account_id": account_id,
        "campaign_id": dims["campaign_id"],
        "campaign_name": metrics["campaign_name"],
        "currency": metrics["currency"],
        "impressions": int(metrics.get("impressions", 0)),
        "clicks": int(metrics.get("clicks", 0)),
        "spend": float(metrics.get("spend", 0)),
        "conversions": int(metrics.get("conversion", 0)),
    }


class TikTokCollector(AccountCollector):
    name = "tiktok"
    table = "bronze_tiktok_campaign_daily"
    schema = SCHEMA

    def fetch_account(self, account: Account, start: date, end: date) -> list[dict[str, Any]]:
        rows, page = [], 1
        while True:
            data = check_response(
                self.api.integrated_report(account.account_id, start.isoformat(), end.isoformat(), page=page)
            )
            rows += [parse_row(item, account.account_id) for item in data["list"]]
            if page >= data["page_info"]["total_page"]:
                return rows
            page += 1
