"""TikTok: campaign delivery per day from the integrated report, paged."""

from __future__ import annotations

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
    "conversions": "BIGINT",
}
# Error codes inside the 200: 40100 is the rate limit, 5000x internal errors, 40001/40002/40105
# missing permission or an invalid token; the rest are permanent request errors.
RATE_LIMIT_CODES = {40100}
TRANSIENT_CODES = {50000, 50002}
AUTH_CODES = {40001, 40002, 40105}
CONTRACT = Contract(
    "tiktok",
    required=frozenset(
        {
            "dimensions.campaign_id",
            "dimensions.stat_time_day",
            *(f"metrics.{m}" for m in ("campaign_name", "currency", "spend", "impressions", "clicks", "conversion")),
        }
    ),
)


def check_response(body: dict[str, Any]) -> dict[str, Any]:
    """Errors arrive as HTTP 200 with a non-zero `code`, so the status line says nothing."""
    code = body.get("code", "no code")
    if code != 0:
        if code in RATE_LIMIT_CODES:
            kind = FailureClass.RATE_LIMIT
        elif code in TRANSIENT_CODES:
            kind = FailureClass.TRANSIENT
        elif code in AUTH_CODES:
            kind = FailureClass.AUTH
        else:
            kind = FailureClass.CONFIG
        raise PlatformError("tiktok", code, body.get("message", ""), kind=kind)
    return body["data"]


def parse_row(item: dict[str, Any], account_id: str) -> dict[str, Any]:
    dims, metrics = item["dimensions"], item["metrics"]
    return {
        "date": date.fromisoformat(dims["stat_time_day"][:10]),  # "2026-12-01 00:00:00"
        "account_id": account_id,
        "campaign_id": dims["campaign_id"],
        "campaign_name": metrics["campaign_name"],
        "currency": metrics["currency"],
        "impressions": int(metrics["impressions"]),
        "clicks": int(metrics["clicks"]),
        "spend": Decimal(metrics["spend"]),
        "conversions": int(metrics["conversion"]),
    }


class TikTokCollector(AccountCollector):
    name = "tiktok"
    table = "bronze_tiktok_campaign_daily"
    schema = SCHEMA

    def fetch_account(self, account: Account, start: date, end: date) -> list[dict[str, Any]]:
        rows, page, guard = [], 1, PageGuard(self.name)
        while True:
            data = check_response(
                self.api.integrated_report(account.account_id, start.isoformat(), end.isoformat(), page=page)
            )
            self.check_contract(CONTRACT, data["list"])
            rows += [parse_row(item, account.account_id) for item in data["list"]]
            if page >= data["page_info"]["total_page"]:
                return rows
            page += 1
            guard.next(page)
