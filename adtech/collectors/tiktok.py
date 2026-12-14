"""TikTok: campaign delivery per day from the integrated report, paged."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Any

from adtech.collectors.base import AccountCollector
from adtech.collectors.contract import Contract, PageGuard
from adtech.errors import ContractError, FailureClass, PlatformError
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
        # Page numbers never repeat, so PageGuard cannot see an API that ignores `page` and serves
        # page 1 again: the dedupe would drop the copies and the window rewrite would delete every
        # campaign on the pages never served. A repeated page and a short total both fail instead.
        served: set[tuple[str, ...]] = set()
        while True:
            data = check_response(
                self.api.integrated_report(account.account_id, start.isoformat(), end.isoformat(), page=page)
            )
            self.check_contract(CONTRACT, data["list"])
            parsed = [parse_row(item, account.account_id) for item in data["list"]]
            keys = tuple(sorted(str([r[k] for k in self.natural_key]) for r in parsed))
            if keys and keys in served:
                raise ContractError(self.name, f"page {page} repeats an earlier page")
            served.add(keys)
            rows += parsed
            if page >= data["page_info"]["total_page"]:
                expected = data["page_info"]["total_number"]
                if len(rows) != expected:
                    raise ContractError(self.name, f"report promised {expected} rows, pages held {len(rows)}")
                return rows
            page += 1
            guard.next(page)
