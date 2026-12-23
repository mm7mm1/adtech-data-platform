"""Google Ads: campaign delivery per day, paged search results."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Any

from adtech.collectors.base import AccountCollector
from adtech.collectors.contract import Contract, PageGuard
from adtech.registry import Account

SCHEMA = {
    "date": "DATE",
    "account_id": "VARCHAR",
    "campaign_id": "VARCHAR",
    "campaign_name": "VARCHAR",
    "currency": "VARCHAR",
    "impressions": "BIGINT",
    "clicks": "BIGINT",
    "cost": "DECIMAL(18,6)",
    "conversions": "DOUBLE",
}

MICROS = Decimal(1_000_000)
METRICS = ("impressions", "clicks", "costMicros", "conversions")
# The query asks for these metrics only, so an unknown key under `metrics` means one we read was
# renamed: with zero metrics left out, a renamed costMicros would otherwise load as zero cost.
CONTRACT = Contract(
    "google_ads",
    required=frozenset({"customer.currencyCode", "campaign.id", "campaign.name", "segments.date"}),
    optional=frozenset(
        {"customer.id", "customer.resourceName", "campaign.resourceName", *(f"metrics.{m}" for m in METRICS)}
    ),
    strict=frozenset({"metrics"}),
)


def parse_row(item: dict[str, Any], account_id: str) -> dict[str, Any]:
    # The REST API leaves out a metric whose value is zero and sends int64 values as strings.
    metrics = item.get("metrics", {})
    return {
        "date": date.fromisoformat(item["segments"]["date"]),
        "account_id": account_id,
        "campaign_id": str(item["campaign"]["id"]),
        "campaign_name": item["campaign"]["name"],
        "currency": item["customer"]["currencyCode"],
        "impressions": int(metrics.get("impressions", 0)),
        "clicks": int(metrics.get("clicks", 0)),
        "cost": Decimal(int(metrics.get("costMicros", 0))) / MICROS,
        "conversions": float(metrics.get("conversions", 0.0)),
    }


class GoogleAdsCollector(AccountCollector):
    name = "google_ads"
    table = "bronze_google_ads_campaign_daily"
    schema = SCHEMA
    amount_column = "cost"

    def fetch_account(self, account: Account, start: date, end: date) -> list[dict[str, Any]]:
        rows, token, guard = [], None, PageGuard(self.name)
        while True:
            page = self.api.search(account.account_id, start, end, page_token=token)
            items = page.get("results", [])
            self.check_contract(CONTRACT, items)
            rows += [parse_row(item, account.account_id) for item in items]
            token = page.get("nextPageToken")
            if not token:
                return rows
            guard.next(token)
