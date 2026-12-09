"""Google Ads: campaign delivery per day, paged search results."""

from __future__ import annotations

from datetime import date
from typing import Any

from adtech.collectors.base import AccountCollector
from adtech.registry import Account

SCHEMA = {
    "date": "DATE",
    "account_id": "VARCHAR",
    "campaign_id": "VARCHAR",
    "campaign_name": "VARCHAR",
    "currency": "VARCHAR",
    "impressions": "BIGINT",
    "clicks": "BIGINT",
    "cost": "DOUBLE",
    "conversions": "DOUBLE",
}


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
        "cost": int(metrics.get("costMicros", 0)) / 1_000_000,
        "conversions": float(metrics.get("conversions", 0.0)),
    }


class GoogleAdsCollector(AccountCollector):
    name = "google_ads"
    table = "bronze_google_ads_campaign_daily"
    schema = SCHEMA

    def fetch_account(self, account: Account, start: date, end: date) -> list[dict[str, Any]]:
        rows, token = [], None
        while True:
            page = self.api.search(account.account_id, start, end, page_token=token)
            rows += [parse_row(item, account.account_id) for item in page.get("results", [])]
            token = page.get("nextPageToken")
            if not token:
                return rows
