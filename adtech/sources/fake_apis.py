"""In-process stand-ins for the platform APIs, serving the synthetic world.

Each one keeps the response shape and the quirks of the real API that its
collector has to handle: paging, async report jobs, CSV files wrapped in
preambles and totals, int64 counters sent as strings, metrics left out when
zero, errors returned inside an HTTP 200. Failures are scripted through a
`FaultInjector`, so tests and the demo can replay an incident exactly: errors
raised by calls, and mutations of the items a call returns (duplicates, a
renamed field, an empty answer, a late restatement).
"""

from __future__ import annotations

import csv
import io
import itertools
import math
from collections import Counter
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any

from adtech.context import days_between
from adtech.errors import PlatformError
from adtech.sources.synthetic import CONVERSION_MATURITY, Campaign, Delivery, World


@dataclass(frozen=True)
class Always:
    """A failure that does not go away on retry (lost access, a deleted report)."""

    error: BaseException


Items = list[dict[str, Any]]
Mutation = Callable[[Items], Items]


class FaultInjector:
    """Scripted failures: (api, key) -> errors raised by successive calls, or `Always(error)`;
    and (api, key) -> a mutation of the items every successful call returns."""

    def __init__(
        self,
        script: dict[tuple[str, str], list[BaseException] | Always] | None = None,
        mutations: dict[tuple[str, str], Mutation] | None = None,
    ):
        self._script = {k: v if isinstance(v, Always) else list(v) for k, v in (script or {}).items()}
        self._mutations = dict(mutations or {})
        self.calls: Counter = Counter()

    def check(self, api: str, key: str) -> None:
        self.calls[(api, key)] += 1
        planned = self._script.get((api, key))
        if isinstance(planned, Always):
            raise planned.error
        if planned:
            raise planned.pop(0)

    def mutate(self, api: str, key: str, items: Items) -> Items:
        mutation = self._mutations.get((api, key))
        return mutation([dict(i) for i in items]) if mutation else items


def duplicated(count: int = 3) -> Mutation:
    """The first `count` items sent again, as overlapping pages do."""
    return lambda items: items + [dict(i) for i in items[:count]]


def conflicting_duplicate(field_path: str) -> Mutation:
    """The first item sent again with another value in `field_path`: two versions of one record."""

    def mutate(items: Items) -> Items:
        if not items:
            return items
        copy = _set(items[0], field_path, lambda v: str(int(float(v)) + 1))
        return [*items, copy]

    return mutate


def renamed(field_path: str, new_name: str) -> Mutation:
    """A field renamed in every item, e.g. `metrics.spend` -> `metrics.cost`."""

    def mutate(items: Items) -> Items:
        out = []
        for item in items:
            item = _copy(item)
            *parents, leaf = field_path.split(".")
            node = item
            for key in parents:
                node = node[key]
            if leaf in node:
                node[new_name] = node.pop(leaf)
            out.append(item)
        return out

    return mutate


def added(field_name: str, value: Any) -> Mutation:
    """A new top-level field in every item: additive drift."""
    return lambda items: [{**i, field_name: value} for i in items]


def emptied() -> Mutation:
    """A successful answer with no items."""
    return lambda items: []


def restated(day: date, field_path: str, factor: float) -> Mutation:
    """The items of `day` with `field_path` multiplied: a late correction by the platform."""

    def mutate(items: Items) -> Items:
        out = []
        for item in items:
            when = item.get("date_start") or item.get("segments", {}).get("date")
            if when == day.isoformat():
                item = _set(item, field_path, lambda v: f"{float(v) * factor:.2f}")
            out.append(item)
        return out

    return mutate


def _copy(item: dict[str, Any]) -> dict[str, Any]:
    return {k: _copy(v) if isinstance(v, dict) else v for k, v in item.items()}


def _set(item: dict[str, Any], field_path: str, change: Callable[[Any], Any]) -> dict[str, Any]:
    item = _copy(item)
    *parents, leaf = field_path.split(".")
    node = item
    for key in parents:
        node = node[key]
    node[leaf] = change(node[leaf])
    return item


class _FakeApi:
    platform: str

    def __init__(self, world: World, today: date, faults: FaultInjector | None = None):
        self.world, self.today = world, today
        self.faults = faults or FaultInjector()
        self._ids = itertools.count(1)

    def _require_account(self, account_id: str) -> None:
        if self.world.advertiser_by_account(self.platform, account_id) is None:
            raise PlatformError(self.platform, 403, f"no access to account {account_id}")

    def _delivery(
        self, campaigns: list[Campaign], start: date, end: date, maturity: dict[int, float] | None = None
    ) -> Iterator[tuple[date, Campaign, Delivery]]:
        for campaign in campaigns:
            for day in days_between(start, end):
                if maturity:
                    reported = self.world.reported(campaign, day, self.today, maturity)
                else:
                    reported = self.world.reported(campaign, day, self.today)
                if reported:
                    yield day, campaign, reported

    def _account_delivery(self, account_id: str, start: date, end: date):
        return self._delivery(self.world.campaigns_on(self.platform, account_id), start, end)


class GoogleAdsApi(_FakeApi):
    platform = "google_ads"
    page_size = 25

    def search(self, customer_id: str, start: date, end: date, page_token: str | None = None) -> dict:
        self.faults.check(self.platform, customer_id)
        self._require_account(customer_id)
        results = []
        for day, campaign, d in self._account_delivery(customer_id, start, end):
            metrics: dict[str, str | float] = {
                "impressions": str(d.impressions),
                "clicks": str(d.clicks),
                "costMicros": str(round(self.world.local_cost(campaign, day, d.cost_usd) * 1_000_000)),
                "conversions": float(d.conversions),
            }
            results.append(
                {
                    "customer": {"id": customer_id, "currencyCode": campaign.advertiser.currency},
                    "campaign": {"id": campaign.campaign_id, "name": campaign.name},
                    "segments": {"date": day.isoformat()},
                    "metrics": {k: v for k, v in metrics.items() if float(v) != 0},
                }
            )
        results = self.faults.mutate(self.platform, customer_id, results)
        offset = int(page_token or 0)
        response: dict[str, Any] = {"results": results[offset : offset + self.page_size]}
        if offset + self.page_size < len(results):
            response["nextPageToken"] = str(offset + self.page_size)
        return response


class MetaApi(_FakeApi):
    platform = "meta"
    page_size = 25
    polls_until_done = 2

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._jobs: dict[str, dict] = {}

    def start_insights(self, account_ref: str, since: date, until: date) -> str:
        if not account_ref.startswith("act_"):
            raise PlatformError(self.platform, 100, "invalid parameter: ad account id must be act_<ID>")
        account_id = account_ref.removeprefix("act_")
        self.faults.check(self.platform, account_id)
        self._require_account(account_id)
        rows = []
        for day, campaign, d in self._account_delivery(account_id, since, until):
            actions = [{"action_type": "link_click", "value": str(d.clicks)}]
            if d.conversions:
                # The same purchase is reported under the pixel type and again as omni_purchase.
                actions += [
                    {"action_type": "offsite_conversion.fb_pixel_purchase", "value": str(d.conversions)},
                    {"action_type": "omni_purchase", "value": str(d.conversions)},
                ]
            rows.append(
                {
                    "date_start": day.isoformat(),
                    "date_stop": day.isoformat(),
                    "account_currency": campaign.advertiser.currency,
                    "campaign_id": campaign.campaign_id,
                    "campaign_name": campaign.name,
                    "impressions": str(d.impressions),
                    "clicks": str(d.clicks),
                    "spend": f"{self.world.local_cost(campaign, day, d.cost_usd):.2f}",
                    "actions": actions,
                }
            )
        run_id = str(next(self._ids))
        self._jobs[run_id] = {"rows": self.faults.mutate(self.platform, account_id, rows), "polls": 0}
        return run_id

    def job_status(self, run_id: str) -> dict:
        job = self._jobs[run_id]
        job["polls"] += 1
        done = job["polls"] >= self.polls_until_done
        return {
            "id": run_id,
            "async_status": "Job Completed" if done else "Job Running",
            "async_percent_completion": 100 if done else 50,
        }

    def job_results(self, run_id: str, after: str | None = None) -> dict:
        rows = self._jobs[run_id]["rows"]
        offset = int(after or 0)
        paging: dict[str, Any] = {"cursors": {"after": str(offset + self.page_size)}}
        if offset + self.page_size < len(rows):
            paging["next"] = f"https://graph.invalid/{run_id}/insights?after={offset + self.page_size}"
        return {"data": rows[offset : offset + self.page_size], "paging": paging}


class TikTokApi(_FakeApi):
    platform = "tiktok"
    page_size = 20

    def integrated_report(self, advertiser_id: str, start_date: str, end_date: str, page: int = 1) -> dict:
        try:
            self.faults.check(self.platform, advertiser_id)
            self._require_account(advertiser_id)
        except PlatformError as exc:
            # The real API answers errors with HTTP 200 and a non-zero code in the body.
            code = 40001 if exc.status == 403 else exc.status
            return {"code": code, "message": exc.message, "request_id": f"req-{next(self._ids)}", "data": {}}
        rows = [
            {
                "dimensions": {"campaign_id": c.campaign_id, "stat_time_day": f"{day.isoformat()} 00:00:00"},
                "metrics": {
                    "campaign_name": c.name,
                    "currency": c.advertiser.currency,
                    "spend": f"{self.world.local_cost(c, day, d.cost_usd):.2f}",
                    "impressions": str(d.impressions),
                    "clicks": str(d.clicks),
                    "conversion": str(d.conversions),
                },
            }
            for day, c, d in self._account_delivery(
                advertiser_id, date.fromisoformat(start_date), date.fromisoformat(end_date)
            )
        ]
        rows = self.faults.mutate(self.platform, advertiser_id, rows)
        total_page = max(1, math.ceil(len(rows) / self.page_size))
        chunk = rows[(page - 1) * self.page_size : page * self.page_size]
        return {
            "code": 0,
            "message": "OK",
            "request_id": f"req-{next(self._ids)}",
            "data": {
                "list": chunk,
                "page_info": {
                    "page": page,
                    "page_size": self.page_size,
                    "total_number": len(rows),
                    "total_page": total_page,
                },
            },
        }


class Dv360Api(_FakeApi):
    platform = "dv360"
    polls_until_done = 3
    _STATES = ("QUEUED", "RUNNING", "DONE")

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._reports: dict[str, dict] = {}

    def run_query(self, query_id: str, advertiser_id: str, start: date, end: date) -> str:
        self.faults.check(self.platform, advertiser_id)
        self._require_account(advertiser_id)
        report_id = f"{query_id}-{next(self._ids)}"
        self._reports[report_id] = {"csv": self._csv(advertiser_id, start, end), "polls": 0}
        return report_id

    def get_report(self, query_id: str, report_id: str) -> dict:
        report = self._reports[report_id]
        report["polls"] += 1
        state = self._STATES[min(report["polls"], self.polls_until_done) - 1]
        metadata: dict[str, Any] = {"status": {"state": state}}
        if state == "DONE":
            metadata["googleCloudStoragePath"] = f"https://storage.invalid/dv360/{report_id}.csv"
        return {"key": {"queryId": query_id, "reportId": report_id}, "metadata": metadata}

    def download(self, path: str) -> str:
        return self._reports[path.rsplit("/", 1)[1].removesuffix(".csv")]["csv"]

    def _csv(self, advertiser_id: str, start: date, end: date) -> str:
        out = io.StringIO()
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(
            [
                "Date",
                "Advertiser ID",
                "Insertion Order",
                "Insertion Order ID",
                "Advertiser Currency",
                "Impressions",
                "Clicks",
                "Revenue (Adv Currency)",
            ]
        )
        totals = [0, 0, 0.0]
        for day, c, d in self._account_delivery(advertiser_id, start, end):
            revenue = self.world.local_cost(c, day, d.cost_usd)
            writer.writerow(
                [
                    day.strftime("%Y/%m/%d"),
                    advertiser_id,
                    c.name,
                    c.campaign_id,
                    c.advertiser.currency,
                    d.impressions,
                    d.clicks,
                    f"{revenue:.2f}",
                ]
            )
            totals = [totals[0] + d.impressions, totals[1] + d.clicks, totals[2] + revenue]
        writer.writerow(["", "", "", "", "", totals[0], totals[1], f"{totals[2]:.2f}"])
        writer.writerow([])
        writer.writerow(["Report Time:", f"{self.today:%Y/%m/%d} 07:01 GMT"])
        writer.writerow(["Date Range:", f"{start:%Y/%m/%d} to {end:%Y/%m/%d}"])
        writer.writerow(["Group By:", "Date, Insertion Order"])
        return out.getvalue()


class Cm360Api(_FakeApi):
    platform = "cm360"
    polls_until_done = 2

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._files: dict[str, dict] = {}

    def run_report(self, report_id: str, advertiser_id: str, start: date, end: date) -> str:
        self.faults.check(self.platform, advertiser_id)
        self._require_account(advertiser_id)
        file_id = str(next(self._ids))
        self._files[file_id] = {"csv": self._csv(advertiser_id, start, end), "polls": 0}
        return file_id

    def get_file(self, report_id: str, file_id: str) -> dict:
        file = self._files[file_id]
        file["polls"] += 1
        done = file["polls"] >= self.polls_until_done
        return {"id": file_id, "reportId": report_id, "status": "REPORT_AVAILABLE" if done else "PROCESSING"}

    def download(self, report_id: str, file_id: str) -> str:
        return self._files[file_id]["csv"]

    def _csv(self, advertiser_id: str, start: date, end: date) -> str:
        out = io.StringIO()
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(["Conversions by campaign"])
        writer.writerow([])
        writer.writerow(["Report Time:", f"{self.today:%Y-%m-%d} 07:00:00 UTC"])
        writer.writerow(["Date Range:", f"{start:%Y-%m-%d} - {end:%Y-%m-%d}"])
        writer.writerow([])
        writer.writerow(["Report Fields"])
        writer.writerow(
            [
                "Date",
                "Advertiser ID",
                "Campaign",
                "Activity",
                "Total Conversions",
                "Click-through Conversions",
                "View-through Conversions",
            ]
        )
        totals = [0, 0, 0]
        campaigns = self.world.cm_campaigns(advertiser_id)
        for day, c, d in self._delivery(campaigns, start, end, CONVERSION_MATURITY):
            purchases = round(d.conversions * 0.3)
            for activity, count in (("Lead", d.conversions - purchases), ("Purchase", purchases)):
                if count:
                    click = round(count * 0.4)
                    writer.writerow([day.isoformat(), advertiser_id, c.name, activity, count, click, count - click])
                    totals = [totals[0] + count, totals[1] + click, totals[2] + count - click]
        writer.writerow(["Grand Total:", "", "", "", *totals])
        return out.getvalue()


class SheetsApi(_FakeApi):
    platform = "sheets"

    def values(self, spreadsheet_id: str, range_: str) -> dict:
        self.faults.check(self.platform, spreadsheet_id)
        # The API drops trailing empty cells, so rows come back of uneven length.
        rows = []
        for row in self.world.plan_sheet():
            while row and row[-1] == "":
                row = row[:-1]
            rows.append(row)
        return {"range": range_, "majorDimension": "ROWS", "values": rows}


class FxApi(_FakeApi):
    platform = "fx"

    def daily(self, day: date) -> dict:
        """Rates of `day`; a day without a fixing is answered with the last one, under its own date."""
        self.faults.check(self.platform, day.isoformat())
        fixing_day = day
        while self.world.fx_fixing("EUR", fixing_day) is None:
            fixing_day -= timedelta(days=1)
        currencies = sorted({a.currency for a in self.world.advertisers} | {"USD"})
        return {
            "base": "USD",
            "date": fixing_day.isoformat(),
            "rates": {c: self.world.fx_fixing(c, fixing_day) for c in currencies},
        }


@dataclass
class Platforms:
    google_ads: GoogleAdsApi
    meta: MetaApi
    tiktok: TikTokApi
    dv360: Dv360Api
    cm360: Cm360Api
    sheets: SheetsApi
    fx: FxApi

    @classmethod
    def fake(cls, world: World, today: date, faults: FaultInjector | None = None) -> Platforms:
        faults = faults or FaultInjector()
        return cls(
            google_ads=GoogleAdsApi(world, today, faults),
            meta=MetaApi(world, today, faults),
            tiktok=TikTokApi(world, today, faults),
            dv360=Dv360Api(world, today, faults),
            cm360=Cm360Api(world, today, faults),
            sheets=SheetsApi(world, today, faults),
            fx=FxApi(world, today, faults),
        )
