"""A deterministic synthetic ad-tech world: advertisers, their media plan, campaigns and daily delivery.

Every number comes from a stable hash of (seed, entity, date), so the same world
can be observed on different days and two runs see the same data. The world
also carries the traits of real platform data the pipeline is built around:

- the last days are restated upward as late events arrive, conversions for a
  week (`DELIVERY_MATURITY`, `CONVERSION_MATURITY`);
- campaigns are tied to media-plan lines only by a naming convention, and some
  campaigns break it or keep running after their flight;
- every account reports in its own currency, and the FX fixing skips weekends.
"""

from __future__ import annotations

import hashlib
import math
import random
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any

BRANDS = [
    ("NWR", "Northwind Retail", "USD"),
    ("BPT", "Bluepeak Telecom", "EUR"),
    ("LMP", "Lumen Pharma", "USD"),
    ("CRS", "Corsa Motors", "EUR"),
    ("HHM", "Hearth & Home", "PLN"),
    ("QFB", "Quickfox Bank", "USD"),
    ("ORB", "Orbit Travel", "EUR"),
    ("VLT", "Volta Energy", "PLN"),
]
BUYING_PLATFORMS = ("google_ads", "meta", "tiktok", "dv360")
PLATFORM_LABELS = {"google_ads": "Google Ads", "meta": "Meta", "tiktok": "TikTok", "dv360": "DV360", "cm360": "CM360"}
OBJECTIVES = ("Reach", "Traffic", "Conversions", "Video")

# Delivery economics per platform: CPM in USD, click-through rate, click-to-conversion rate.
ECONOMICS = {
    "google_ads": (4.0, 0.035, 0.05),
    "meta": (6.5, 0.012, 0.03),
    "tiktok": (5.0, 0.009, 0.02),
    "dv360": (3.2, 0.004, 0.01),
}
# Share of a day's final numbers a platform has reported `age` days later.
DELIVERY_MATURITY = {1: 0.82, 2: 0.97}
CONVERSION_MATURITY = {1: 0.55, 2: 0.75, 3: 0.86, 4: 0.93, 5: 0.97, 6: 0.99}
# Lines whose conversions the ad server (CM360 floodlight) counts; social
# platforms report their own conversions.
CM_TRACKED = ("google_ads", "dv360")
FX_UNITS_PER_USD = {"USD": 1.0, "EUR": 0.92, "PLN": 3.95}

ACCOUNT_ID_DIGITS = {"google_ads": 10, "meta": 15, "tiktok": 19, "dv360": 7, "cm360": 8}
CAMPAIGN_ID_DIGITS = {"google_ads": 11, "meta": 17, "tiktok": 19, "dv360": 8}


def stable_rng(*parts: object) -> random.Random:
    """A generator seeded by its arguments; unlike `hash()`, the same across processes."""
    digest = hashlib.sha256("|".join(map(str, parts)).encode()).digest()
    return random.Random(int.from_bytes(digest[:8], "big"))


def _digits(rng: random.Random, n: int) -> str:
    return str(rng.randint(1, 9)) + "".join(str(rng.randint(0, 9)) for _ in range(n - 1))


@dataclass(frozen=True)
class Advertiser:
    advertiser_id: str
    code: str
    name: str
    currency: str
    accounts: dict[str, str] = field(hash=False)  # platform -> account id


@dataclass(frozen=True)
class PlanLine:
    plan_line_id: str
    advertiser: Advertiser
    platform: str
    objective: str
    flight_start: date
    flight_end: date
    budget_usd: float
    planned_impressions: int

    @property
    def flight_days(self) -> int:
        return (self.flight_end - self.flight_start).days + 1


@dataclass(frozen=True)
class Campaign:
    campaign_id: str
    platform: str
    advertiser: Advertiser
    name: str
    start: date
    end: date
    daily_budget_usd: float
    plan_line: PlanLine | None = None

    @property
    def account_id(self) -> str:
        return self.advertiser.accounts[self.platform]


@dataclass(frozen=True)
class Delivery:
    impressions: int
    clicks: int
    cost_usd: float
    conversions: int

    def scaled(self, share: float) -> Delivery:
        return Delivery(
            round(self.impressions * share),
            round(self.clicks * share),
            round(self.cost_usd * share, 2),
            round(self.conversions * share),
        )


class World:
    def __init__(
        self, seed: int = 7, n_advertisers: int = 5, start: date = date(2026, 9, 1), end: date = date(2026, 12, 31)
    ):
        if not 1 <= n_advertisers <= len(BRANDS):
            raise ValueError(f"n_advertisers must be 1..{len(BRANDS)}")
        self.seed, self.start, self.end = seed, start, end
        self.advertisers = [self._advertiser(i, *BRANDS[i]) for i in range(n_advertisers)]
        self.plan_lines: list[PlanLine] = []
        self.campaigns: list[Campaign] = []
        for advertiser in self.advertisers:
            self._plan(advertiser)

    # -- construction ----------------------------------------------------------

    def _advertiser(self, index: int, code: str, name: str, currency: str) -> Advertiser:
        rng = stable_rng(self.seed, "advertiser", code)
        accounts = {p: _digits(rng, ACCOUNT_ID_DIGITS[p]) for p in (*BUYING_PLATFORMS, "cm360")}
        return Advertiser(f"ADV{index + 1:03d}", code, name, currency, accounts)

    def _plan(self, adv: Advertiser) -> None:
        rng = stable_rng(self.seed, "plan", adv.code)
        span = (self.end - self.start).days + 1
        # An always-on line per platform keeps every account delivering every day.
        lines = [
            (p, "AlwaysOn", self.start, self.end, float(rng.choice([9000, 15000, 24000]))) for p in BUYING_PLATFORMS
        ]
        for _ in range(rng.randint(2, 4)):
            begin = self.start + timedelta(days=rng.randint(0, span - 30))
            finish = min(begin + timedelta(days=rng.randint(14, 45)), self.end)
            lines.append(
                (
                    rng.choice(BUYING_PLATFORMS),
                    rng.choice(OBJECTIVES),
                    begin,
                    finish,
                    float(rng.choice([8000, 12000, 20000, 35000])),
                )
            )
        for platform, objective, begin, finish, budget in lines:
            cpm = ECONOMICS[platform][0]
            line = PlanLine(
                plan_line_id=f"PL{len(self.plan_lines) + 1:04d}",
                advertiser=adv,
                platform=platform,
                objective=objective,
                flight_start=begin,
                flight_end=finish,
                budget_usd=budget,
                planned_impressions=int(round(budget / cpm * 1000 * rng.uniform(0.9, 1.1), -3)),
            )
            self.plan_lines.append(line)
            self._campaigns_for(line, rng)
        if rng.random() < 0.7:
            # A test campaign the buyer named without a plan line.
            platform = rng.choice(BUYING_PLATFORMS)
            begin = self.start + timedelta(days=rng.randint(0, span - 20))
            self._add(
                adv,
                platform,
                f"{adv.code}_Test_{rng.choice(['Creative', 'Audience', 'Landing'])}",
                begin,
                begin + timedelta(days=rng.randint(5, 15)),
                rng.uniform(40, 90),
                None,
                rng,
            )
        if rng.random() < 0.4:
            # A typo in the plan line id: the convention is followed, the line does not exist.
            platform = rng.choice(BUYING_PLATFORMS)
            self._add(
                adv,
                platform,
                f"{adv.code}_{self.start.year}Q4_Traffic_PL{rng.randint(9000, 9999)}",
                self.start,
                self.end,
                rng.uniform(30, 60),
                None,
                rng,
            )

    def _campaigns_for(self, line: PlanLine, rng: random.Random) -> None:
        audiences = ["Prospecting", "Retargeting"][: rng.randint(1, 2)]
        quarter = (line.flight_start.month - 1) // 3 + 1
        for audience in audiences:
            name = f"{line.advertiser.code}_{line.flight_start.year}Q{quarter}_{line.objective}_{line.plan_line_id}"
            if len(audiences) > 1:
                name += f"_{audience}"
            daily = line.budget_usd / line.flight_days / len(audiences) * rng.uniform(0.85, 1.2)
            end = line.flight_end
            if line.objective != "AlwaysOn" and rng.random() < 0.25:
                end += timedelta(days=rng.randint(1, 3))  # nobody switched it off on time
            self._add(line.advertiser, line.platform, name, line.flight_start, min(end, self.end), daily, line, rng)

    def _add(self, adv, platform, name, start, end, daily, line, rng) -> None:
        self.campaigns.append(
            Campaign(
                campaign_id=_digits(rng, CAMPAIGN_ID_DIGITS[platform]),
                platform=platform,
                advertiser=adv,
                name=name,
                start=start,
                end=end,
                daily_budget_usd=round(daily, 2),
                plan_line=line,
            )
        )

    # -- lookups ---------------------------------------------------------------

    def advertiser_by_account(self, platform: str, account_id: str) -> Advertiser | None:
        return next((a for a in self.advertisers if a.accounts.get(platform) == account_id), None)

    def campaigns_on(self, platform: str, account_id: str) -> list[Campaign]:
        return [c for c in self.campaigns if c.platform == platform and c.account_id == account_id]

    def cm_campaigns(self, cm_advertiser_id: str) -> list[Campaign]:
        return [
            c for c in self.campaigns if c.platform in CM_TRACKED and c.advertiser.accounts["cm360"] == cm_advertiser_id
        ]

    def report_id(self, platform: str, account_id: str) -> str:
        return _digits(stable_rng(self.seed, "report", platform, account_id), 10)

    def registry_rows(self) -> list[dict[str, Any]]:
        return [
            {
                "platform": platform,
                "account_id": account_id,
                "account_name": f"{adv.name} | {PLATFORM_LABELS[platform]}",
                "advertiser_id": adv.advertiser_id,
                "advertiser_name": adv.name,
                "report_id": self.report_id(platform, account_id) if platform in ("dv360", "cm360") else None,
                "active": True,
            }
            for adv in self.advertisers
            for platform, account_id in adv.accounts.items()
        ]

    # -- numbers ---------------------------------------------------------------

    def delivery(self, campaign: Campaign, day: date) -> Delivery | None:
        """Final delivery of a campaign on a day, or None when it did not run."""
        if not campaign.start <= day <= campaign.end:
            return None
        rng = stable_rng(self.seed, "delivery", campaign.campaign_id, day.isoformat())
        cpm, ctr, cvr = ECONOMICS[campaign.platform]
        cost = campaign.daily_budget_usd * (0.8 if day.weekday() >= 5 else 1.0) * rng.uniform(0.75, 1.2)
        impressions = int(cost / (cpm * rng.uniform(0.85, 1.15)) * 1000)
        clicks = int(impressions * ctr * rng.uniform(0.8, 1.2))
        conversions = int(clicks * cvr * rng.uniform(0.5, 1.5))
        return Delivery(impressions, clicks, round(cost, 2), conversions)

    def reported(
        self, campaign: Campaign, day: date, today: date, maturity: dict[int, float] = DELIVERY_MATURITY
    ) -> Delivery | None:
        """What a platform answers for `day` when asked on `today`."""
        age = (today - day).days
        if age < 1:
            return None
        final = self.delivery(campaign, day)
        return final.scaled(maturity.get(age, 1.0)) if final else None

    def fx_fixing(self, currency: str, day: date) -> float | None:
        """The day's reference rate in units per USD; there is no fixing on weekends."""
        if day.weekday() >= 5:
            return None
        if currency == "USD":
            return 1.0
        noise = stable_rng(self.seed, "fx", currency, day.isoformat()).uniform(-0.004, 0.004)
        return round(FX_UNITS_PER_USD[currency] * (1 + 0.03 * math.sin(day.toordinal() / 23) + noise), 4)

    def spend_rate(self, currency: str, day: date) -> float:
        """The rate spend of `day` converts at: the last fixing on or before it."""
        while (rate := self.fx_fixing(currency, day)) is None:
            day -= timedelta(days=1)
        return rate

    def local_cost(self, campaign: Campaign, day: date, cost_usd: float) -> float:
        return round(cost_usd * self.spend_rate(campaign.advertiser.currency, day), 2)

    def plan_sheet(self) -> list[list[str]]:
        """The media plan as a planner keeps it in a spreadsheet, cells as text."""
        rows = [
            [
                "Plan line",
                "Advertiser",
                "Platform",
                "Objective",
                "Flight start",
                "Flight end",
                "Budget, USD",
                "Planned impressions",
            ]
        ]
        previous = None
        for line in self.plan_lines:
            if previous and previous != line.advertiser:
                rows.append([])  # planners leave a spacer row between clients
            previous = line.advertiser
            rows.append(
                [
                    line.plan_line_id,
                    line.advertiser.name,
                    PLATFORM_LABELS[line.platform],
                    line.objective,
                    line.flight_start.strftime("%d.%m.%Y"),
                    line.flight_end.strftime("%d.%m.%Y"),
                    f"{line.budget_usd:,.2f}",
                    f"{line.planned_impressions:,.0f}",
                ]
            )
        rows.append(
            [
                "",
                "Total",
                "",
                "",
                "",
                "",
                f"{sum(line.budget_usd for line in self.plan_lines):,.2f}",
                f"{sum(line.planned_impressions for line in self.plan_lines):,.0f}",
            ]
        )
        return rows
