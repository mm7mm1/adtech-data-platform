"""A simulated legacy warehouse next to the new one, with deliberate defects.

The legacy tables are derived from the new warehouse's bronze tables in the
conventions an older pipeline might have used: Google Ads cost kept in micros,
Meta account ids with their `act_` prefix and dates as text, TikTok dates as
timestamps, money as FLOAT64. Before any defect is injected, the two sides hold
the same facts in different shapes, so a clean reconciliation must PASS; that
is what proves the column mappings in pairs.toml are right.

Each defect stands for a failure mode a side-by-side run exists to catch. None
of them is a record of what happened in the production migration.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta

from adtech.warehouse import Warehouse

SCHEMA = "legacy"

LEGACY_TABLES = {
    "gads_campaign_stats": """
        SELECT date AS segment_date, CAST(account_id AS BIGINT) AS customer_id,
               CAST(campaign_id AS BIGINT) AS campaign_id, campaign_name, impressions, clicks,
               CAST(ROUND(cost * 1000000) AS BIGINT) AS cost_micros
        FROM bronze_google_ads_campaign_daily""",
    "fb_insights": """
        SELECT strftime(date, '%Y-%m-%d') AS date_start, 'act_' || account_id AS account_id, campaign_id,
               impressions, clicks, CAST(spend AS DOUBLE) AS spend
        FROM bronze_meta_campaign_daily""",
    "tt_report": """
        SELECT CAST(date AS TIMESTAMP) AS stat_time_day, account_id AS advertiser_id, campaign_id,
               impressions, clicks, CAST(spend AS DOUBLE) AS spend
        FROM bronze_tiktok_campaign_daily""",
    "dv360_io": """
        SELECT date AS report_date, account_id AS advertiser_id, insertion_order_id AS io_id,
               impressions, clicks, CAST(revenue AS DOUBLE) AS revenue_adv_currency
        FROM bronze_dv360_io_daily""",
    "cm_conversions": """
        SELECT date, CAST(account_id AS BIGINT) AS advertiser_id, campaign, activity,
               conversions AS total_conversions
        FROM bronze_cm360_conversions_daily""",
    "fx_daily": """
        SELECT date, currency, CAST(units_per_usd AS DOUBLE) AS rate FROM bronze_fx_rates_daily""",
}


@dataclass(frozen=True)
class Defect:
    pair: str
    what: str
    expect: str  # what the reconciliation should report


def build_legacy(wh: Warehouse) -> None:
    wh.execute(f"ATTACH IF NOT EXISTS ':memory:' AS {SCHEMA}")
    for table, select in LEGACY_TABLES.items():
        wh.execute(f"CREATE OR REPLACE TABLE {SCHEMA}.{table} AS {select}")


def inject_defects(wh: Warehouse, start: date, end: date) -> list[Defect]:
    """Break both sides in known ways; returns what was broken, so a test can demand each is found."""
    defects = []

    # The new pipeline lost one account-day: a skipped account that no retry or backfill filled.
    gads = wh.query(
        "SELECT account_id, date FROM bronze_google_ads_campaign_daily WHERE date BETWEEN ? AND ? "
        "ORDER BY date, account_id LIMIT 1",
        [start + timedelta(days=3), end],
    )[0]
    wh.execute(
        "DELETE FROM bronze_google_ads_campaign_daily WHERE account_id = ? AND date = ?",
        [gads["account_id"], gads["date"]],
    )
    defects.append(
        Defect(
            "google_ads_campaign_daily",
            f"account {gads['account_id']} lost {gads['date']} in the new table",
            "keys missing from the new table",
        )
    )

    # The legacy loader appended instead of replacing, and one day was loaded twice.
    meta_day = start + timedelta(days=5)
    wh.execute(
        f"INSERT INTO {SCHEMA}.fb_insights SELECT * FROM {SCHEMA}.fb_insights WHERE date_start = ?",
        [meta_day.isoformat()],
    )
    defects.append(
        Defect("meta_campaign_daily", f"legacy loaded {meta_day} twice", "duplicate keys in legacy, daily drift")
    )

    # Append-only legacy kept the first, immature number for the last day; the new
    # pipeline rewrote it when the platform restated it.
    wh.execute(
        f"UPDATE {SCHEMA}.tt_report SET spend = ROUND(spend * 0.82, 2) WHERE CAST(stat_time_day AS DATE) = ?", [end]
    )
    defects.append(
        Defect("tiktok_campaign_daily", f"legacy holds 82% of {end}'s spend", "spend differs beyond tolerance")
    )

    # FLOAT64 noise in legacy money: real, small, and inside the 0.01 tolerance.
    wh.execute(f"UPDATE {SCHEMA}.dv360_io SET revenue_adv_currency = revenue_adv_currency + 0.004")
    defects.append(
        Defect("dv360_io_daily", "legacy revenue off by 0.004 everywhere", "PASS, differences within tolerance")
    )

    # Legacy loaded a currency the new pipeline does not; the pair is non-critical.
    wh.execute(f"INSERT INTO {SCHEMA}.fx_daily SELECT date, 'GBP', 0.79 FROM {SCHEMA}.fx_daily WHERE currency = 'USD'")
    defects.append(Defect("fx_rates_daily", "legacy has GBP rates", "WARN only: keys missing, pair non-critical"))
    return defects
