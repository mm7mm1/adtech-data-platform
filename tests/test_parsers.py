from datetime import date
from decimal import Decimal

import pytest

from adtech.collectors import cm360, dv360, google_ads, meta, tiktok
from adtech.collectors.media_plan import PlanError, parse_plan
from adtech.errors import ContractError, PlatformError
from adtech.registry import Account
from adtech.sources.fake_apis import SheetsApi


def test_google_ads_converts_micros_and_fills_omitted_metrics():
    row = google_ads.parse_row(
        {
            "customer": {"currencyCode": "EUR"},
            "campaign": {"id": "123", "name": "NWR_2026Q4_Reach_PL0001"},
            "segments": {"date": "2026-11-02"},
            "metrics": {"impressions": "1500", "costMicros": "12345678"},
        },
        "999",
    )
    assert row["date"] == date(2026, 11, 2)
    assert row["cost"] == Decimal("12.345678")  # exact: micros never pass through a float
    assert row["clicks"] == 0 and row["conversions"] == 0.0


@pytest.mark.parametrize(
    "actions, expected",
    [
        (
            [
                {"action_type": "offsite_conversion.fb_pixel_purchase", "value": "3"},
                {"action_type": "omni_purchase", "value": "3"},
            ],
            3,
        ),
        ([{"action_type": "offsite_conversion.fb_pixel_purchase", "value": "2"}], 2),
        ([{"action_type": "link_click", "value": "40"}], 0),
        (None, 0),
    ],
)
def test_meta_counts_a_purchase_once_whatever_types_report_it(actions, expected):
    assert meta.purchases(actions) == expected


def test_meta_row_keeps_the_bare_account_id():
    row = meta.parse_row(
        {
            "date_start": "2026-11-02",
            "campaign_id": "1",
            "campaign_name": "x",
            "account_currency": "USD",
            "impressions": "10",
            "clicks": "1",
            "spend": "4.20",
        },
        "555",
    )
    assert row["account_id"] == "555" and row["spend"] == Decimal("4.20") and row["purchases"] == 0


def test_tiktok_error_inside_a_200_raises_with_its_code():
    with pytest.raises(PlatformError) as caught:
        tiktok.check_response({"code": 40100, "message": "too many requests", "data": {}})
    assert caught.value.status == 40100 and caught.value.transient
    with pytest.raises(PlatformError) as caught:
        tiktok.check_response({"code": 40001, "message": "no permission", "data": {}})
    assert not caught.value.transient


def test_tiktok_row_takes_the_date_from_the_timestamp():
    row = tiktok.parse_row(
        {
            "dimensions": {"campaign_id": "7", "stat_time_day": "2026-11-02 00:00:00"},
            "metrics": {
                "campaign_name": "x",
                "currency": "PLN",
                "spend": "1.50",
                "impressions": "100",
                "clicks": "2",
                "conversion": "1",
            },
        },
        "42",
    )
    assert row["date"] == date(2026, 11, 2) and row["spend"] == Decimal("1.50") and row["conversions"] == 1


DV360_REPORT = """Date,Advertiser ID,Insertion Order,Insertion Order ID,Advertiser Currency,Impressions,Clicks,Revenue (Adv Currency)
2026/11/01,7001,NWR_2026Q4_Video_PL0003,88,EUR,1000,4,3.20
2026/11/02,7001,NWR_2026Q4_Video_PL0003,88,EUR,1200,5,3.90
,,,,,2200,9,7.10

Report Time:,2026/11/03 07:01 GMT
Date Range:,2026/11/01 to 2026/11/02
"""  # noqa: E501 - the header row stays one CSV line, as DV360 sends it


def test_dv360_report_skips_totals_and_footer():
    rows = dv360.parse_report(DV360_REPORT, "7001")
    assert [r["date"] for r in rows] == [date(2026, 11, 1), date(2026, 11, 2)]
    assert rows[1]["revenue"] == Decimal("3.90") and rows[1]["insertion_order_id"] == "88"


def test_dv360_report_without_a_column_is_rejected():
    with pytest.raises(ValueError, match="Revenue"):
        dv360.parse_report("Date,Impressions\n2026/11/01,1\n", "7001")


CM360_REPORT = """Conversions by campaign

Report Time:,2026-11-03 07:00:00 UTC
Date Range:,2026-10-27 - 2026-11-02

Report Fields
Date,Advertiser ID,Campaign,Activity,Total Conversions,Click-through Conversions,View-through Conversions
2026-11-01,5001,NWR_2026Q4_Reach_PL0001,Lead,5,2,3
2026-11-01,5001,NWR_2026Q4_Reach_PL0001,Purchase,1,1,0
Grand Total:,,,,6,3,3
"""


def test_cm360_report_reads_only_between_preamble_and_grand_total():
    rows = cm360.parse_report(CM360_REPORT, "5001")
    assert [(r["activity"], r["conversions"]) for r in rows] == [("Lead", 5.0), ("Purchase", 1.0)]


def test_cm360_report_without_the_fields_marker_is_rejected():
    with pytest.raises(ValueError, match="Report Fields"):
        cm360.parse_report("Date,Campaign\n2026-11-01,x\n", "5001")


HEADER = [
    "Plan line",
    "Advertiser",
    "Platform",
    "Objective",
    "Flight start",
    "Flight end",
    "Budget, USD",
    "Planned impressions",
]


def test_plan_sheet_of_the_world_parses_whole(world):
    values = SheetsApi(world, date(2026, 11, 1)).values("plan", "A1:H")["values"]
    rows = parse_plan(values)
    assert [r["plan_line_id"] for r in rows] == [line.plan_line_id for line in world.plan_lines]
    assert rows[0]["budget_usd"] == world.plan_lines[0].budget_usd


def test_plan_columns_are_found_by_header():
    moved = [HEADER[1], HEADER[0], *HEADER[2:]]
    rows = parse_plan([moved, ["Acme", "PL0001", "Meta", "Reach", "01.11.2026", "30.11.2026", "1,000.00", "250,000"]])
    assert rows[0]["plan_line_id"] == "PL0001" and rows[0]["planned_impressions"] == 250_000


def test_plan_with_bad_rows_fails_whole_and_names_them():
    values = [
        HEADER,
        ["PL0001", "Acme", "Meta", "Reach", "01.11.2026", "30.11.2026", "1,000.00", "250,000"],
        [],
        ["PL0002", "Acme", "Snapchat", "Reach", "01.11.2026", "30.11.2026", "1,000.00", "250,000"],
        ["PL0001", "Acme", "Meta", "Reach", "01.11.2026", "30.11.2026", "1,000.00", "250,000"],
        ["PL0003", "Acme", "TikTok", "Reach", "30.11.2026", "01.11.2026", "1,000.00", "250,000"],
        ["", "Total", "", "", "", "", "3,000.00"],
    ]
    with pytest.raises(PlanError) as caught:
        parse_plan(values)
    message = str(caught.value)
    assert "row 4: unknown platform 'Snapchat'" in message
    assert "row 5: PL0001 repeats row 2" in message
    assert "row 6: flight ends before it starts" in message


def plan_with(budget, impressions="250,000"):
    return [HEADER, ["PL0001", "Acme", "Meta", "Reach", "01.11.2026", "30.11.2026", budget, impressions]]


@pytest.mark.parametrize("text", ["24000", "24000.00", "24,000.00", "24 000.00", "24\u00a0000.00", " 24,000.0 "])
def test_a_plan_number_in_the_sheets_format_is_read(text):
    assert parse_plan(plan_with(text))[0]["budget_usd"] == 24000


@pytest.mark.parametrize(
    "text",
    [
        "24 000,00",
        "24\u00a0000,00",
        "24.000,00",
        "24000,00",
        "24,00",
        "24.000",
        "2,4000",
        "1,000 000",
        "1e5",
        "NaN",
        "-5",
    ],
)
def test_a_plan_number_that_could_mean_another_is_a_bad_row(text):
    with pytest.raises(PlanError, match="row 2: .*is not a number"):
        parse_plan(plan_with(text))


def test_planned_impressions_are_whole():
    with pytest.raises(PlanError, match="not a whole number"):
        parse_plan(plan_with("1,000.00", "250000.5"))


def test_plan_without_a_column_is_rejected():
    with pytest.raises(PlanError, match="Budget, USD"):
        parse_plan([[h for h in HEADER if h != "Budget, USD"]])


def test_a_truncated_dv360_report_is_rejected():
    head = DV360_REPORT.split("\n\n")[0]  # data rows only: the footer never arrived
    with pytest.raises(ContractError, match="truncated"):
        dv360.parse_report(head.rsplit("\n", 1)[0], "7001")


def test_a_truncated_cm360_report_is_rejected():
    cut = CM360_REPORT.split("Grand Total:")[0]
    with pytest.raises(ContractError, match="truncated"):
        cm360.parse_report(cut, "5001")


class _PageOneForever:
    """A TikTok API that ignores `page` and serves page 1 of 3 every time."""

    def integrated_report(self, advertiser_id, start, end, page=1):
        items = [
            {
                "dimensions": {"campaign_id": c, "stat_time_day": "2026-12-01 00:00:00"},
                "metrics": {
                    "campaign_name": c,
                    "currency": "USD",
                    "spend": "1.00",
                    "impressions": "10",
                    "clicks": "1",
                    "conversion": "0",
                },
            }
            for c in ("c1", "c2")
        ]
        return {"code": 0, "data": {"list": items, "page_info": {"total_page": 3, "total_number": 6}}}


def test_tiktok_pages_that_never_advance_break_the_contract():
    collector = tiktok.TikTokCollector(None, _PageOneForever(), sleep=lambda s: None)
    account = Account("tiktok", "a", "a", "x", "x")
    with pytest.raises(ContractError, match="page 2 repeats"):
        collector.fetch_account(account, date(2026, 12, 1), date(2026, 12, 1))
