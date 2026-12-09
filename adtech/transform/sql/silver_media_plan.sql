SELECT
    plan_line_id,
    advertiser_name,
    platform,
    objective,
    flight_start,
    flight_end,
    DATEDIFF('day', flight_start, flight_end) + 1 AS flight_days,
    budget_usd,
    planned_impressions
FROM bronze_sheets_media_plan
