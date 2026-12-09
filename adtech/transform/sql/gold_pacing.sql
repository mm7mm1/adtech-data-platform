-- Every plan line against its budget as of the run date. Expected spend is
-- linear over the flight; `elapsed_days` counts complete days only, since the
-- run date itself has not been delivered yet.
WITH delivered AS (
    SELECT plan_line_id,
           SUM(cost_usd) AS spent_usd,
           SUM(impressions) AS impressions,
           SUM(clicks) AS clicks,
           SUM(conversions) AS conversions
    FROM gold_plan_line_daily
    GROUP BY plan_line_id
),
lines AS (
    SELECT *,
           LEAST(GREATEST(DATEDIFF('day', flight_start, {as_of}), 0), flight_days) AS elapsed_days
    FROM silver_media_plan
),
paced AS (
    SELECT
        l.plan_line_id, l.advertiser_name, l.platform, l.objective,
        l.flight_start, l.flight_end, l.flight_days, l.elapsed_days,
        l.budget_usd, l.planned_impressions,
        ROUND(COALESCE(d.spent_usd, 0), 2) AS spent_usd,
        ROUND(l.budget_usd * l.elapsed_days / l.flight_days, 2) AS expected_spend_usd,
        COALESCE(d.impressions, 0) AS impressions,
        COALESCE(d.clicks, 0) AS clicks,
        COALESCE(d.conversions, 0) AS conversions
    FROM lines AS l
    LEFT JOIN delivered AS d USING (plan_line_id)
)
SELECT
    *,
    ROUND(spent_usd / NULLIF(expected_spend_usd, 0), 3) AS pacing_index,
    ROUND(spent_usd / NULLIF(elapsed_days, 0) * flight_days, 2) AS projected_spend_usd,
    ROUND(spent_usd / NULLIF(impressions, 0) * 1000, 2) AS cpm_usd,
    ROUND(spent_usd / NULLIF(conversions, 0), 2) AS cpa_usd,
    CASE
        WHEN elapsed_days = 0 THEN 'not started'
        WHEN elapsed_days = flight_days THEN 'finished'
        WHEN spent_usd < 0.9 * expected_spend_usd THEN 'under'
        WHEN spent_usd > 1.1 * expected_spend_usd THEN 'over'
        ELSE 'on track'
    END AS status
FROM paced
