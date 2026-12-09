-- Delivery per media-plan line and day, within the line's flight.
-- Conversions of search and display lines come from the ad server (CM360
-- floodlight), the agreed source of truth for them; social platforms are not
-- tagged by the ad server and report their own.
WITH media AS (
    SELECT date, plan_line_id,
           SUM(impressions) AS impressions,
           SUM(clicks) AS clicks,
           SUM(cost_usd) AS cost_usd,
           SUM(platform_conversions) AS platform_conversions
    FROM silver_media_daily
    WHERE plan_line_id IS NOT NULL
    GROUP BY ALL
),
ad_server AS (
    SELECT date, plan_line_id, SUM(conversions) AS conversions
    FROM silver_conversions_daily
    WHERE plan_line_id IS NOT NULL
    GROUP BY ALL
)
SELECT
    p.plan_line_id,
    p.advertiser_name,
    p.platform,
    p.objective,
    m.date,
    m.impressions,
    m.clicks,
    ROUND(m.cost_usd, 2) AS cost_usd,
    CASE WHEN p.platform IN ('google_ads', 'dv360') THEN COALESCE(s.conversions, 0)
         ELSE COALESCE(m.platform_conversions, 0) END AS conversions,
    CASE WHEN p.platform IN ('google_ads', 'dv360') THEN 'cm360' ELSE p.platform END AS conversion_source
FROM media AS m
JOIN silver_media_plan AS p USING (plan_line_id)
LEFT JOIN ad_server AS s USING (date, plan_line_id)
WHERE m.date BETWEEN p.flight_start AND p.flight_end
