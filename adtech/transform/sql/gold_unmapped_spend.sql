-- Spend no plan line accounts for: the account managers' to-do list. Empty is
-- the good outcome, so this model may build empty.
SELECT
    m.date,
    m.platform,
    m.advertiser_name,
    m.campaign_id,
    m.campaign_name,
    m.plan_line_id,
    m.cost_usd,
    CASE
        WHEN m.plan_line_id IS NULL THEN 'no plan line in the campaign name'
        WHEN p.plan_line_id IS NULL THEN 'plan line not in the media plan'
        ELSE 'delivered outside the flight'
    END AS reason
FROM silver_media_daily AS m
LEFT JOIN silver_media_plan AS p USING (plan_line_id)
WHERE m.cost_usd > 0
  AND (m.plan_line_id IS NULL
       OR p.plan_line_id IS NULL
       OR m.date NOT BETWEEN p.flight_start AND p.flight_end)
