-- {since} is the first date an incremental build recomputes; a full build passes 1970-01-01.
SELECT
    c.date,
    c.account_id,
    a.advertiser_id,
    a.advertiser_name,
    c.campaign,
    NULLIF(regexp_extract(c.campaign, 'PL[0-9]{4}'), '') AS plan_line_id,
    SUM(c.conversions) AS conversions,
    SUM(c.conversions) FILTER (WHERE c.activity = 'Purchase') AS purchases,
    SUM(c.conversions) FILTER (WHERE c.activity = 'Lead') AS leads,
    SUM(c.click_through) AS click_through,
    SUM(c.view_through) AS view_through
FROM bronze_cm360_conversions_daily AS c
LEFT JOIN config_platform_accounts AS a
    ON a.platform = 'cm360' AND a.account_id = c.account_id
WHERE c.date >= {since}
GROUP BY ALL
