-- Delivery of every buying platform in one shape, with spend in USD and the
-- media-plan line the campaign belongs to. The link to the plan exists only in
-- the campaign name (<ADV>_<YYYY>Q<N>_<Objective>_PL####), so a campaign named
-- off-convention gets no plan line here and shows up in gold_unmapped_spend.
-- Money is stored as DECIMAL(18,6) (BigQuery: NUMERIC) through silver and gold and
-- rounded only where people read it, so totals add up across models. DuckDB divides
-- DECIMAL by DECIMAL in DOUBLE before the cast back; BigQuery keeps NUMERIC throughout.
-- The ROUND to 6 places is explicit because the BigQuery translation casts to plain NUMERIC
-- (9 places): without it the two engines would store different USD amounts.
-- {since} is the first date an incremental build recomputes; a full build passes 1970-01-01. It
-- filters each bronze read, so BigQuery prunes the partitions of every source table.
WITH platform_rows AS (
    SELECT date, 'google_ads' AS platform, account_id, campaign_id, campaign_name,
           currency, impressions, clicks, cost, CAST(conversions AS BIGINT) AS platform_conversions
    FROM bronze_google_ads_campaign_daily
    WHERE date >= {since}
    UNION ALL
    SELECT date, 'meta', account_id, campaign_id, campaign_name,
           currency, impressions, clicks, spend, purchases
    FROM bronze_meta_campaign_daily
    WHERE date >= {since}
    UNION ALL
    SELECT date, 'tiktok', account_id, campaign_id, campaign_name,
           currency, impressions, clicks, spend, conversions
    FROM bronze_tiktok_campaign_daily
    WHERE date >= {since}
    UNION ALL
    -- DV360 has no conversions of its own; the ad server counts them.
    SELECT date, 'dv360', account_id, insertion_order_id, insertion_order,
           currency, impressions, clicks, revenue, NULL
    FROM bronze_dv360_io_daily
    WHERE date >= {since}
)
SELECT
    p.date,
    p.platform,
    a.advertiser_id,
    a.advertiser_name,
    p.account_id,
    p.campaign_id,
    p.campaign_name,
    -- DuckDB returns '' where BigQuery's REGEXP_EXTRACT returns NULL.
    NULLIF(regexp_extract(p.campaign_name, 'PL[0-9]{4}'), '') AS plan_line_id,
    p.impressions,
    p.clicks,
    p.currency,
    p.cost AS cost_local,
    CAST(ROUND(p.cost / fx.units_per_usd, 6) AS DECIMAL(18, 6)) AS cost_usd,
    p.platform_conversions
FROM platform_rows AS p
LEFT JOIN config_platform_accounts AS a
    ON a.platform = p.platform AND a.account_id = p.account_id
LEFT JOIN silver_fx_rates AS fx
    ON fx.date = p.date AND fx.currency = p.currency
