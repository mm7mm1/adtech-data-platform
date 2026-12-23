-- Incremental silver (runner.merge_sql, run through BigQueryWarehouse.transaction()). @since DATE comes from incremental_since.sql:
-- the model's lookback or the oldest bronze window rewritten since the last build. The constant
-- filter on date in USING, ON and NOT MATCHED BY SOURCE is what lets BigQuery prune partitions
-- of both tables; without it, NOT MATCHED BY SOURCE would scan and could delete all history.
-- The source must carry every platform the target holds: NOT MATCHED BY SOURCE deletes, from
-- @since on, every target row the source lacks.
-- The adapter stages the source first (a table of its own per build, `silver._stg_media_daily_<token>`,
-- expiring after a day), runs the checks below as queries before the transaction, and merges
-- `SELECT * FROM <staging> WHERE date >= @since`: a source row older than @since cannot match in ON
-- and would be inserted a second time.

BEGIN TRANSACTION;

MERGE silver.media_daily AS t
USING (
    WITH platform_rows AS (
        SELECT date, 'google_ads' AS platform, account_id, campaign_id, campaign_name, currency,
               impressions, clicks, cost, CAST(conversions AS INT64) AS platform_conversions
        FROM bronze.google_ads_campaign_daily
        WHERE date >= @since
        UNION ALL
        SELECT date, 'meta', account_id, campaign_id, campaign_name, currency,
               impressions, clicks, spend, purchases
        FROM bronze.meta_campaign_daily
        WHERE date >= @since
        UNION ALL
        SELECT date, 'tiktok', account_id, campaign_id, campaign_name, currency,
               impressions, clicks, spend, conversions
        FROM bronze.tiktok_campaign_daily
        WHERE date >= @since
        UNION ALL
        -- DV360 has no conversions of its own; the ad server counts them.
        SELECT date, 'dv360', account_id, insertion_order_id, insertion_order, currency,
               impressions, clicks, revenue, CAST(NULL AS INT64)
        FROM bronze.dv360_io_daily
        WHERE date >= @since
    )
    SELECT
        p.date, p.platform, a.advertiser_id, a.advertiser_name, p.account_id, p.campaign_id, p.campaign_name,
        REGEXP_EXTRACT(p.campaign_name, r'PL[0-9]{4}') AS plan_line_id,
        p.impressions, p.clicks, p.currency,
        p.cost AS cost_local,
        CAST(ROUND(p.cost / fx.units_per_usd, 6) AS NUMERIC) AS cost_usd,
        p.platform_conversions
    FROM platform_rows AS p
    LEFT JOIN config.platform_accounts AS a
        ON a.platform = p.platform AND a.account_id = p.account_id
    LEFT JOIN silver.fx_rates AS fx
        ON fx.date = p.date AND fx.currency = p.currency
) AS s
ON t.date >= @since
   AND t.date = s.date AND t.platform = s.platform AND t.account_id = s.account_id AND t.campaign_id = s.campaign_id
WHEN MATCHED THEN UPDATE SET
    advertiser_id = s.advertiser_id, advertiser_name = s.advertiser_name, campaign_name = s.campaign_name,
    plan_line_id = s.plan_line_id, impressions = s.impressions, clicks = s.clicks, currency = s.currency,
    cost_local = s.cost_local, cost_usd = s.cost_usd, platform_conversions = s.platform_conversions
WHEN NOT MATCHED THEN INSERT ROW
WHEN NOT MATCHED BY SOURCE AND t.date >= @since THEN DELETE;

-- The model's checks run on the merged slice; a failure rolls the MERGE back.
ASSERT (SELECT COUNTIF(cost_usd IS NULL) FROM silver.media_daily WHERE date >= @since) = 0
    AS 'spend converts to USD';
ASSERT (SELECT COUNTIF(advertiser_id IS NULL) FROM silver.media_daily WHERE date >= @since) = 0
    AS 'every account is in the registry';
-- A MERGE updates every copy of a key the target already repeats, so it would not repair them.
ASSERT (
    SELECT COUNT(*) FROM (
        SELECT 1 FROM silver.media_daily WHERE date >= @since
        GROUP BY date, platform, account_id, campaign_id HAVING COUNT(*) > 1
    )
) = 0 AS 'unique (date, platform, account_id, campaign_id)';

COMMIT TRANSACTION;
