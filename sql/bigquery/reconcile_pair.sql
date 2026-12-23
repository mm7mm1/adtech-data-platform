-- One reconciliation pair across two projects (migration/reconcile.py locally), here Meta:
-- legacy `legacy-project.reporting.fb_insights` against `new-project.bronze.meta_campaign_daily`.
-- Parameters: @start, @end DATE; tolerance 0.01 on spend. Only counts and a few examples leave
-- BigQuery, whatever the table size.
WITH l AS (
    SELECT CAST(date_start AS DATE) AS date, REPLACE(account_id, 'act_', '') AS account_id, campaign_id,
           impressions, clicks, spend
    FROM `legacy-project.reporting.fb_insights`
    WHERE CAST(date_start AS DATE) BETWEEN @start AND @end
),
t AS (
    SELECT date, account_id, campaign_id, impressions, clicks, spend
    FROM `new-project.bronze.meta_campaign_daily`
    WHERE date BETWEEN @start AND @end
),
lk AS (
    SELECT date, account_id, campaign_id, COUNT(*) AS n,
           SUM(impressions) AS impressions, SUM(clicks) AS clicks, SUM(spend) AS spend
    FROM l GROUP BY 1, 2, 3
),
tk AS (
    SELECT date, account_id, campaign_id, COUNT(*) AS n,
           SUM(impressions) AS impressions, SUM(clicks) AS clicks, SUM(spend) AS spend
    FROM t GROUP BY 1, 2, 3
),
compared AS (
    SELECT
        date, account_id, campaign_id,
        lk.n AS legacy_rows, tk.n AS new_rows,
        lk.spend AS legacy_spend, tk.spend AS new_spend,
        lk.n IS NULL AS extra,
        tk.n IS NULL AS missing,
        lk.n > 1 AS duplicated_in_legacy,
        lk.n IS NOT NULL AND tk.n IS NOT NULL
            AND (lk.impressions IS DISTINCT FROM tk.impressions
                 OR lk.clicks IS DISTINCT FROM tk.clicks
                 OR (lk.spend IS NULL) != (tk.spend IS NULL)
                 OR ABS(CAST(lk.spend AS FLOAT64) - CAST(tk.spend AS FLOAT64)) > 0.01)
            AS differs
    FROM lk FULL OUTER JOIN tk USING (date, account_id, campaign_id)
)
SELECT
    COUNTIF(missing) AS missing_in_new,
    COUNTIF(extra) AS only_in_new,
    COUNTIF(duplicated_in_legacy) AS duplicate_keys_in_legacy,
    COUNTIF(differs) AS keys_beyond_tolerance,
    ARRAY_AGG(IF(missing OR extra OR differs, STRUCT(date, account_id, campaign_id, legacy_spend, new_spend), NULL)
        IGNORE NULLS ORDER BY date LIMIT 5) AS examples
FROM compared;
