-- The collector's write of one run (BaseWarehouse.replace_window; adtech/bigquery.py runs this shape).
-- 1. A load job writes the parsed rows to a load table of this write alone (WRITE_TRUNCATE; the
--    adapter names it ops.load_bronze_meta_campaign_daily_<token> and sets it to expire after a day;
--    shown here without the token), so two writers of one table never read each other's rows.
-- 2. This script swaps the window for the refetched accounts. Query parameters:
--    @start, @end DATE: the window; @accounts ARRAY<STRING>: the write scope (skipped and held
--    accounts are not in it, so they keep their rows); @loaded_at TIMESTAMP.

ASSERT (
    SELECT COUNTIF(date NOT BETWEEN @start AND @end OR account_id NOT IN UNNEST(@accounts))
    FROM ops.load_bronze_meta_campaign_daily
) = 0 AS 'load table has rows outside the window or the write scope';

ASSERT (
    SELECT COUNT(*) FROM (
        SELECT date, account_id, campaign_id
        FROM ops.load_bronze_meta_campaign_daily
        GROUP BY ALL
        HAVING COUNT(*) > 1
    )
) = 0 AS 'load table repeats a key';

BEGIN TRANSACTION;

DELETE FROM bronze.meta_campaign_daily
WHERE date BETWEEN @start AND @end
  AND account_id IN UNNEST(@accounts);

INSERT INTO bronze.meta_campaign_daily
    (date, account_id, campaign_id, campaign_name, currency, impressions, clicks, spend, purchases, _loaded_at)
SELECT date, account_id, campaign_id, campaign_name, currency, impressions, clicks, spend, purchases, @loaded_at
FROM ops.load_bronze_meta_campaign_daily;

COMMIT TRANSACTION;
