-- Full models (BaseWarehouse.swap; adtech/bigquery.py publishes with the copy job of step 3). Gold tables are small and rebuilt whole.
-- 1. Build into a staging table. DDL is not allowed inside a transaction, so the build, the
--    checks and the publication are separate steps, and a failure at any step leaves the
--    published table as it was.
--    The adapter adds a token of the build's own to the staging name, so that two builds never
--    share a table; one left by a build that died expires after a day.
-- @as_of DATE. A shortened form of adtech/transform/sql/gold_pacing.sql.
CREATE OR REPLACE TABLE gold._stg_pacing
OPTIONS (expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR))
AS
WITH delivered AS (
    SELECT plan_line_id, SUM(cost_usd) AS spent_usd
    FROM gold.plan_line_daily
    GROUP BY plan_line_id
),
lines AS (
    SELECT *, LEAST(GREATEST(DATE_DIFF(@as_of, flight_start, DAY), 0), flight_days) AS elapsed_days
    FROM silver.media_plan
)
SELECT
    l.plan_line_id, l.budget_usd, l.elapsed_days, l.flight_days,
    ROUND(COALESCE(d.spent_usd, 0), 2) AS spent_usd,
    ROUND(l.budget_usd * l.elapsed_days / l.flight_days, 2) AS expected_spend_usd,
    CASE
        WHEN l.elapsed_days = 0 THEN 'not started'
        WHEN l.elapsed_days = l.flight_days THEN 'finished'
        WHEN COALESCE(d.spent_usd, 0) < 0.9 * l.budget_usd * l.elapsed_days / l.flight_days THEN 'under'
        WHEN COALESCE(d.spent_usd, 0) > 1.1 * l.budget_usd * l.elapsed_days / l.flight_days THEN 'over'
        ELSE 'on track'
    END AS status
FROM lines AS l
LEFT JOIN delivered AS d USING (plan_line_id);

-- 2. Checks: a failing ASSERT stops the script before anything is published.
ASSERT (SELECT COUNT(*) FROM gold._stg_pacing) > 0 AS 'built empty';
ASSERT (SELECT COUNTIF(status IS NULL) FROM gold._stg_pacing) = 0 AS 'pacing status is known';
ASSERT (
    SELECT COUNT(*) FROM (SELECT plan_line_id FROM gold._stg_pacing GROUP BY 1 HAVING COUNT(*) > 1)
) = 0 AS 'unique (plan_line_id)';

-- 3. Publish. The expiry goes first, so that the copy cannot hand it to the published table.
ALTER TABLE gold._stg_pacing SET OPTIONS (expiration_timestamp = NULL);
--    Then a copy job, outside SQL:
--      bq cp --force gold._stg_pacing gold.pacing
--    WRITE_TRUNCATE is applied as one update when the job completes, so readers see the old
--    table or the new one. Then drop the staging table.
