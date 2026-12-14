-- One rate per currency and calendar day, in units per USD. There is no fixing
-- on weekends and holidays; those days take the last known rate, so spend made
-- on a Saturday is not dropped by the join in silver_media_daily.
-- The model is rebuilt whole, so {since} is 1970-01-01: the filter reads everything, and it is
-- there because BigQuery refuses a bronze read without a filter on the partitioning column.
WITH rates AS (
    SELECT date, currency, units_per_usd FROM bronze_fx_rates_daily WHERE date >= {since}
),
calendar AS (
    SELECT CAST(day AS DATE) AS date
    FROM UNNEST(generate_series(
        CAST((SELECT MIN(date) FROM rates) AS DATE),
        {as_of},
        INTERVAL 1 DAY
    )) AS t(day)
),
currencies AS (
    SELECT DISTINCT currency FROM rates
)
SELECT
    c.date,
    cur.currency,
    LAST_VALUE(r.units_per_usd IGNORE NULLS) OVER (
        PARTITION BY cur.currency ORDER BY c.date
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS units_per_usd
FROM calendar AS c
CROSS JOIN currencies AS cur
LEFT JOIN rates AS r
    ON r.date = c.date AND r.currency = cur.currency
