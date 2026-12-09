-- One rate per currency and calendar day, in units per USD. There is no fixing
-- on weekends and holidays; those days take the last known rate, so spend made
-- on a Saturday is not dropped by the join in silver_media_daily.
WITH calendar AS (
    SELECT CAST(day AS DATE) AS date
    FROM generate_series(
        (SELECT MIN(date) FROM bronze_fx_rates_daily),
        {as_of},
        INTERVAL 1 DAY
    ) AS t(day)
),
currencies AS (
    SELECT DISTINCT currency FROM bronze_fx_rates_daily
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
LEFT JOIN bronze_fx_rates_daily AS r
    ON r.date = c.date AND r.currency = cur.currency
