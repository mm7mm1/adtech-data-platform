-- Query cost per pipeline step over the last 30 days. adtech/bigquery.py labels every job:
-- step=collector|build|watchdog (or the CLI command), model=the model or collector it ran for.
-- Jobs from elsewhere carry no labels and show up as '(none)'.
-- On-demand price: USD 6.25 per TiB billed in the US multi-region (cloud.google.com/bigquery/pricing,
-- checked 2026-12); the first TiB each month is free. Use the region of the datasets in the
-- INFORMATION_SCHEMA qualifier.
SELECT
    IFNULL((SELECT value FROM UNNEST(labels) WHERE key = 'step'), '(none)') AS step,
    IFNULL((SELECT value FROM UNNEST(labels) WHERE key = 'model'), '') AS model,
    COUNT(*) AS jobs,
    ROUND(SUM(total_bytes_billed) / POW(1024, 4), 4) AS tib_billed,
    ROUND(SUM(total_bytes_billed) / POW(1024, 4) * 6.25, 2) AS usd_on_demand,
    MAX(total_bytes_billed) AS largest_job_bytes
FROM `region-us`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
  AND job_type = 'QUERY'
  AND state = 'DONE'
GROUP BY step, model
ORDER BY usd_on_demand DESC;
