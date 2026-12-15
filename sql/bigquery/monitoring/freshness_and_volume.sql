-- Freshness and volume from partition metadata (monitoring/health.py locally). INFORMATION_SCHEMA
-- .PARTITIONS answers from metadata instead of reading the tables, so what the query reads does
-- not grow with bronze (not measured here). Partitions are named YYYYMMDD; @today DATE.
SELECT
    table_name,
    MAX(IF(total_rows > 0, PARSE_DATE('%Y%m%d', partition_id), NULL)) AS last_data_date,
    DATE_DIFF(@today, MAX(IF(total_rows > 0, PARSE_DATE('%Y%m%d', partition_id), NULL)), DAY) AS lag_days,
    MAX(IF(partition_id = FORMAT_DATE('%Y%m%d', DATE_SUB(@today, INTERVAL 1 DAY)), total_rows, NULL)) AS rows_yesterday,
    APPROX_QUANTILES(
        IF(PARSE_DATE('%Y%m%d', partition_id) BETWEEN DATE_SUB(@today, INTERVAL 15 DAY) AND DATE_SUB(@today, INTERVAL 2 DAY),
           total_rows, NULL), 2 IGNORE NULLS
    )[SAFE_OFFSET(1)] AS median_rows_14_days
FROM bronze.INFORMATION_SCHEMA.PARTITIONS
WHERE partition_id NOT IN ('__NULL__', '__UNPARTITIONED__')
GROUP BY table_name
ORDER BY lag_days DESC;
