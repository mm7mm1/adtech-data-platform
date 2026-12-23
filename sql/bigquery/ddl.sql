-- Representative tables. Terraform (infra/terraform/bigquery.tf) creates two of them
-- (bronze.meta_campaign_daily, ops.run_log); this file is the reviewable SQL form of all. The other bronze tables follow google_ads and meta.

CREATE TABLE IF NOT EXISTS config.platform_accounts (
    platform STRING NOT NULL,
    account_id STRING NOT NULL,
    account_name STRING,
    advertiser_id STRING,
    advertiser_name STRING,
    report_id STRING,
    active BOOL NOT NULL,
    _loaded_at TIMESTAMP NOT NULL
);

-- Bronze: one partition per data date, clustered by the write scope (account) so the windowed
-- DELETE and the dashboards' per-advertiser reads touch few blocks. Ids are STRING: TikTok ids
-- overflow INT64 and none of them is arithmetic.
CREATE TABLE IF NOT EXISTS bronze.google_ads_campaign_daily (
    date DATE NOT NULL,
    account_id STRING NOT NULL,
    campaign_id STRING NOT NULL,
    campaign_name STRING,
    currency STRING NOT NULL,
    impressions INT64,
    clicks INT64,
    cost NUMERIC,  -- costMicros / 1e6, exact
    conversions FLOAT64,  -- Google Ads reports fractional conversions
    _loaded_at TIMESTAMP NOT NULL
)
PARTITION BY date
CLUSTER BY account_id, campaign_id
OPTIONS (require_partition_filter = TRUE);

CREATE TABLE IF NOT EXISTS bronze.meta_campaign_daily (
    date DATE NOT NULL,
    account_id STRING NOT NULL,
    campaign_id STRING NOT NULL,
    campaign_name STRING,
    currency STRING NOT NULL,
    impressions INT64,
    clicks INT64,
    spend NUMERIC,
    purchases INT64,
    _loaded_at TIMESTAMP NOT NULL
)
PARTITION BY date
CLUSTER BY account_id, campaign_id
OPTIONS (require_partition_filter = TRUE);

CREATE TABLE IF NOT EXISTS silver.media_daily (
    date DATE NOT NULL,
    platform STRING NOT NULL,
    advertiser_id STRING,
    advertiser_name STRING,
    account_id STRING NOT NULL,
    campaign_id STRING NOT NULL,
    campaign_name STRING,
    plan_line_id STRING,
    impressions INT64,
    clicks INT64,
    currency STRING,
    cost_local NUMERIC,
    cost_usd NUMERIC,
    platform_conversions INT64
)
PARTITION BY date
CLUSTER BY advertiser_id, platform, plan_line_id
OPTIONS (require_partition_filter = TRUE);

-- The run log is small and append-only; old partitions expire after about a year.
CREATE TABLE IF NOT EXISTS ops.run_log (
    run_id STRING NOT NULL,
    run_date DATE NOT NULL,
    collector STRING NOT NULL,
    mode STRING NOT NULL,
    account_id STRING,
    status STRING NOT NULL,
    failure_class STRING,
    error STRING,
    attempts INT64,
    `rows` INT64,  -- a reserved word
    duplicates_dropped INT64,
    drift STRING,
    window_start DATE,
    window_end DATE,
    _loaded_at TIMESTAMP NOT NULL
)
PARTITION BY run_date
CLUSTER BY collector, status
OPTIONS (partition_expiration_days = 400);
