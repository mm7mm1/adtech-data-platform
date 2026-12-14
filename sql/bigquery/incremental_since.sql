-- The first date an incremental silver build recomputes (runner.incremental_since locally).
-- NULL means there is no successful build yet: the caller rebuilds the model whole, exactly as
-- runner.incremental_since returns None. Reading the run log instead of bronze avoids scanning
-- bronze for recent _loaded_at (bronze is partitioned by data date, not by load time); the run
-- log itself is small, and its run_date filter here is not a constant, so it is read whole.
-- Parameters: @model STRING, @as_of DATE, @lookback_days INT64, @collectors ARRAY<STRING>.
WITH last_build AS (
    SELECT MAX(_loaded_at) AS at
    FROM ops.build_log
    WHERE as_of >= DATE_SUB(@as_of, INTERVAL 400 DAY) AND model = @model AND status = 'built'
),
rewritten AS (
    SELECT MIN(window_start) AS earliest
    FROM ops.run_log, last_build
    WHERE run_date >= DATE(last_build.at)
      AND _loaded_at >= last_build.at
      AND account_id IS NULL
      AND status IN ('succeeded', 'partial')
      AND collector IN UNNEST(@collectors)
)
SELECT
    IF(last_build.at IS NULL, NULL,
       LEAST(DATE_SUB(@as_of, INTERVAL @lookback_days DAY), COALESCE(earliest, DATE '9999-12-31'))) AS since
FROM rewritten, last_build;
